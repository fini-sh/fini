use super::*;
use crate::repositories::{DbDataSource, DieselDbDataSource, LoroSpaceDocDataSource};
use crate::services::db::DbPool;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf};
use uuid::Uuid;

#[test]
fn foreground_service_start_runs_again_only_after_a_failure() {
    let started = AtomicBool::new(false);
    let mut calls = 0;
    let ran = start_until_success(&started, || {
        calls += 1;
        Err("loading com.fini.app.SyncForegroundService failed".to_string())
    });
    assert!(!ran);
    let ran = start_until_success(&started, || {
        calls += 1;
        Ok(())
    });
    assert!(ran);
    let ran = start_until_success(&started, || {
        calls += 1;
        Ok(())
    });
    assert!(!ran);
    assert_eq!(calls, 2);
}

type FirstUpdate<'a> = (&'a [u8], &'a [u8], &'a dyn Fn());

struct Fixture {
    service: Arc<SpaceSyncService>,
    app_dir: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("fini-space-sync-specs-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        Self::open(&dir)
    }

    fn open(dir: &Path) -> Self {
        let db: Arc<dyn DbDataSource> = Arc::new(DieselDbDataSource::new(DbPool::open_for_test(
            &dir.join("fini.db"),
        )));
        let docs: Arc<dyn SpaceDocDataSource> = Arc::new(LoroSpaceDocDataSource::new(dir).unwrap());
        let devices = Arc::new(DeviceRepository::new(db.clone()));
        if !devices.is_paired("peer-a") {
            devices.update("peer-a", "Peer A", None).unwrap();
        }
        let identity = devices.update_identity(dir).unwrap();
        let channels = Arc::new(ChannelRepository::new(db.clone()));
        let quests = Arc::new(QuestRepository::new(docs.clone(), db.clone()));
        let reminders = Arc::new(ReminderRepository::new(db.clone(), docs.clone()));
        let spaces = Arc::new(SpaceRepository::new(docs.clone(), db.clone()));
        let mappings = Arc::new(SpaceMappingRepository::new(db));
        let bus = Arc::new(EventBus::default());
        let network = Arc::new(NetworkChannelService::create(
            identity.clone(),
            devices.clone(),
            channels.clone(),
            bus.clone(),
            0,
        ));
        let bluetooth = BluetoothChannelService::new(
            identity.clone(),
            devices.clone(),
            channels.clone(),
            bus.clone(),
        );
        let service = SpaceSyncService::new(SpaceSyncInput {
            identity,
            docs,
            quests,
            reminders,
            spaces,
            mappings,
            devices,
            channels,
            bus,
            network,
            bluetooth,
        })
        .unwrap();
        Self {
            service,
            app_dir: dir.to_path_buf(),
        }
    }

    fn reachable(&self) -> mpsc::Receiver<SessionCommand> {
        let (tx, rx) = mpsc::channel(16);
        assert!(self
            .service
            .try_claim_session("peer-a", ChannelKind::Bluetooth, tx));
        rx
    }

    fn map(&self, space: &str, synced: Option<&str>) {
        self.service
            .mappings
            .start("peer-a", &[space.to_string()])
            .unwrap();
        if let Some(at) = synced {
            self.service
                .mappings
                .record_synced("peer-a", space, at)
                .unwrap();
        }
    }

    fn open_link(&self, pipe: DuplexStream, key: String) -> PipeLink {
        self.service
            .devices
            .update("peer-a", "Peer A", Some(&key))
            .unwrap();
        PipeLink::new(pipe, key)
    }

    fn peer<'a>(&'a self, device_id: &'a str, key: &'a str) -> SpacePeer<'a> {
        SpacePeer {
            device_id,
            key,
            kind: ChannelKind::Bluetooth,
            local_key: &self.service.identity.endpoint_id,
        }
    }

    fn pin(&self, peer: &SpacePeer<'_>) {
        self.service
            .devices
            .update(peer.device_id, "Peer", Some(peer.key))
            .unwrap();
        self.service
            .channels
            .update(peer.device_id, peer.kind, true, None)
            .unwrap();
    }

    async fn send(
        &self,
        peer: &SpacePeer<'_>,
        rx: mpsc::Receiver<SessionCommand>,
    ) -> Vec<PeerFrame> {
        let mut link = Link::default();
        self.service
            .send_session_frames(&mut link, rx, peer.device_id, peer.kind, Some(peer.key))
            .await
            .unwrap();
        let frames = std::mem::take(&mut *link.frames.lock().unwrap());
        frames
    }

    async fn receive(&self, peer: &SpacePeer<'_>, frames: impl IntoIterator<Item = PeerFrame>) {
        let mut partial = HashMap::new();
        for frame in frames {
            self.service.receive_frame(frame, peer, &mut partial).await;
        }
        self.service.compare().unwrap();
    }

    async fn exchange(
        &self,
        other: &Self,
        first: Option<FirstUpdate<'_>>,
        done: impl Fn() -> bool,
    ) {
        let settled = self
            .in_session(other, first, async {
                if let Some((_, updates, received)) = first {
                    self.compare_update(updates).await;
                    received();
                }
                self.compare_until(other, || {
                    done()
                        && self.service.docs.version_vector("1").unwrap()
                            == other.service.docs.version_vector("1").unwrap()
                })
                .await;
            })
            .await;
        assert!(settled, "The peers did not agree.");
    }

    async fn compare_update(&self, updates: &[u8]) {
        loop {
            let wake = self.service.wake.notified();
            if self
                .service
                .sessions
                .lock()
                .unwrap()
                .incoming_updates
                .iter()
                .any(|update| update.bytes == updates)
            {
                break;
            }
            wake.await;
        }
        self.service.compare().unwrap();
    }

    async fn compare_until(&self, other: &Self, done: impl Fn() -> bool) {
        self.service.start_comparison();
        other.service.start_comparison();
        loop {
            self.service.compare().unwrap();
            other.service.compare().unwrap();
            if done() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn in_session(
        &self,
        other: &Self,
        first: Option<FirstUpdate<'_>>,
        operation: impl std::future::Future<Output = ()>,
    ) -> bool {
        let (a_pipe, b_pipe) = tokio::io::duplex(4096);
        let a_peer = &other.service.identity;
        let b_peer = &self.service.identity;
        let (a_tx, a_rx) = mpsc::channel(16);
        let (b_tx, b_rx) = mpsc::channel(16);
        if let Some((vector, updates, _)) = first {
            b_tx.try_send(SessionCommand::SendUpdates(
                update_frame(updates),
                vector.into(),
            ))
            .unwrap();
        }
        let kind = ChannelKind::Bluetooth;
        assert!(self
            .service
            .try_claim_session(&a_peer.device_id, kind, a_tx));
        assert!(other
            .service
            .try_claim_session(&b_peer.device_id, kind, b_tx));
        let drive = async {
            let settled = tokio::time::timeout(Duration::from_secs(3), operation)
                .await
                .is_ok();
            assert!(self.service.close_session_on(&a_peer.device_id, kind));
            assert!(other.service.close_session_on(&b_peer.device_id, kind));
            settled
        };
        let (_, _, settled) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(
                self.service.start_session(
                    Box::new(PipeLink::new(a_pipe, a_peer.endpoint_id.clone())),
                    a_rx,
                    &a_peer.device_id
                ),
                other.service.start_session(
                    Box::new(PipeLink::new(b_pipe, b_peer.endpoint_id.clone())),
                    b_rx,
                    &b_peer.device_id
                ),
                drive,
            )
        })
        .await
        .unwrap();
        settled
    }

    async fn accept_space(&self, peer: &SpacePeer<'_>, space: &str) {
        loop {
            if let Some(request) =
                self.service
                    .take_space_mapping_updates()
                    .into_iter()
                    .find(|request| {
                        request.from_device_id == peer.device_id
                            && request.mapped_space_ids.iter().any(|id| id == space)
                    })
            {
                let result = self
                    .service
                    .accept_remote_mappings(
                        peer.device_id,
                        request.mapped_space_ids,
                        request.custom_spaces,
                    )
                    .unwrap();
                let [custom] = result.unresolved_custom_spaces.as_slice() else {
                    panic!("The peer must request one custom space.");
                };
                assert_eq!(custom.space_id, space);
                self.service
                    .set_custom_space_mapping(
                        peer.device_id,
                        custom.space_id.clone(),
                        Some(custom.name.clone()),
                        SpaceResolutionMode::CreateNew,
                        None,
                    )
                    .unwrap();
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

#[derive(Default, Clone)]
struct Link {
    frames: Arc<Mutex<Vec<PeerFrame>>>,
    closed: Arc<Mutex<Option<u32>>>,
    key: Option<String>,
}

#[async_trait]
impl DataLink for Link {
    fn kind(&self) -> ChannelKind {
        ChannelKind::Bluetooth
    }
    async fn send(&mut self, payload: Vec<u8>) -> Result<(), String> {
        self.frames
            .lock()
            .unwrap()
            .push(crate::services::channel_service::codec::decode_frame(
                &payload,
            )?);
        Ok(())
    }
    fn remove_sender(&mut self) -> Result<Box<dyn DataLinkSender>, String> {
        Ok(Box::new(self.clone()))
    }
    async fn recv(&mut self) -> Option<Result<Vec<u8>, String>> {
        None
    }
    fn peer_key(&self) -> Option<String> {
        self.key.clone()
    }
    fn close(&mut self, code: u32, _reason: &str) {
        *self.closed.lock().unwrap() = Some(code);
    }
}

#[async_trait]
impl DataLinkSender for Link {
    async fn send(&mut self, payload: Vec<u8>) -> Result<(), String> {
        DataLink::send(self, payload).await
    }
}

struct PipeSender {
    write: WriteHalf<DuplexStream>,
    started: Arc<tokio::sync::Notify>,
    dropped: Arc<AtomicBool>,
    fail: bool,
}

impl Drop for PipeSender {
    fn drop(&mut self) {
        self.dropped
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

#[async_trait]
impl DataLinkSender for PipeSender {
    async fn send(&mut self, payload: Vec<u8>) -> Result<(), String> {
        self.started.notify_one();
        if self.fail {
            return Err("test write failed".to_string());
        }
        self.write
            .write_all(&(payload.len() as u32).to_be_bytes())
            .await
            .map_err(|err| err.to_string())?;
        self.write
            .write_all(&payload)
            .await
            .map_err(|err| err.to_string())
    }
}

struct PipeLink {
    read: ReadHalf<DuplexStream>,
    sender: Option<PipeSender>,
    buffer: Vec<u8>,
    closed: Arc<Mutex<Option<u32>>>,
    key: String,
}

impl PipeLink {
    fn new(pipe: DuplexStream, key: String) -> Self {
        let (read, write) = tokio::io::split(pipe);
        Self {
            read,
            sender: Some(PipeSender {
                write,
                started: Arc::new(tokio::sync::Notify::new()),
                dropped: Arc::new(AtomicBool::new(false)),
                fail: false,
            }),
            buffer: Vec::new(),
            closed: Arc::default(),
            key,
        }
    }

    fn chunk(index: usize, value: u8, vector: &Arc<[u8]>) -> SessionCommand {
        const CHUNK_LEN: usize = 128 * 1024;
        SessionCommand::SendUpdates(
            PeerFrame::SpaceUpdates {
                space_id: "1".to_string(),
                updates: STANDARD.encode(vec![value; CHUNK_LEN]),
                update_id: "test-update".to_string(),
                offset: index * CHUNK_LEN,
                total_len: 3 * CHUNK_LEN,
            },
            Arc::clone(vector),
        )
    }
}

#[async_trait]
impl DataLink for PipeLink {
    fn kind(&self) -> ChannelKind {
        ChannelKind::Bluetooth
    }

    fn peer_key(&self) -> Option<String> {
        Some(self.key.clone())
    }

    async fn send(&mut self, payload: Vec<u8>) -> Result<(), String> {
        self.sender
            .as_mut()
            .ok_or("test sender removed")?
            .send(payload)
            .await
    }

    fn remove_sender(&mut self) -> Result<Box<dyn DataLinkSender>, String> {
        Ok(Box::new(self.sender.take().ok_or("test sender removed")?))
    }

    async fn recv(&mut self) -> Option<Result<Vec<u8>, String>> {
        loop {
            if self.buffer.len() >= 4 {
                let len = u32::from_be_bytes(self.buffer[..4].try_into().unwrap()) as usize;
                if self.buffer.len() >= 4 + len {
                    let frame = self.buffer[4..4 + len].to_vec();
                    self.buffer.drain(..4 + len);
                    return Some(Ok(frame));
                }
            }
            match self.read.read_buf(&mut self.buffer).await {
                Ok(0) => return None,
                Ok(_) => {}
                Err(err) => return Some(Err(err.to_string())),
            }
        }
    }

    fn close(&mut self, code: u32, _reason: &str) {
        *self.closed.lock().unwrap() = Some(code);
    }
}

#[tokio::test]
async fn sessions_receive_ordered_chunks_while_both_writes_exceed_pipe_capacity() {
    let a = Fixture::new();
    let b = Fixture::new();
    let mut queues = Vec::new();
    for fixture in [&a, &b] {
        fixture.map("1", None);
        fixture
            .service
            .channels
            .update("peer-a", ChannelKind::Bluetooth, true, None)
            .unwrap();
        let (tx, rx) = mpsc::channel(1);
        assert!(fixture
            .service
            .try_claim_session("peer-a", ChannelKind::Bluetooth, tx.clone()));
        queues.push((tx, rx));
    }
    let (a_tx, a_rx) = queues.remove(0);
    let (b_tx, b_rx) = queues.remove(0);
    // Every encoded chunk exceeds each byte pipe's capacity, in both directions.
    let (a_pipe, b_pipe) = tokio::io::duplex(64);
    let a_link = a.open_link(a_pipe, b.service.identity.endpoint_id.clone());
    let b_link = b.open_link(b_pipe, a.service.identity.endpoint_id.clone());
    let a_vector = a.service.docs.version_vector("1").unwrap().into();
    let b_vector = b.service.docs.version_vector("1").unwrap().into();
    let drive = async {
        for index in 0..3 {
            a_tx.send(PipeLink::chunk(index, index as u8, &a_vector))
                .await
                .unwrap();
            b_tx.send(PipeLink::chunk(index, 10 + index as u8, &b_vector))
                .await
                .unwrap();
        }
        for fixture in [&a, &b] {
            loop {
                let wake = fixture.service.wake.notified();
                if !fixture
                    .service
                    .sessions
                    .lock()
                    .unwrap()
                    .incoming_updates
                    .is_empty()
                {
                    break;
                }
                wake.await;
            }
        }
        assert!(a.service.close_session_on("peer-a", ChannelKind::Bluetooth));
        assert!(b.service.close_session_on("peer-a", ChannelKind::Bluetooth));
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(
            a.service.start_session(Box::new(a_link), a_rx, "peer-a"),
            b.service.start_session(Box::new(b_link), b_rx, "peer-a"),
            drive,
        );
    })
    .await
    .expect("both sessions must receive while their writes wait");
    for (fixture, first) in [(&a, 10u8), (&b, 0u8)] {
        let sessions = fixture.service.sessions.lock().unwrap();
        assert!(sessions.running.is_empty());
        assert_eq!(sessions.incoming_updates.len(), 1);
        let expected: Vec<u8> = (first..first + 3)
            .flat_map(|value| vec![value; 128 * 1024])
            .collect();
        assert_eq!(sessions.incoming_updates[0].bytes, expected);
    }
}

#[tokio::test]
async fn a_close_signal_stops_a_blocked_write_with_a_full_mailbox() {
    let f = Fixture::new();
    f.map("1", None);
    f.service
        .channels
        .update("peer-a", ChannelKind::Bluetooth, true, None)
        .unwrap();
    let (tx, rx) = mpsc::channel(1);
    assert!(f
        .service
        .try_claim_session("peer-a", ChannelKind::Bluetooth, tx.clone()));
    let vector = f.service.docs.version_vector("1").unwrap().into();
    tx.send(PipeLink::chunk(0, 1, &vector)).await.unwrap();
    let (pipe, _peer) = tokio::io::duplex(64);
    let link = f.open_link(pipe, iroh::SecretKey::generate().public().to_string());
    let started = link.sender.as_ref().unwrap().started.clone();
    let dropped = link.sender.as_ref().unwrap().dropped.clone();
    let closed = link.closed.clone();
    let close = async {
        started.notified().await;
        tx.try_send(PipeLink::chunk(1, 2, &vector)).unwrap();
        assert_eq!(tx.capacity(), 0);
        assert!(f.service.close_session_on("peer-a", ChannelKind::Bluetooth));
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(f.service.start_session(Box::new(link), rx, "peer-a"), close);
    })
    .await
    .expect("close must not wait for the byte pipe or mailbox");
    assert_eq!(*closed.lock().unwrap(), Some(CLOSE_BYE));
    assert!(dropped.load(std::sync::atomic::Ordering::Acquire));
    assert_eq!(f.service.session_count(), 0);
    assert!(f
        .service
        .sessions
        .lock()
        .unwrap()
        .incoming_updates
        .is_empty());
}

#[tokio::test]
async fn canceling_a_session_releases_its_blocked_writer_and_claim() {
    let f = Fixture::new();
    f.map("1", None);
    f.service
        .channels
        .update("peer-a", ChannelKind::Bluetooth, true, None)
        .unwrap();
    let (tx, rx) = mpsc::channel(1);
    assert!(f
        .service
        .try_claim_session("peer-a", ChannelKind::Bluetooth, tx.clone()));
    let vector = f.service.docs.version_vector("1").unwrap().into();
    tx.send(PipeLink::chunk(0, 1, &vector)).await.unwrap();
    let (pipe, _peer) = tokio::io::duplex(64);
    let link = f.open_link(pipe, iroh::SecretKey::generate().public().to_string());
    let started = link.sender.as_ref().unwrap().started.clone();
    let dropped = link.sender.as_ref().unwrap().dropped.clone();
    let mut session = Box::pin(f.service.start_session(Box::new(link), rx, "peer-a"));
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            _ = started.notified() => {},
            _ = &mut session => panic!("the session must wait for the byte pipe"),
        }
    })
    .await
    .expect("the writer must start");
    drop(session);
    assert!(dropped.load(std::sync::atomic::Ordering::Acquire));
    assert_eq!(f.service.session_count(), 0);
    assert!(tx.is_closed());
}

#[tokio::test]
async fn session_errors_release_the_writer_and_session() {
    for write_error in [false, true] {
        let f = Fixture::new();
        f.map("1", None);
        f.service
            .channels
            .update("peer-a", ChannelKind::Bluetooth, true, None)
            .unwrap();
        let (tx, rx) = mpsc::channel(1);
        assert!(f
            .service
            .try_claim_session("peer-a", ChannelKind::Bluetooth, tx.clone()));
        let vector = f.service.docs.version_vector("1").unwrap().into();
        tx.send(PipeLink::chunk(0, 1, &vector)).await.unwrap();
        let (pipe, mut peer) = tokio::io::duplex(64);
        let mut link = f.open_link(pipe, iroh::SecretKey::generate().public().to_string());
        link.sender.as_mut().unwrap().fail = write_error;
        let started = link.sender.as_ref().unwrap().started.clone();
        let dropped = link.sender.as_ref().unwrap().dropped.clone();
        let closed = link.closed.clone();
        let fail = async {
            started.notified().await;
            if !write_error {
                // Invalid JSON arrives while the outgoing partial frame is blocked.
                peer.write_all(&3u32.to_be_bytes()).await.unwrap();
                peer.write_all(b"bad").await.unwrap();
            }
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(f.service.start_session(Box::new(link), rx, "peer-a"), fail);
        })
        .await
        .expect("a frame error must end the session");
        assert_eq!(*closed.lock().unwrap(), Some(CLOSE_BYE));
        assert!(dropped.load(std::sync::atomic::Ordering::Acquire));
        assert_eq!(f.service.session_count(), 0);
        assert!(f
            .service
            .sessions
            .lock()
            .unwrap()
            .incoming_updates
            .is_empty());
    }
}

#[test]
fn the_primary_channel_is_tried_first() {
    let order = SpaceSyncService::channel_order;
    assert_eq!(order(None), [ChannelKind::Network, ChannelKind::Bluetooth]);
    assert_eq!(
        order(Some(ChannelKind::Network)),
        [ChannelKind::Network, ChannelKind::Bluetooth]
    );
    assert_eq!(
        order(Some(ChannelKind::Bluetooth)),
        [ChannelKind::Bluetooth, ChannelKind::Network]
    );
}

#[test]
fn the_status_gives_the_last_sync_of_each_space() {
    let f = Fixture::new();
    f.map("1", Some("2026-04-07T10:01:00Z"));
    f.map("2", Some("2026-04-07T10:06:00Z"));
    let status = f.service.status(Some("peer-a".to_string())).unwrap();
    assert_eq!(status.peer_device_id.as_deref(), Some("peer-a"));
    assert_eq!(status.mapped_space_ids, vec!["1", "2"]);
    assert_eq!(
        status.last_synced_at.as_deref(),
        Some("2026-04-07T10:06:00Z")
    );
    assert_eq!(
        status.last_synced_at_by_space.get("1"),
        Some(&Some("2026-04-07T10:01:00Z".to_string()))
    );
    assert_eq!(
        status.last_synced_at_by_space.get("2"),
        Some(&Some("2026-04-07T10:06:00Z".to_string()))
    );
}

fn new_quest(id: &str) -> crate::models::Quest {
    crate::models::Quest {
        id: id.into(),
        space_id: "1".into(),
        title: "Blocked until approval".to_string(),
        description: None,
        status: "active".to_string(),
        energy: crate::models::ENERGY_MEDIUM,
        priority: crate::models::PRIORITY_MEDIUM,
        due: None,
        due_time: None,
        repeat_rule: None,
        completed_at: None,
        order_rank: "a0".to_string(),
        focus_enter_count: 0,
        created_at: "2026-01-01T00:00:00Z".to_string(),
        updated_at: "2026-04-11T20:00:00Z".to_string(),
        is_checklist: false,
        deleted_at: None,
        moved_to: None,
    }
}

/// D3 and step 6 discard an inactive-space frame; approval needs a new exchange.
#[tokio::test(flavor = "multi_thread")]
async fn an_incoming_update_is_discarded_until_its_peer_and_space_are_mapped() {
    let f = Fixture::new();
    let remote = Fixture::new();
    let peer = f.peer("peer-a", &remote.service.identity.endpoint_id);
    f.pin(&peer);
    let quest = new_quest("q-gated");
    remote.service.docs.write_quest("1", &quest).unwrap();
    let initial = f.service.docs.version_vector("1").unwrap();
    let updates = remote.service.docs.export_updates("1", &initial).unwrap();
    let frame = || PeerFrame::SpaceUpdates {
        space_id: "1".to_string(),
        updates: STANDARD.encode(&updates),
        update_id: "update".to_string(),
        offset: 0,
        total_len: updates.len(),
    };
    f.service
        .receive_frame(frame(), &peer, &mut HashMap::new())
        .await;
    f.service.compare().unwrap();
    assert_eq!(f.service.docs.version_vector("1").unwrap(), initial);
    assert!(f.service.quests.find_stored(&quest.id).unwrap().is_none());
    assert!(f
        .service
        .sessions
        .lock()
        .unwrap()
        .incoming_updates
        .is_empty());
    f.map("1", None);
    f.service.compare().unwrap();
    assert!(f.service.quests.find_stored(&quest.id).unwrap().is_none());
    f.service.devices.update("peer-b", "Peer B", None).unwrap();
    f.service
        .receive_frame(frame(), &f.peer("peer-b", peer.key), &mut HashMap::new())
        .await;
    f.service.compare().unwrap();
    assert_eq!(f.service.docs.version_vector("1").unwrap(), initial);
    assert!(f.service.quests.find_stored(&quest.id).unwrap().is_none());
    let other_space = f.service.docs.version_vector("2").unwrap();
    f.service
        .receive_frame(frame(), &peer, &mut HashMap::new())
        .await;
    assert_eq!(f.service.sessions.lock().unwrap().incoming_updates.len(), 1);
    f.service.compare().unwrap();
    assert_eq!(f.service.quests.get(&quest.id).unwrap(), quest);
    assert_ne!(f.service.docs.version_vector("1").unwrap(), initial);
    assert_eq!(f.service.docs.version_vector("2").unwrap(), other_space);
    assert!(f.service.docs.list_quests("2").unwrap().is_empty());
    assert!(f
        .service
        .status(Some("peer-a".to_string()))
        .unwrap()
        .last_synced_at
        .is_some());
}

async fn peer_frames(source: &Fixture, target: &Fixture, peer: &SpacePeer<'_>) -> Vec<PeerFrame> {
    let (tx, rx) = mpsc::channel(16);
    assert!(source
        .service
        .try_claim_session(peer.device_id, peer.kind, tx));
    let vector = target.service.docs.version_vector("1").unwrap();
    source
        .service
        .compare_peer_vector(peer.device_id, "1", &vector, false)
        .unwrap();
    source.service.release_session(peer.device_id, peer.kind);
    source.send(peer, rx).await
}

#[tokio::test(flavor = "multi_thread")]
async fn peer_quests_keep_their_number_on_create_edit_and_repeat() {
    use crate::models::quest::{EditScope, QuestUpdatePatch};
    let a = Fixture::new();
    let b = Fixture::new();
    let a_peer = a.peer(
        &b.service.identity.device_id,
        &b.service.identity.endpoint_id,
    );
    let b_peer = b.peer(
        &a.service.identity.device_id,
        &a.service.identity.endpoint_id,
    );
    for (f, peer) in [(&a, &a_peer), (&b, &b_peer)] {
        f.pin(peer);
        f.service
            .mappings
            .start(peer.device_id, &["1".into()])
            .unwrap();
    }
    let quest = new_quest("q-peer");
    a.service.docs.create_quest("1", &quest).unwrap();
    let mut space = a.service.docs.space("1").unwrap();
    space.name = "Peer space".into();
    a.service.docs.update_space(&space).unwrap();
    let frames = peer_frames(&a, &b, &a_peer).await;
    assert!(frames
        .iter()
        .any(|frame| matches!(frame, PeerFrame::SpaceUpdates { .. })));
    b.receive(&b_peer, frames.clone()).await;
    assert_eq!(b.service.quests.get(&quest.id).unwrap(), quest);
    assert_eq!(b.service.docs.space("1").unwrap().name, space.name);
    let device = frames
        .iter()
        .find_map(|frame| match frame {
            PeerFrame::QuestDevice {
                device,
                accepted: false,
            } => Some(device.clone()),
            _ => None,
        })
        .unwrap();
    let (tx, rx) = mpsc::channel(1);
    b.service
        .receive_quest_device(device, false, &b_peer, &tx)
        .unwrap();
    drop(tx);
    let ack = b.send(&b_peer, rx).await;
    let [PeerFrame::QuestDevice {
        device,
        accepted: true,
    }] = ack.as_slice()
    else {
        panic!("The peer must accept the quest device.");
    };
    let (tx, _rx) = mpsc::channel(1);
    a.service
        .receive_quest_device(device.clone(), true, &a_peer, &tx)
        .unwrap();
    assert!(a
        .service
        .docs
        .list_quest_devices("1", &a_peer)
        .unwrap()
        .is_empty());
    let before = b.service.docs.version_vector("1").unwrap();
    let files = b.app_dir.join("quests/q-peer/updates");
    let db = b.service.spaces.local_data();
    let stored = db.read(|db| db.quest_snapshot(&quest.id)).unwrap().unwrap();
    assert!(!files.exists());
    b.receive(&b_peer, frames).await;
    assert!(!files.exists());
    assert_eq!(
        db.read(|db| db.quest_snapshot(&quest.id)).unwrap(),
        Some(stored)
    );
    assert_eq!(b.service.docs.version_vector("1").unwrap(), before);
    assert_eq!(a.service.docs.version_vector("1").unwrap(), before);

    let patch = serde_json::from_value(serde_json::json!({"title": "Peer edit"})).unwrap();
    let change = b
        .service
        .quests
        .update(
            &quest.id,
            QuestUpdatePatch::unchanged(patch),
            EditScope::All,
            None,
            None,
        )
        .unwrap();
    let updates = peer_frames(&b, &a, &b_peer).await;
    a.receive(&a_peer, updates).await;
    assert_eq!(a.service.quests.get(&quest.id).unwrap(), change.quest);
    assert_eq!(
        a.service.docs.version_vector("1").unwrap(),
        b.service.docs.version_vector("1").unwrap()
    );
    for (f, peer) in [(&a, &a_peer), (&b, &b_peer)] {
        f.service
            .mappings
            .stop(peer.device_id, &["1".into()], &utc_now())
            .unwrap();
        let patch = serde_json::from_value(serde_json::json!({"space_id": "2"})).unwrap();
        assert!(f
            .service
            .quests
            .update(
                &quest.id,
                QuestUpdatePatch::unchanged(patch),
                EditScope::All,
                None,
                None
            )
            .is_err());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_reads_its_quest_after_accepting_the_space_again() {
    let a = Fixture::new();
    let b = Fixture::new();
    let a_peer = a.peer(
        &b.service.identity.device_id,
        &b.service.identity.endpoint_id,
    );
    let b_peer = b.peer(
        &a.service.identity.device_id,
        &a.service.identity.endpoint_id,
    );
    a.pin(&a_peer);
    b.pin(&b_peer);
    let space = a
        .service
        .create_local_space(
            &a.service.spaces,
            crate::models::CreateSpaceInput {
                name: "Peer space".into(),
                item_order: 4,
            },
        )
        .unwrap();
    let mut quest = new_quest("q-peer-again");
    quest.space_id.clone_from(&space.id);
    a.service.docs.create_quest(&space.id, &quest).unwrap();
    let mapped = || vec![space.id.clone()];
    let ids = serde_json::to_string(&(&quest.id, a_peer.device_id)).unwrap();
    let accepted = || {
        a.service
            .spaces
            .local_data()
            .read(|db| db.find_setting(&format!("quest.device-accepted.{ids}")))
            .unwrap()
    };
    assert!(accepted().is_none());
    assert!(
        a.in_session(&b, None, async {
            a.service
                .update_mappings(a_peer.device_id, mapped())
                .unwrap();
            b.accept_space(&b_peer, &space.id).await;
            b.compare_until(&a, || {
                b.service.quests.find_stored(&quest.id).unwrap().is_some()
            })
            .await;
            a.compare_until(&b, || accepted().is_some()).await;
        })
        .await,
        "The first share did not complete: quest={}, accepted={}",
        b.service.quests.find_stored(&quest.id).unwrap().is_some(),
        accepted().is_some()
    );
    assert_eq!(b.service.quests.get(&quest.id).unwrap(), quest);

    b.service
        .update_local(true, || b.service.spaces.delete(&space.id))
        .unwrap();
    assert!(b
        .service
        .list_mappings(b_peer.device_id)
        .unwrap()
        .is_empty());
    assert!(b.service.quests.find_stored(&quest.id).unwrap().is_none());
    assert!(accepted().is_some());

    assert!(
        a.in_session(&b, None, async {
            a.service
                .update_mappings(a_peer.device_id, Vec::new())
                .unwrap();
            a.service
                .update_mappings(a_peer.device_id, mapped())
                .unwrap();
            b.accept_space(&b_peer, &space.id).await;
            assert_eq!(b.service.list_mappings(b_peer.device_id).unwrap(), mapped());
        })
        .await,
        "The peer did not accept the space again."
    );
    assert!(
        a.in_session(&b, None, async {
            b.compare_until(&a, || {
                b.service.quests.find_stored(&quest.id).unwrap().is_some()
            })
            .await;
        })
        .await,
        "The accepted space did not get its quest again."
    );
    assert_eq!(b.service.quests.get(&quest.id).unwrap(), quest);
}

fn update_frame(bytes: &[u8]) -> PeerFrame {
    PeerFrame::SpaceUpdates {
        space_id: "1".into(),
        updates: STANDARD.encode(bytes),
        update_id: Uuid::new_v4().to_string(),
        offset: 0,
        total_len: bytes.len(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn peers_share_a_quest_with_an_old_copy_in_the_same_update() {
    use crate::services::db::{try_open_db_at_path, Migrations};
    use diesel::{sql_types::Text, Connection, RunQueryDsl, SqliteConnection};
    use diesel_migrations::MigrationHarness;

    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    for (dir, space, title) in [
        (&dirs[0], "2", "Current title"),
        (&dirs[1], "1", "Old title"),
    ] {
        let path = dir.path().join("fini.db");
        let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
        let migrations = conn.pending_migrations(Migrations::new(&path)).unwrap();
        let index = migrations
            .iter()
            .position(|migration| migration.name().version().to_string() == "00000000000032")
            .unwrap();
        conn.run_migrations(&migrations[..index]).unwrap();
        diesel::sql_query("INSERT INTO quests (id, space_id, title) VALUES ('old-quest', ?, ?)")
            .bind::<Text, _>(space)
            .bind::<Text, _>(title)
            .execute(&mut conn)
            .unwrap();
        conn.run_migration(&*migrations[index]).unwrap();
    }
    let old_path = dirs[0].path().join("spaces/1/snapshot.bin");
    let copy = loro::LoroDoc::new();
    copy.import(&std::fs::read(dirs[1].path().join("spaces/1/snapshot.bin")).unwrap())
        .unwrap();
    copy.get_map("quests")
        .ensure_mergeable_map("old-quest")
        .unwrap()
        .insert("deleted_at", "2025-01-04T00:00:00Z")
        .unwrap();
    let old_bytes = copy.export(loro::ExportMode::Snapshot).unwrap();
    std::fs::write(&old_path, &old_bytes).unwrap();

    // The peer already opened its profile on version 33.
    drop(try_open_db_at_path(&dirs[1].path().join("fini.db")).unwrap());
    let [a, b] = dirs.each_ref().map(|dir| Fixture::open(dir.path()));
    let current = a.service.quests.get("old-quest").unwrap();
    let old = b.service.quests.get("old-quest").unwrap();
    assert_eq!(
        (&*current.space_id, &*current.title),
        ("2", "Current title")
    );
    assert_eq!((&*old.space_id, &*old.title), ("1", "Old title"));
    assert!(a.service.docs.list_quests("1").unwrap().is_empty());
    let archive = std::fs::read_dir(&a.app_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path().join("old-spaces/1/snapshot.bin"))
        .find(|path| path.is_file())
        .unwrap();
    assert_eq!(std::fs::read(&archive).unwrap(), old_bytes);
    for (fixture, other) in [(&a, &b), (&b, &a)] {
        let peer = fixture.peer(
            &other.service.identity.device_id,
            &other.service.identity.endpoint_id,
        );
        fixture.pin(&peer);
        fixture
            .service
            .mappings
            .start(peer.device_id, &["1".into()])
            .unwrap();
    }
    let private = a.service.docs.version_vector("2").unwrap();
    let mut quest = new_quest("shared-quest");
    b.service.docs.create_quest("1", &quest).unwrap();
    let (vector, bytes) = b.service.docs.export_peer_updates("1", &[]).unwrap();
    let mut data: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let quests = data[3].as_array().unwrap();
    assert_eq!(quests.len(), 2);
    assert!(quests.iter().any(|quest| quest[1] == "v32/1/old-quest"));
    assert!(quests.iter().any(|entry| entry[0] == quest.id));

    let peer = a.peer(
        &b.service.identity.device_id,
        &b.service.identity.endpoint_id,
    );
    let saved = a.app_dir.join("old-snapshot.bin");
    std::fs::rename(&archive, &saved).unwrap();
    let without_old_copy = a.service.docs.import_peer_updates("1", &bytes, &peer);
    std::fs::rename(&saved, &archive).unwrap();
    assert!(without_old_copy.unwrap().is_err());
    let entry = data[3]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|entry| entry[0] == "old-quest")
        .unwrap();
    entry[1] = Uuid::new_v4().to_string().into();
    let wrong_number = serde_json::to_vec(&data).unwrap();
    assert!(a
        .service
        .docs
        .import_peer_updates("1", &wrong_number, &peer)
        .unwrap()
        .is_err());
    let wrong_peer = a.peer(peer.device_id, "wrong-key");
    assert!(a
        .service
        .docs
        .import_peer_updates("1", &bytes, &wrong_peer)
        .unwrap()
        .is_err());
    assert!(a.service.docs.list_quests("1").unwrap().is_empty());

    assert!(
        a.in_session(&b, Some((&vector, &bytes, &|| {})), async {
            a.compare_update(&bytes).await;
        })
        .await,
        "The peer did not receive the update."
    );
    assert_eq!(a.service.docs.list_quests("1").unwrap(), [quest.clone()]);

    quest.title = "Shared quest edit".into();
    a.service.docs.update_quest("1", &quest).unwrap();
    let (vector, bytes) = a.service.docs.export_peer_updates("1", &[]).unwrap();
    let data: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(data[3].as_array().unwrap().len(), 1);
    assert_eq!(data[3][0][0], quest.id);
    assert!(
        b.in_session(&a, Some((&vector, &bytes, &|| {})), async {
            b.compare_update(&bytes).await;
        })
        .await
    );
    assert_eq!(b.service.quests.get(&quest.id).unwrap(), quest);

    // The next update has no other quest snapshots. Its removal and name must apply.
    quest.deleted_at = Some("2000-01-01T00:00:00Z".into());
    b.service.docs.update_quest("1", &quest).unwrap();
    assert_eq!(b.service.quests.purge().unwrap(), [quest.id.clone()]);
    let mut space = b.service.docs.space("1").unwrap();
    space.name = "Shared space name".into();
    b.service.docs.update_space(&space).unwrap();
    let (vector, bytes) = b.service.docs.export_peer_updates("1", &[]).unwrap();
    let data: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(data[3].as_array().unwrap().len(), 1);
    assert_eq!(data[3][0][1], "v32/1/old-quest");
    assert_eq!(data[4].as_array().unwrap().len(), 1);
    assert_eq!(data[4][0][0], quest.id);
    assert!(
        a.in_session(&b, Some((&vector, &bytes, &|| {})), async {
            a.compare_update(&bytes).await;
        })
        .await
    );
    assert!(a.service.docs.list_quests("1").unwrap().is_empty());
    assert_eq!(a.service.docs.space("1").unwrap().name, space.name);

    // The removal is now known. A name change still applies without new quest data.
    space.name = "New shared space name".into();
    b.service.docs.update_space(&space).unwrap();
    let (vector, bytes) = b.service.docs.export_peer_updates("1", &[]).unwrap();
    assert!(
        a.in_session(&b, Some((&vector, &bytes, &|| {})), async {
            a.compare_update(&bytes).await;
        })
        .await
    );
    drop(a);
    let a = Fixture::open(dirs[0].path());
    assert_eq!(a.service.docs.space("1").unwrap().name, space.name);
    assert!(a.service.docs.list_quests("1").unwrap().is_empty());
    let db = a.service.spaces.local_data();
    let removals = db.read(|db| db.list_quest_removals("1")).unwrap();
    assert_eq!(
        removals,
        b.service
            .spaces
            .local_data()
            .read(|db| db.list_quest_removals("1"))
            .unwrap()
    );
    assert_eq!(removals.len(), 1);
    assert_eq!(removals[0].0, quest.id);
    assert!(db
        .read(|db| db.find_setting("quest.removed.old-quest"))
        .unwrap()
        .is_none());
    assert_eq!(a.service.quests.get(&current.id).unwrap(), current);
    assert_eq!(b.service.quests.get(&old.id).unwrap(), old);
    assert_eq!(a.service.docs.version_vector("2").unwrap(), private);
    assert_eq!(std::fs::read(archive).unwrap(), old_bytes);
}

#[tokio::test(flavor = "multi_thread")]
async fn peers_do_not_repeat_unchanged_updates_for_an_old_quest_id() {
    use crate::repositories::db_data_source::LocalWrite;

    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let [a, b] = dirs.each_ref().map(|dir| Fixture::open(dir.path()));
    for (fixture, other) in [(&a, &b), (&b, &a)] {
        let peer = fixture.peer(
            &other.service.identity.device_id,
            &other.service.identity.endpoint_id,
        );
        fixture.pin(&peer);
        fixture
            .service
            .mappings
            .start(peer.device_id, &["1".into()])
            .unwrap();
    }
    let old = new_quest("old-quest");
    let shared = new_quest("shared-quest");
    let db = a.service.spaces.local_data();
    db.write_transaction(|db| {
        db.write(LocalWrite::Setting(
            LoroSpaceDocDataSource::old_quest_key(&old.id),
            "1".into(),
        ))
    })
    .unwrap();
    b.service.docs.create_quest("1", &old).unwrap();
    b.service.docs.create_quest("1", &shared).unwrap();
    let mut private = new_quest("private-quest");
    private.space_id = "2".into();
    a.service.docs.create_quest("2", &private).unwrap();
    let private_vector = a.service.docs.version_vector("2").unwrap();
    let mut edited = shared.clone();
    edited.title = "Shared quest edit".into();
    let mut updates = 0;
    let mut received_both = false;
    assert!(
        a.in_session(&b, None, async {
            let end = tokio::time::Instant::now() + Duration::from_millis(750);
            while tokio::time::Instant::now() < end {
                for update in &a.service.sessions.lock().unwrap().incoming_updates {
                    let data: serde_json::Value = serde_json::from_slice(&update.bytes).unwrap();
                    let ids: BTreeSet<_> = data[3]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter_map(|quest| quest[0].as_str())
                        .collect();
                    received_both |= ids == BTreeSet::from([old.id.as_str(), shared.id.as_str()]);
                    updates += 1;
                }
                a.service.compare().unwrap();
                b.service.compare().unwrap();
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(a.service.quests.get(&shared.id).unwrap(), shared);

            // Test the next comparison without waiting for the whole interval.
            assert!(a
                .service
                .sessions
                .lock()
                .unwrap()
                .incoming_updates
                .is_empty());
            b.service
                .sessions
                .lock()
                .unwrap()
                .last_update
                .get_mut(&(a.service.identity.device_id.clone(), "1".into()))
                .unwrap()
                .1 = Instant::now() - COMPARE_INTERVAL;
            a.service
                .send_vector(&b.service.identity.device_id, "1")
                .unwrap();
            loop {
                b.service.compare().unwrap();
                if !a
                    .service
                    .sessions
                    .lock()
                    .unwrap()
                    .incoming_updates
                    .is_empty()
                {
                    a.service.compare().unwrap();
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }

            b.service.docs.update_quest("1", &edited).unwrap();
            b.service
                .send_vector(&a.service.identity.device_id, "1")
                .unwrap();
            a.compare_until(&b, || {
                a.service
                    .quests
                    .get(&edited.id)
                    .is_ok_and(|quest| quest == edited)
            })
            .await;
        })
        .await
    );
    assert!(
        received_both,
        "The peer did not receive both quests in one update."
    );
    assert!((1..=2).contains(&updates), "Received {updates} updates.");
    assert!(
        !a.service
            .queue_summary(b.service.identity.device_id.clone())
            .unwrap()
            .synced
    );
    assert!(
        !b.service
            .queue_summary(a.service.identity.device_id.clone())
            .unwrap()
            .synced
    );

    drop(a);
    let a = Fixture::open(dirs[0].path());
    assert_eq!(a.service.docs.list_quests("1").unwrap(), [edited]);
    assert_eq!(a.service.docs.version_vector("2").unwrap(), private_vector);
    assert!(b.service.quests.find_stored(&private.id).unwrap().is_none());
    assert!(db
        .read(|db| db.list_quest_removals("1"))
        .unwrap()
        .is_empty());
    assert!(b.service.quests.find_stored(&old.id).unwrap().is_some());
    assert_ne!(
        a.service.docs.version_vector("1").unwrap(),
        b.service.docs.version_vector("1").unwrap()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn peers_keep_a_purge_and_receive_a_separate_edit() {
    let a = Fixture::new();
    let b = Fixture::new();
    let a_peer = a.peer(
        &b.service.identity.device_id,
        &b.service.identity.endpoint_id,
    );
    let b_peer = b.peer(
        &a.service.identity.device_id,
        &a.service.identity.endpoint_id,
    );
    for (fixture, peer) in [(&a, &a_peer), (&b, &b_peer)] {
        fixture.pin(peer);
        fixture
            .service
            .mappings
            .start(peer.device_id, &["1".into()])
            .unwrap();
    }
    let mut quest = new_quest("q-purge");
    let mut kept = new_quest("q-keep");
    a.service.docs.create_quest("1", &quest).unwrap();
    a.service.docs.create_quest("1", &kept).unwrap();

    let visible = |fixture: &Fixture| {
        let rows = fixture.service.docs.list_quests("1").unwrap();
        (
            rows.iter().any(|item| item.id == "q-purge"),
            rows.iter()
                .find(|item| item.id == "q-keep")
                .map(|item| item.title.clone()),
        )
    };
    let exchange = |a: &Fixture, b: &Fixture| [visible(a), visible(b)];
    a.exchange(&b, None, || {
        exchange(&a, &b)
            == [
                (true, Some(kept.title.clone())),
                (true, Some(kept.title.clone())),
            ]
    })
    .await;
    assert_eq!(b.service.quests.get(&quest.id).unwrap(), quest);
    assert_eq!(b.service.quests.get(&kept.id).unwrap(), kept);

    quest.deleted_at = Some("2000-01-01T00:00:00Z".into());
    a.service.docs.update_quest("1", &quest).unwrap();
    assert_eq!(a.service.quests.purge().unwrap(), [quest.id.clone()]);
    assert_eq!(b.service.quests.get(&quest.id).unwrap().deleted_at, None);
    kept.title = "Peer edit after purge".into();
    b.service.docs.update_quest("1", &kept).unwrap();
    let (stale_vector, stale) = b.service.docs.export_peer_updates("1", &[]).unwrap();
    let mut events = b.service.bus.subscribe();

    let expected = [
        (false, Some(kept.title.clone())),
        (false, Some(kept.title.clone())),
    ];
    let received = || {
        assert_eq!(visible(&a), expected[0]);
        assert!(visible(&b).0);
    };
    a.exchange(&b, Some((&stale_vector, &stale, &received)), || {
        assert!(!visible(&a).0, "The purged quest was present again.");
        exchange(&a, &b) == expected
    })
    .await;
    assert_eq!(exchange(&a, &b), expected);
    let mut changes = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let Event::QuestSourceUpdated {
            quest_id,
            space_ids,
            ..
        } = event
        {
            if quest_id == quest.id {
                changes.push(space_ids);
            }
        }
    }
    assert_eq!(changes, [vec!["1"]]);
    let before = a.service.docs.version_vector("1").unwrap();
    assert_eq!(b.service.docs.version_vector("1").unwrap(), before);

    let (a_dir, b_dir) = (a.app_dir.clone(), b.app_dir.clone());
    drop((a, b));
    let a = Fixture::open(&a_dir);
    let b = Fixture::open(&b_dir);
    let a_peer = a.peer(
        &b.service.identity.device_id,
        &b.service.identity.endpoint_id,
    );
    let b_peer = b.peer(
        &a.service.identity.device_id,
        &a.service.identity.endpoint_id,
    );
    for (fixture, peer) in [(&a, &a_peer), (&b, &b_peer)] {
        let db = fixture.service.spaces.local_data();
        let rows = db.read(|db| db.list_quest_removals("1")).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, quest.id);
        let snapshot = db.read(|db| db.quest_snapshot(&kept.id)).unwrap().unwrap();
        fixture.receive(peer, [update_frame(&stale)]).await;
        assert_eq!(fixture.service.docs.version_vector("1").unwrap(), before);
        assert!(fixture
            .service
            .quests
            .find_stored(&quest.id)
            .unwrap()
            .is_none());
        assert_eq!(db.read(|db| db.list_quest_removals("1")).unwrap(), rows);
        assert_eq!(
            db.read(|db| db.quest_snapshot(&kept.id)).unwrap(),
            Some(snapshot)
        );
    }
    a.exchange(&b, None, || exchange(&a, &b) == expected).await;
    assert_eq!(exchange(&a, &b), expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_removal_converges_after_content_in_both_delivery_orders() {
    for removal_first in [false, true] {
        let a = Fixture::new();
        let b = Fixture::new();
        let a_peer = a.peer(
            &b.service.identity.device_id,
            &b.service.identity.endpoint_id,
        );
        let b_peer = b.peer(
            &a.service.identity.device_id,
            &a.service.identity.endpoint_id,
        );
        for (fixture, peer) in [(&a, &a_peer), (&b, &b_peer)] {
            fixture.pin(peer);
            fixture
                .service
                .mappings
                .start(peer.device_id, &["1".into()])
                .unwrap();
        }
        let mut quest = new_quest("q-remove-first");
        let mut kept = new_quest("q-keep-edit");
        let mut moved = new_quest("q-old-move");
        moved.deleted_at = Some("2000-01-01T00:00:00Z".into());
        moved.moved_to = Some("q-destination".into());
        for quest in [&quest, &kept, &moved] {
            a.service.docs.create_quest("1", quest).unwrap();
        }
        let content = peer_frames(&a, &b, &a_peer).await;
        assert!(content
            .iter()
            .any(|frame| matches!(frame, PeerFrame::SpaceUpdates { .. })));
        if !removal_first {
            b.receive(&b_peer, content.clone()).await;
            assert_eq!(b.service.quests.get(&quest.id).unwrap(), quest);
        }
        quest.deleted_at = moved.deleted_at.clone();
        a.service.docs.update_quest("1", &quest).unwrap();
        assert_eq!(a.service.quests.purge().unwrap(), [quest.id.clone()]);
        kept.title = "Edit sent with removal".into();
        a.service.docs.update_quest("1", &kept).unwrap();
        let removal = peer_frames(&a, &b, &a_peer).await;
        b.receive(&b_peer, removal).await;
        let removals = |fixture: &Fixture| {
            fixture
                .service
                .spaces
                .local_data()
                .read(|db| db.list_quest_removals("1"))
                .unwrap()
        };
        let marks = removals(&a);
        assert_eq!(marks.len(), 1);
        assert_eq!(marks[0].0, quest.id);
        let stored = |fixture: &Fixture| fixture.service.quests.find_stored(&quest.id).unwrap();
        assert!(stored(&b).is_none());
        assert_eq!(b.service.quests.get(&kept.id).unwrap(), kept);
        if removal_first {
            assert!(removals(&b).is_empty());
        } else {
            assert_eq!(removals(&b), marks);
        }

        let (a_dir, b_dir) = (a.app_dir.clone(), b.app_dir.clone());
        drop((a, b));
        let a = Fixture::open(&a_dir);
        let b = Fixture::open(&b_dir);
        let b_peer = b.peer(
            &a.service.identity.device_id,
            &a.service.identity.endpoint_id,
        );
        if removal_first {
            assert!(removals(&b).is_empty());
        }
        b.receive(&b_peer, content.clone()).await;
        assert_eq!(stored(&b).is_some(), removal_first);
        assert_eq!(b.service.quests.get(&kept.id).unwrap(), kept);
        kept.title = "Edit from the other peer".into();
        b.service.docs.update_quest("1", &kept).unwrap();
        drop(b);
        let b = Fixture::open(&b_dir);
        assert_eq!(stored(&b).is_some(), removal_first);

        // The comparison sends the removal from the peer that has the mark.
        a.exchange(&b, None, || {
            assert!(stored(&a).is_none());
            stored(&b).is_none() && a.service.quests.get(&kept.id).unwrap() == kept
        })
        .await;
        drop((a, b));
        let a = Fixture::open(&a_dir);
        let b = Fixture::open(&b_dir);
        let b_peer = b.peer(
            &a.service.identity.device_id,
            &a.service.identity.endpoint_id,
        );
        b.receive(&b_peer, content).await;
        for fixture in [&a, &b] {
            assert!(stored(fixture).is_none());
            assert_eq!(removals(fixture), marks);
            assert_eq!(fixture.service.quests.get(&kept.id).unwrap(), kept);
            assert_eq!(
                fixture.service.docs.get_quest(&moved.id).unwrap(),
                Some(moved.clone())
            );
        }
        assert_eq!(
            a.service.docs.version_vector("1").unwrap(),
            b.service.docs.version_vector("1").unwrap()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn simultaneous_space_renames_converge_in_both_delivery_orders() {
    for a_first in [false, true] {
        let a = Fixture::new();
        let b = Fixture::new();
        let a_peer = a.peer(
            &b.service.identity.device_id,
            &b.service.identity.endpoint_id,
        );
        let b_peer = b.peer(
            &a.service.identity.device_id,
            &a.service.identity.endpoint_id,
        );
        for (fixture, peer) in [(&a, &a_peer), (&b, &b_peer)] {
            fixture.pin(peer);
            fixture
                .service
                .mappings
                .start(peer.device_id, &["1".into()])
                .unwrap();
        }
        a.exchange(&b, None, || true).await;
        for (fixture, name) in [(&a, "Name A"), (&b, "Name B")] {
            let mut space = fixture.service.docs.space("1").unwrap();
            space.name = name.into();
            fixture.service.docs.update_space(&space).unwrap();
            assert_eq!(fixture.service.docs.space("1").unwrap().name, name);
        }
        let from_a = peer_frames(&a, &b, &a_peer).await;
        let from_b = peer_frames(&b, &a, &b_peer).await;
        for frames in [&from_a, &from_b] {
            assert!(frames
                .iter()
                .any(|frame| matches!(frame, PeerFrame::SpaceUpdates { .. })));
        }
        if a_first {
            b.receive(&b_peer, from_a).await;
            a.receive(&a_peer, from_b).await;
        } else {
            a.receive(&a_peer, from_b).await;
            b.receive(&b_peer, from_a).await;
        }
        for fixture in [&a, &b] {
            assert_eq!(fixture.service.docs.space("1").unwrap().name, "Name B");
        }
        assert_eq!(
            a.service.docs.version_vector("1").unwrap(),
            b.service.docs.version_vector("1").unwrap()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn peer_updates_do_not_send_old_space_membership() {
    let a = Fixture::new();
    let b = Fixture::new();
    let a_peer = a.peer("peer-a", &b.service.identity.endpoint_id);
    let b_peer = b.peer("peer-a", &a.service.identity.endpoint_id);
    let private = new_quest("q-source-only");
    a.service.docs.create_quest("1", &private).unwrap();
    let (vector, stale) = a.service.docs.export_peer_updates("1", &[]).unwrap();
    let path = a.app_dir.join("spaces/1/snapshot.bin");
    let doc = loro::LoroDoc::new();
    doc.import(&std::fs::read(&path).unwrap()).unwrap();
    let value: serde_json::Value = serde_json::from_slice(&vector).unwrap();
    doc.get_map("quests")
        .insert(&private.id, value[3][0][1].as_str().unwrap())
        .unwrap();
    std::fs::write(path, doc.export(loro::ExportMode::Snapshot).unwrap()).unwrap();
    let bytes = a
        .service
        .spaces
        .local_data()
        .read(|db| db.quest_snapshot(&private.id))
        .unwrap()
        .unwrap();
    let updates = a.app_dir.join("quests").join(&private.id).join("updates");
    std::fs::create_dir_all(&updates).unwrap();
    std::fs::write(updates.join("legacy.bin"), bytes).unwrap();
    let legacy_docs = LoroSpaceDocDataSource::new(&a.app_dir).unwrap();
    let legacy = legacy_docs.export_snapshot("1").unwrap();
    let legacy_vector = legacy_docs.version_vector("1").unwrap();
    a.service
        .docs
        .move_quest_space(&private.id, "1", "2")
        .unwrap();

    a.map("1", None);
    a.pin(&a_peer);
    b.map("1", None);
    b.pin(&b_peer);
    let (tx, rx) = mpsc::channel(2);
    tx.send(SessionCommand::Forward(PeerFrame::SpaceVersionVector {
        space_id: "1".into(),
        version_vector: STANDARD.encode(&vector),
    }))
    .await
    .unwrap();
    tx.send(SessionCommand::SendUpdates(
        update_frame(&stale),
        vector.into(),
    ))
    .await
    .unwrap();
    drop(tx);
    assert!(a.send(&a_peer, rx).await.is_empty());
    let source = a.service.docs.version_vector("1").unwrap();
    let destination = a.service.docs.version_vector("2").unwrap();
    a.receive(
        &a_peer,
        [
            PeerFrame::SpaceVersionVector {
                space_id: "1".into(),
                version_vector: STANDARD.encode(legacy_vector),
            },
            update_frame(&stale),
            update_frame(&legacy),
        ],
    )
    .await;
    assert!(a
        .service
        .sessions
        .lock()
        .unwrap()
        .peer_version_vectors
        .is_empty());
    assert_eq!(a.service.docs.version_vector("1").unwrap(), source);
    assert_eq!(a.service.docs.version_vector("2").unwrap(), destination);
    assert!(a
        .service
        .sessions
        .lock()
        .unwrap()
        .incoming_updates
        .is_empty());

    let public = new_quest("q-shared");
    a.service.docs.create_quest("1", &public).unwrap();
    let mut removed = new_quest("q-local-purge");
    removed.deleted_at = Some("2000-01-01T00:00:00Z".into());
    a.service.docs.create_quest("1", &removed).unwrap();
    assert_eq!(a.service.quests.purge().unwrap(), [removed.id.clone()]);
    let frames = peer_frames(&a, &b, &a_peer).await;
    assert!(frames
        .iter()
        .any(|frame| matches!(frame, PeerFrame::SpaceUpdates { .. })));
    for frame in &frames {
        if let PeerFrame::SpaceUpdates { updates, .. } = frame {
            let bytes = STANDARD.decode(updates).unwrap();
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(value[0], 4);
            assert_eq!(value[1], "1");
            assert_eq!(value[3].as_array().unwrap().len(), 1);
            assert_eq!(value[3][0][0], public.id);
            assert_eq!(value[4], serde_json::json!([]));
            let native: Vec<u8> = serde_json::from_value(value[3][0][2].clone()).unwrap();
            assert!(!native
                .windows(private.id.len())
                .any(|window| window == private.id.as_bytes()));
        }
    }
    let (vector, bytes) = a.service.docs.export_peer_updates("1", &[]).unwrap();
    let old_version = |bytes: &[u8], version: u32| {
        let mut values: Vec<serde_json::Value> = serde_json::from_slice(bytes).unwrap();
        assert_eq!(values[4], serde_json::json!([]));
        if version == 2 {
            values.truncate(4);
        }
        values[0] = version.into();
        serde_json::to_vec(&values).unwrap()
    };
    let before = b.service.docs.version_vector("1").unwrap();
    for version in [2, 3] {
        b.receive(
            &b_peer,
            [
                PeerFrame::SpaceVersionVector {
                    space_id: "1".into(),
                    version_vector: STANDARD.encode(old_version(&vector, version)),
                },
                update_frame(&old_version(&bytes, version)),
            ],
        )
        .await;
        assert_eq!(b.service.docs.version_vector("1").unwrap(), before);
        assert!(b
            .service
            .sessions
            .lock()
            .unwrap()
            .peer_version_vectors
            .is_empty());
    }
    b.receive(&b_peer, frames).await;
    assert_eq!(b.service.quests.get(&public.id).unwrap(), public);
    assert!(b.service.quests.find_stored(&private.id).unwrap().is_none());

    let (_, bytes) = a.service.docs.export_peer_updates("1", &[]).unwrap();
    let before = b.service.docs.version_vector("1").unwrap();
    let mut changed: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    changed[3][0][1] = serde_json::json!(Uuid::new_v4().to_string());
    let mut duplicate: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let item = duplicate[3][0].clone();
    duplicate[3].as_array_mut().unwrap().push(item);
    for value in [changed, duplicate] {
        b.receive(
            &b_peer,
            [update_frame(&serde_json::to_vec(&value).unwrap())],
        )
        .await;
        assert_eq!(b.service.docs.version_vector("1").unwrap(), before);
        assert!(b
            .service
            .sessions
            .lock()
            .unwrap()
            .incoming_updates
            .is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_purge_keeps_a_moved_quest_record() {
    let a = Fixture::new();
    let b = Fixture::new();
    let a_peer = a.peer("peer-a", &b.service.identity.endpoint_id);
    let b_peer = b.peer("peer-a", &a.service.identity.endpoint_id);
    for (fixture, peer) in [(&a, &a_peer), (&b, &b_peer)] {
        fixture.map("1", None);
        fixture.pin(peer);
    }

    let mut moved = new_quest("q-moved");
    moved.deleted_at = Some("2000-01-01T00:00:00Z".into());
    moved.moved_to = Some("q-destination".into());
    a.service.docs.create_quest("1", &moved).unwrap();
    assert!(a.service.quests.purge().unwrap().is_empty());
    b.receive(&b_peer, peer_frames(&a, &b, &a_peer).await).await;

    let (_, bytes) = a.service.docs.export_peer_updates("1", &[]).unwrap();
    let mut data: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    data[4] = serde_json::json!([[moved.id, data[3][0][1]]]);
    data[3] = serde_json::json!([]);
    let before = b.service.docs.version_vector("1").unwrap();
    b.receive(&b_peer, [update_frame(&serde_json::to_vec(&data).unwrap())])
        .await;
    assert_eq!(b.service.docs.version_vector("1").unwrap(), before);
    assert_eq!(b.service.docs.list_quests("1").unwrap(), [moved]);
}

#[test]
fn a_sync_request_to_an_unreachable_peer_changes_nothing() {
    let f = Fixture::new();
    let err = f
        .service
        .update_mappings("peer-a", vec!["1".into()])
        .unwrap_err();
    assert_eq!(err, PEER_NOT_REACHABLE);
    assert!(f.service.list_mappings("peer-a").unwrap().is_empty());
    assert!(f.service.mappings.rows("peer-a").unwrap().is_empty());
    assert!(!f.service.has_queued_frames("peer-a"));
}

/// A device keeps its local permission after restart without changing its peer.
#[tokio::test(flavor = "multi_thread")]
async fn ending_a_sync_is_local_and_survives_restart() {
    let f = Fixture::new();
    let session = f.reachable();
    f.service
        .channels
        .update("peer-a", ChannelKind::Bluetooth, true, None)
        .unwrap();
    f.service
        .update_mappings("peer-a", vec!["1".into()])
        .unwrap();
    drop(session);
    f.service.release_session("peer-a", ChannelKind::Bluetooth);
    f.service.update_mappings("peer-a", vec![]).unwrap();
    let rows = f.service.mappings.rows("peer-a").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "1");
    assert!(rows[0].2.is_some());
    assert!(f.service.list_mappings("peer-a").unwrap().is_empty());
    let reopened = Fixture::open(&f.app_dir);
    assert_eq!(reopened.service.mappings.rows("peer-a").unwrap(), rows);
    assert!(!reopened.service.has_queued_frames("peer-a"));
    let rx = reopened.reachable();
    let link = Link::default();
    let frames = link.frames.clone();
    reopened
        .service
        .start_session(Box::new(link), rx, "peer-a")
        .await;
    let frames = frames.lock().unwrap();
    assert!(frames.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn syncing_a_space_again_clears_its_local_end() {
    let f = Fixture::new();
    let session = f.reachable();
    f.service
        .channels
        .update("peer-a", ChannelKind::Bluetooth, true, None)
        .unwrap();
    f.service
        .update_mappings("peer-a", vec!["1".into()])
        .unwrap();
    f.service.update_mappings("peer-a", vec![]).unwrap();
    let rows = f.service.mappings.rows("peer-a").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "1");
    assert!(rows[0].2.is_some());
    f.service
        .update_mappings("peer-a", vec!["1".into()])
        .unwrap();
    let rows = f.service.mappings.rows("peer-a").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "1");
    assert_eq!(rows[0].2, None);
    assert_eq!(f.service.list_mappings("peer-a").unwrap(), vec!["1"]);
    drop(session);
    f.service.release_session("peer-a", ChannelKind::Bluetooth);
    let reopened = Fixture::open(&f.app_dir);
    assert_eq!(reopened.service.mappings.rows("peer-a").unwrap()[0].2, None);
    let rx = reopened.reachable();
    let link = Link::default();
    let frames = link.frames.clone();
    reopened
        .service
        .start_session(Box::new(link), rx, "peer-a")
        .await;
    assert!(
        frames.lock().unwrap().is_empty(),
        "session start must not change the peer's permission"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_comparison_sends_vectors_not_a_mapping_snapshot_when_a_session_starts() {
    let f = Fixture::new();
    f.map("1", None);
    let mut rx = f.reachable();
    let comparison = f.service.compare().unwrap();
    assert_eq!(comparison.peers.len(), 1);
    assert_eq!(comparison.peers[0].peer_device_id, "peer-a");
    assert_eq!(comparison.peers[0].sent_vectors, 1);
    let frames: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
    assert_eq!(frames.len(), 1);
    assert!(
        matches!(&frames[0], SessionCommand::Forward(PeerFrame::SpaceVersionVector { space_id, version_vector })
        if space_id == "1" && STANDARD.decode(version_vector).unwrap() == f.service.docs.version_vector("1").unwrap())
    );
    assert!(!frames.iter().any(|frame| matches!(
        frame,
        SessionCommand::Forward(PeerFrame::SpaceMappingUpdate { .. })
    )));
}
