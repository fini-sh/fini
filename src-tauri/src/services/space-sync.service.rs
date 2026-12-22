//! Version-vector sync for the spaces mapped to paired devices.
//! Each session carries Loro updates as opaque bytes. Device-only data stays local.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, Once, RwLock, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::models::{Event, Identity, Space};
use crate::repositories::db_data_source::QuestMove;
use crate::repositories::space_doc_data_source::{QuestDevice, SpacePeer};
use crate::repositories::{
    ChannelRepository, DeviceRepository, QuestRepository, ReminderRepository, SpaceDocDataSource,
    SpaceMappingRepository, SpaceRepository,
};
use crate::services::bluetooth_channel_service::BluetoothChannelService;
use crate::services::channel_service::{
    recv_frame, ChannelKind, ChannelService, CustomSpaceDescriptor, DataLink, DataLinkSender,
    PeerFrame, QuestMoveCheck, SessionHandler,
};
use crate::services::db::utc_now;
use crate::services::event_bus_service::EventBus;
use crate::services::network_channel_service::NetworkChannelService;

/// QUIC close codes of a session the peer rejected, which the connecting
/// side reads. There is no rejection frame (2026-10-13: TLS only).
pub const CLOSE_NOT_PAIRED: u32 = 1;
pub const CLOSE_CHANNEL_OFF: u32 = 2;
/// Both devices connected at once; the smaller device id's connection is
/// kept.
pub const CLOSE_CROSSED: u32 = 3;
pub const CLOSE_SESSION_ACTIVE: u32 = 4;
/// A session this device ended because its channel was switched off here:
/// QUIC's normal close, as iroh's own examples say "bye". Not a refusal:
/// the peer finds this device again the normal way once it advertises
/// again, as after a link lost out of range.
pub const CLOSE_BYE: u32 = 0;

/// Whether the peer closed a session with `close_code` because it did not
/// want it (not paired there, or the channel is off there): the
/// connecting side counts that as a failed attempt and waits before it
/// tries again. A crossing or an active session is no failure: the peer's
/// own session carries the work.
pub fn rejected_by_peer(close_code: Option<u32>) -> bool {
    matches!(close_code, Some(CLOSE_NOT_PAIRED | CLOSE_CHANNEL_OFF))
}

/// How long after this device's own connection to a peer became a session
/// a connection from that peer counts as a crossing. Later, it is a peer
/// that started again, and replaces the session.
pub const CROSSING_WINDOW: Duration = Duration::from_secs(3);

/// How long a new connection waits for the held session it replaces to
/// release its slot.
const HELD_SESSION_RELEASE_WAIT: Duration = Duration::from_secs(3);

/// The longest an idle, fully connected pair goes without a tick on
/// Android. Every moment that makes work possible wakes SpaceSync, so this
/// is a floor, not the time a change takes.
#[cfg(target_os = "android")]
const TICK_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// How long the keeper waits after a wake before it ticks: frames arrive
/// together, and each one wakes, so a burst becomes one tick.
const KEEPER_SETTLE: Duration = Duration::from_millis(150);

pub const EDIT_SETTLE: Duration = Duration::from_secs(2);
pub const COMPARE_INTERVAL: Duration = Duration::from_secs(30);
pub const UPDATES_COMPARE_INTERVAL: Duration = Duration::from_secs(1);
const QUEST_MOVE_CHECK_TIME: Duration = Duration::from_secs(15);
const SESSION_FRAME_COUNT: usize = 64;

/// How soon to try again with frames that a full session mailbox did not
/// take (`forward_pending`).
const PENDING_RETRY: Duration = Duration::from_secs(1);
/// How soon after a held session ends the channel tries to connect again.
const HELD_SESSION_RECONNECT: Duration = Duration::from_secs(2);

/// How long after a session ends the keeper looks again for work it left
/// unfinished.
const EXCHANGE_END_RECHECK: Duration = Duration::from_secs(60);

/// Why a sync request was rejected: shown to the person as it is.
pub const PEER_NOT_REACHABLE: &str = "The other device is not reachable right now";

/// What can go through a running session's mailbox.
#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub enum SessionCommand {
    /// A frame for the peer.
    Forward(PeerFrame),
    SendUpdates(PeerFrame, Arc<[u8]>),
}

impl SessionCommand {
    fn frame(&self) -> &PeerFrame {
        match self {
            Self::Forward(frame) | Self::SendUpdates(frame, _) => frame,
        }
    }
}

#[derive(Clone)]
struct SessionSender {
    frames: mpsc::Sender<SessionCommand>,
    close: Arc<tokio::sync::Notify>,
}

struct MoveCheck {
    check: QuestMoveCheck,
    row: QuestMove,
    mapping_number: String,
    sent_at: Instant,
}

#[derive(Debug, Clone, Serialize)]
pub struct SpaceSyncStatus {
    pub peer_device_id: Option<String>,
    pub mapped_space_ids: Vec<String>,
    pub last_synced_at: Option<String>,
    pub last_synced_at_by_space: BTreeMap<String, Option<String>>,
    pub end_of_sync_at_by_space: BTreeMap<String, Option<String>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SyncQueueSummary {
    pub peer_device_id: String,
    pub synced: bool,
    pub last_synced_at: Option<String>,
    pub other_version: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SpaceSyncPeerComparison {
    pub peer_device_id: String,
    pub sent_vectors: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct SpaceSyncComparison {
    pub peers: Vec<SpaceSyncPeerComparison>,
    pub compared_at: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct UnresolvedCustomSpace {
    pub space_id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SpaceMappingApplyResult {
    pub mapped_space_ids: Vec<String>,
    pub unresolved_custom_spaces: Vec<UnresolvedCustomSpace>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpaceResolutionMode {
    CreateNew,
    UseExisting,
}

/// The sessions running now, the frames waiting for a session, and the
/// frames that arrived and wait for a tick.
#[derive(Default)]
struct Sessions {
    /// One session for each (peer, channel kind) at most (ADR-0008 D10).
    running: HashMap<(String, ChannelKind), SessionSender>,
    /// Frames that wait for the next session with each peer.
    pending_frames: HashMap<String, Vec<SessionCommand>>,
    peer_version_vectors: HashMap<(String, String), Vec<u8>>,
    incoming_updates: Vec<(String, String, Vec<u8>)>,
    pending_updates: HashMap<String, (state::SpaceState, bool)>,
    incoming_vectors: Vec<(String, String, Vec<u8>)>,
    incoming_space_mapping_updates: HashMap<String, IncomingSpaceMappingUpdate>,
}

type LocalRows = (
    Vec<(String, i64)>,
    BTreeMap<String, Vec<crate::models::Reminder>>,
);

pub struct SpaceSyncInput {
    pub identity: Identity,
    pub docs: Arc<dyn SpaceDocDataSource>,
    pub quests: Arc<QuestRepository>,
    pub reminders: Arc<ReminderRepository>,
    pub spaces: Arc<SpaceRepository>,
    pub mappings: Arc<SpaceMappingRepository>,
    pub devices: Arc<DeviceRepository>,
    pub channels: Arc<ChannelRepository>,
    pub bus: Arc<EventBus>,
    pub network: Arc<NetworkChannelService>,
    pub bluetooth: Arc<BluetoothChannelService>,
}

pub struct SpaceSyncService {
    identity: Identity,
    docs: Arc<dyn SpaceDocDataSource>,
    quests: Arc<QuestRepository>,
    reminders: Arc<ReminderRepository>,
    spaces: Arc<SpaceRepository>,
    mappings: Arc<SpaceMappingRepository>,
    devices: Arc<DeviceRepository>,
    channels: Arc<ChannelRepository>,
    bus: Arc<EventBus>,
    network: Arc<NetworkChannelService>,
    bluetooth: Arc<BluetoothChannelService>,
    /// This object, for the tasks it starts.
    me: Weak<SpaceSyncService>,
    /// Raised when there is sync work, in either direction. `notify_one`: a
    /// wake raised while the keeper ticks waits until it next waits.
    wake: tokio::sync::Notify,
    /// When the last tick ran. `None` until the first.
    compared_at: Mutex<Option<Instant>>,
    /// For each paired device, the channels in the order a frame goes over
    /// them: the primary first (ADR-0007).
    channel_order: Mutex<HashMap<String, [ChannelKind; 2]>>,
    keeper_started: Once,
    stopping: tokio::sync::watch::Sender<bool>,
    #[cfg(feature = "ui-plane")]
    keeper_tasks: Mutex<Vec<tauri::async_runtime::JoinHandle<()>>>,
    /// Set when the webview starts to load its page. On Android the
    /// Activity context that the Bluetooth adapter and the foreground
    /// service need exists only from then on.
    activity_up: std::sync::atomic::AtomicBool,
    sessions: Mutex<Sessions>,
    comparison_lock: Mutex<()>,
    /// Complete writes use exclusive access; selected writes also hold their space locks.
    write_lock: RwLock<()>,
    local_writes: Mutex<BTreeMap<String, Arc<Mutex<()>>>>,
    comparison_requested: std::sync::atomic::AtomicBool,
    edited_at: Mutex<Option<Instant>>,
    cli_rows: Mutex<Option<LocalRows>>,
    cli_before: Mutex<Option<state::SpaceState>>,
    pending_local: Mutex<Option<state::SpaceState>>,
}

/// Releases the session claim when the exchange ends, including task cancellation.
struct SessionGuard<'a> {
    service: &'a SpaceSyncService,
    peer_device_id: &'a str,
    kind: ChannelKind,
}

impl Drop for SessionGuard<'_> {
    fn drop(&mut self) {
        self.service.release_session(self.peer_device_id, self.kind);
        // Durable document updates remain available for the next comparison.
        self.service.wake_after(EXCHANGE_END_RECHECK);
        self.service.wake_after(HELD_SESSION_RECONNECT);
    }
}

impl SpaceSyncService {
    pub fn new(input: SpaceSyncInput) -> Result<Arc<Self>, String> {
        let SpaceSyncInput {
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
        } = input;
        let cli_rows = Self::local_rows(&spaces)?;
        Ok(Arc::new_cyclic(|me| Self {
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
            me: me.clone(),
            wake: tokio::sync::Notify::new(),
            compared_at: Mutex::new(None),
            channel_order: Mutex::new(HashMap::new()),
            keeper_started: Once::new(),
            stopping: tokio::sync::watch::channel(false).0,
            #[cfg(feature = "ui-plane")]
            keeper_tasks: Mutex::new(Vec::new()),
            activity_up: std::sync::atomic::AtomicBool::new(false),
            sessions: Mutex::new(Sessions::default()),
            comparison_lock: Mutex::new(()),
            write_lock: RwLock::new(()),
            local_writes: Mutex::new(BTreeMap::new()),
            comparison_requested: std::sync::atomic::AtomicBool::new(true),
            edited_at: Mutex::new(None),
            cli_rows: Mutex::new(Some(cli_rows)),
            cli_before: Mutex::new(None),
            pending_local: Mutex::new(None),
        }))
    }

    fn check_running(&self) -> Result<(), String> {
        if *self.stopping.borrow() {
            Err("space sync is stopped".into())
        } else {
            Ok(())
        }
    }

    fn start_task(&self, future: impl std::future::Future<Output = ()> + Send + 'static) {
        let mut stopping = self.stopping.subscribe();
        let task = tauri::async_runtime::spawn(async move {
            tokio::select! {
                biased;
                _ = stopping.wait_for(|stop| *stop) => {},
                () = future => {},
            }
        });
        #[cfg(feature = "ui-plane")]
        self.keeper_tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(task);
        #[cfg(not(feature = "ui-plane"))]
        let _ = task;
    }

    pub fn stop_admission(&self) {
        self.stopping.send_replace(true);
        if let Ok(sessions) = self.sessions.lock() {
            for sender in sessions.running.values() {
                sender.close.notify_one();
            }
        }
    }

    pub fn shutdown(&self) {
        self.stop_admission();
        {
            let _comparison = self
                .comparison_lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let _write = self
                .write_lock
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        #[cfg(feature = "ui-plane")]
        let tasks: Vec<_> = self
            .keeper_tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain(..)
            .collect();
        #[cfg(feature = "ui-plane")]
        for task in tasks {
            if let Err(error) = tauri::async_runtime::block_on(task) {
                log::warn!("[space-sync] task stopped with an error: {error}");
            }
        }
        // SessionGuard releases each claim after the session loop ends.
        while !self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .running
            .is_empty()
        {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    pub fn create_local_space(
        &self,
        spaces: &crate::repositories::SpaceRepository,
        input: crate::models::CreateSpaceInput,
    ) -> Result<Space, String> {
        let _comparison = self
            .comparison_lock
            .lock()
            .map_err(|error| error.to_string())?;
        let _write = self.write_lock.write().map_err(|error| error.to_string())?;
        self.check_running()?;
        let space = spaces.create(input)?;
        self.bus.publish(Event::SpaceDataChanged);
        self.bus.publish(Event::SyncQueueChanged);
        self.wake();
        Ok(space)
    }

    pub fn update_local_selected<T>(
        &self,
        ids: &[String],
        write: impl FnOnce() -> Result<T, String>,
    ) -> Result<T, String> {
        self.check_running()?;
        if ids.is_empty() {
            return self.update_local(false, write);
        }
        let _admission = self.write_lock.read().map_err(|error| error.to_string())?;
        let owners = self.local_write_owners(ids)?;
        let _writes = owners
            .iter()
            .map(|owner| owner.lock().map_err(|error| error.to_string()))
            .collect::<Result<Vec<_>, _>>()?;
        self.check_running()?;
        let order_before = Self::local_rows(&self.spaces)?.0;
        let before = state::SpaceState::get_selected(self.docs.as_ref(), &self.reminders, ids)?;
        let result = write();
        let after = state::SpaceState::get_selected(self.docs.as_ref(), &self.reminders, ids)?;
        for (id, space) in &after.spaces {
            if before.spaces.get(id) != Some(space) {
                self.bus.publish(Event::SpaceUpdated {
                    space_id: id.clone(),
                });
            }
        }
        if order_before != Self::local_rows(&self.spaces)?.0 {
            self.bus.publish(Event::SpaceDataChanged);
        }
        before.publish_selected(&after, &self.bus, ids);
        // Keep the complete comparison baseline intact.
        if before.vectors != after.vectors {
            self.bus.publish(Event::SyncQueueChanged);
            self.wake();
        }
        result
    }

    fn local_write_owners(&self, ids: &[String]) -> Result<Vec<Arc<Mutex<()>>>, String> {
        let mut keys = ids.to_vec();
        keys.sort();
        keys.dedup();
        let mut owners = self
            .local_writes
            .lock()
            .map_err(|error| error.to_string())?;
        Ok(keys
            .iter()
            .map(|id| {
                owners
                    .entry(id.clone())
                    .or_insert_with(|| Arc::new(Mutex::new(())))
                    .clone()
            })
            .collect())
    }

    fn arc(&self) -> Arc<Self> {
        self.me
            .upgrade()
            .expect("SpaceSync lives as long as its tasks")
    }

    fn channel(&self, kind: ChannelKind) -> Arc<dyn ChannelService> {
        match kind {
            ChannelKind::Network => self.network.clone(),
            ChannelKind::Bluetooth => self.bluetooth.clone(),
        }
    }

    // ---- When sync runs ----

    /// There is sync work: run a tick soon. A missed wake costs time, never
    /// data.
    pub fn wake(&self) {
        if let Ok(mut edited) = self.edited_at.lock() {
            *edited = Some(Instant::now());
        }
        self.comparison_requested
            .store(true, std::sync::atomic::Ordering::Release);
        self.wake.notify_one();
    }

    fn start_comparison(&self) {
        self.comparison_requested
            .store(true, std::sync::atomic::Ordering::Release);
        self.wake.notify_one();
    }

    /// Wakes once `after` has passed: work that is due later.
    pub fn wake_after(&self, after: Duration) {
        let space_sync = self.arc();
        tauri::async_runtime::spawn(async move {
            tokio::time::sleep(after).await;
            space_sync.wake.notify_one();
        });
    }

    /// The webview started to load its page: on Android the Activity is up.
    pub fn record_activity_up(&self) {
        self.activity_up
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether a tick may use what needs the Android Activity (the Bluetooth
    /// channel, the foreground service). Always true off Android.
    fn activity_ready(&self) -> bool {
        cfg!(not(target_os = "android"))
            || self.activity_up.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[cfg(target_os = "android")]
    fn is_comparison_due(&self) -> bool {
        match self.compared_at.lock() {
            Ok(at) => at.is_none_or(|at| at.elapsed() >= TICK_INTERVAL),
            Err(_) => true,
        }
    }

    /// Starts the keeper: the task that ticks when woken, and on Android
    /// also when no tick ran in `TICK_INTERVAL`. And the task that wakes on
    /// the events that make sync work possible. Started at app start, so
    /// held connections come up while the frontend still loads.
    pub fn start(&self) {
        self.keeper_started.call_once(|| {
            let space_sync = self.arc();
            self.start_task(async move { space_sync.start_keeper().await });
            let space_sync = self.arc();
            self.start_task(async move { space_sync.receive_events().await });
        });
    }

    async fn start_keeper(self: Arc<Self>) {
        loop {
            // Registered before the wait, so a wake raised during a tick is
            // kept.
            let woken = self.wake.notified();
            #[cfg(target_os = "android")]
            {
                tokio::select! {
                    _ = tokio::time::sleep(TICK_INTERVAL) => {
                        if !self.is_comparison_due() {
                            continue;
                        }
                    }
                    _ = woken => {}
                }
            }
            #[cfg(not(target_os = "android"))]
            woken.await;
            tokio::time::sleep(KEEPER_SETTLE).await;
            // The tick is blocking (SQLite and the sessions it starts), so it
            // runs off the async workers.
            if let Err(err) = tokio::task::block_in_place(|| self.compare()) {
                log::warn!("[space_sync][keeper] tick failed: {err}");
            }
            if let Err(err) = tokio::task::block_in_place(|| self.update_local(false, || Ok(()))) {
                log::warn!("[space-sync] complete reference update failed: {err}");
                self.wake_after(COMPARE_INTERVAL);
            }
        }
    }

    /// Wakes, and closes sessions, on the events of the other services.
    async fn receive_events(self: Arc<Self>) {
        let mut events = self.bus.subscribe();
        loop {
            match events.recv().await {
                Ok(event) => self.receive_event(event),
                // Missed events: look at everything again.
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    self.close_switched_off_sessions();
                    self.wake();
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
            }
        }
    }

    fn receive_event(&self, event: Event) {
        match event {
            // A pair or a channel changed: a session on a channel that is
            // not on any more ends, a kept frame goes, and the channel order
            // may be different. A channel that is on
            // now needs its session: the tick starts it. A new pair's first
            // session must not wait for some other event.
            Event::PairedDevicesChanged | Event::ChannelsChanged { .. } => {
                self.close_switched_off_sessions();
                self.wake();
            }
            // Domain edits and channel changes can make sync work possible.
            Event::DeviceHeard { .. }
            | Event::ConnectChanged { .. }
            | Event::QuestCreated { .. }
            | Event::QuestUpdated { .. }
            | Event::QuestRestored { .. }
            | Event::QuestPurged { .. }
            | Event::SpaceUpdated { .. }
            | Event::SpaceDataChanged
            | Event::QuestDeleted { .. }
            | Event::AdapterChanged => self.wake(),
            _ => {}
        }
    }

    /// Ends every session whose pair or channel is not on any more.
    fn close_switched_off_sessions(&self) {
        let running: Vec<(String, ChannelKind)> = match self.sessions.lock() {
            Ok(sessions) => sessions.running.keys().cloned().collect(),
            Err(_) => return,
        };
        for (peer, kind) in running {
            let on = self.channels.is_enabled(&peer, kind);
            if !on {
                log::info!("[space_sync] {peer} {kind:?}: the channel is not on any more; ending its session");
                self.close_session_on(&peer, kind);
            }
        }
    }

    // ---- Sessions ----

    /// Registers a session (ADR-0008 D10). At most one for each (peer,
    /// channel kind); `false` means one runs already. Frames that wait for
    /// the peer go first.
    fn try_claim_session(
        &self,
        peer_device_id: &str,
        kind: ChannelKind,
        frames: mpsc::Sender<SessionCommand>,
    ) -> bool {
        let sender = SessionSender {
            frames,
            close: Arc::new(tokio::sync::Notify::new()),
        };
        let queued = {
            let Ok(mut sessions) = self.sessions.lock() else {
                return false;
            };
            if self.check_running().is_err() {
                return false;
            }
            let key = (peer_device_id.to_string(), kind);
            if sessions.running.contains_key(&key) {
                return false;
            }
            sessions.running.insert(key, sender.clone());
            sessions
                .pending_frames
                .remove(peer_device_id)
                .unwrap_or_default()
        };
        // What the new mailbox cannot take waits, before anything queued
        // since, for the next session.
        let mut left_over = Vec::new();
        for frame in queued {
            if !left_over.is_empty() || sender.frames.try_send(frame.clone()).is_err() {
                left_over.push(frame);
            }
        }
        if !left_over.is_empty() {
            if let Ok(mut sessions) = self.sessions.lock() {
                sessions
                    .pending_frames
                    .entry(peer_device_id.to_string())
                    .or_default()
                    .splice(0..0, left_over);
            }
        }
        self.bus.publish(Event::SessionChanged {
            peer_device_id: peer_device_id.to_string(),
            kind,
            established: true,
        });
        // A session that comes up makes waiting work sendable.
        self.start_comparison();
        true
    }

    fn release_session(&self, peer_device_id: &str, kind: ChannelKind) {
        let removed = match self.sessions.lock() {
            Ok(mut sessions) => sessions
                .running
                .remove(&(peer_device_id.to_string(), kind))
                .is_some(),
            Err(_) => return,
        };
        if self.has_queued_frames(peer_device_id) {
            self.wake();
        }
        if removed {
            self.bus.publish(Event::SessionChanged {
                peer_device_id: peer_device_id.to_string(),
                kind,
                established: false,
            });
        }
    }

    /// The channel of a session that runs with this peer now, if any --
    /// Network first when both do.
    pub fn active_session_channel(&self, peer_device_id: &str) -> Option<ChannelKind> {
        let sessions = self.sessions.lock().ok()?;
        [ChannelKind::Network, ChannelKind::Bluetooth]
            .into_iter()
            .find(|kind| {
                sessions
                    .running
                    .contains_key(&(peer_device_id.to_string(), *kind))
            })
    }

    /// Whether a session runs with this peer on this channel kind.
    pub fn has_session_on(&self, peer_device_id: &str, kind: ChannelKind) -> bool {
        self.sessions.lock().is_ok_and(|sessions| {
            sessions
                .running
                .contains_key(&(peer_device_id.to_string(), kind))
        })
    }

    /// Whether a session runs with this peer on any channel.
    pub fn has_any_session(&self, peer_device_id: &str) -> bool {
        self.sessions
            .lock()
            .is_ok_and(|sessions| sessions.running.keys().any(|(id, _)| id == peer_device_id))
    }

    fn forward(
        sessions: &Sessions,
        peer_device_id: &str,
        frame: SessionCommand,
        order: [ChannelKind; 2],
    ) -> bool {
        order
            .into_iter()
            .filter_map(|kind| sessions.running.get(&(peer_device_id.to_string(), kind)))
            .next()
            .is_some_and(|sender| sender.frames.try_send(frame).is_ok())
    }

    /// Sends a frame now or retains it in memory until a session can take it.
    pub fn queue_for_peer(&self, peer_device_id: &str, frame: PeerFrame) {
        self.send_command(peer_device_id, SessionCommand::Forward(frame));
    }

    fn send_command(&self, peer_device_id: &str, frame: SessionCommand) {
        let order = self.channel_order_for(peer_device_id);
        let sent = {
            let Ok(mut sessions) = self.sessions.lock() else {
                return;
            };
            let waiting = sessions
                .pending_frames
                .get(peer_device_id)
                .is_some_and(|q| !q.is_empty());
            let sent = !waiting && Self::forward(&sessions, peer_device_id, frame.clone(), order);
            if !sent {
                sessions
                    .pending_frames
                    .entry(peer_device_id.to_string())
                    .or_default()
                    .push(frame);
            }
            sent
        };
        if !sent {
            self.wake.notify_one();
        }
    }

    /// Sends the frames that wait for a peer into its running session, as
    /// far as its mailbox takes them, in order. A held session claims only
    /// once (`try_claim_session`), so without this, frames behind a full
    /// mailbox waited until the connection ended. Frames that still wait get
    /// another tick after `PENDING_RETRY`.
    fn forward_pending(&self) {
        let peers: Vec<String> = match self.sessions.lock() {
            Ok(sessions) => sessions
                .pending_frames
                .iter()
                .filter(|(_, queue)| !queue.is_empty())
                .map(|(peer_device_id, _)| peer_device_id.clone())
                .collect(),
            Err(_) => return,
        };
        let mut still_waiting = false;
        for peer_device_id in peers {
            let order = self.channel_order_for(&peer_device_id);
            let Ok(mut sessions) = self.sessions.lock() else {
                return;
            };
            let Some(sender) = order.into_iter().find_map(|kind| {
                sessions
                    .running
                    .get(&(peer_device_id.clone(), kind))
                    .cloned()
            }) else {
                continue;
            };
            let queue = sessions.pending_frames.entry(peer_device_id).or_default();
            while let Some(frame) = queue.first() {
                if sender.frames.try_send(frame.clone()).is_err() {
                    break;
                }
                queue.remove(0);
            }
            still_waiting |= !queue.is_empty();
        }
        if still_waiting {
            self.wake_after(PENDING_RETRY);
        }
    }

    fn has_queued_frames(&self, peer_device_id: &str) -> bool {
        self.sessions.lock().is_ok_and(|sessions| {
            sessions
                .pending_frames
                .get(peer_device_id)
                .is_some_and(|q| !q.is_empty())
        })
    }

    /// Ends a running session on this channel. `false` if none ran.
    /// The close signal is independent of queued frames and blocked writes.
    pub fn close_session_on(&self, peer_device_id: &str, kind: ChannelKind) -> bool {
        let sender = match self.sessions.lock() {
            Ok(sessions) => match sessions.running.get(&(peer_device_id.to_string(), kind)) {
                Some(sender) => sender.clone(),
                None => return false,
            },
            Err(_) => return false,
        };
        if sender.frames.is_closed() {
            return false;
        }
        sender.close.notify_one();
        true
    }

    /// For the test switch (debug builds): ends every session on this
    /// channel.
    #[cfg(feature = "devtools")]
    pub fn end_sessions_on(&self, kind: ChannelKind) {
        let peers: Vec<String> = match self.sessions.lock() {
            Ok(sessions) => sessions
                .running
                .keys()
                .filter(|(_, k)| *k == kind)
                .map(|(p, _)| p.clone())
                .collect(),
            Err(_) => return,
        };
        for peer in peers {
            self.close_session_on(&peer, kind);
        }
    }

    /// The space mapping requests that arrived, oldest first, once.
    pub fn take_space_mapping_updates(&self) -> Vec<IncomingSpaceMappingUpdate> {
        let Ok(mut sessions) = self.sessions.lock() else {
            return Vec::new();
        };
        let mut updates: Vec<IncomingSpaceMappingUpdate> = sessions
            .incoming_space_mapping_updates
            .drain()
            .map(|(_, update)| update)
            .collect();
        updates.sort_by(|a, b| a.sent_at.cmp(&b.sent_at));
        updates
    }

    /// How many space mapping requests wait.
    pub fn space_mapping_update_count(&self) -> usize {
        self.sessions
            .lock()
            .map(|sessions| sessions.incoming_space_mapping_updates.len())
            .unwrap_or(0)
    }

    /// How many sessions run.
    pub fn session_count(&self) -> usize {
        self.sessions
            .lock()
            .map(|sessions| sessions.running.len())
            .unwrap_or(0)
    }

    /// Runs the session on a link to `peer_device_id` over `kind`, until it
    /// ends. `Err(link)` gives the link back when one runs already. Returns
    /// the close code the peer ended the link with, if it did.
    async fn hold_session(
        &self,
        link: Box<dyn DataLink>,
        peer_device_id: &str,
        kind: ChannelKind,
        on_held: Box<dyn FnOnce() + Send + '_>,
    ) -> Result<Option<u32>, Box<dyn DataLink>> {
        let (tx, rx) = mpsc::channel(SESSION_FRAME_COUNT);
        if !self.try_claim_session(peer_device_id, kind, tx) {
            return Err(link);
        }
        on_held();
        let close_code = self.start_session(link, rx, peer_device_id).await;
        Ok(close_code)
    }

    /// Exchange vectors and updates until the link ends or the channel closes.
    async fn start_session(
        &self,
        mut link: Box<dyn DataLink>,
        rx: mpsc::Receiver<SessionCommand>,
        peer_device_id: &str,
    ) -> Option<u32> {
        let mut close_code = None;
        let kind = link.kind();
        let _session = SessionGuard {
            service: self,
            peer_device_id,
            kind,
        };
        let mut partial_updates = HashMap::new();
        let move_checks = Mutex::new(HashMap::new());
        let session = self.sessions.lock().ok().and_then(|sessions| {
            sessions
                .running
                .get(&(peer_device_id.to_string(), kind))
                .cloned()
        });
        let close = session
            .as_ref()
            .map(|sender| sender.close.clone())
            .unwrap_or_default();

        let key = link.peer_key();
        match link.remove_sender() {
            Ok(mut sender) => {
                // One writer future completes each frame before it reads the next queued frame.
                let outbound = self.send_session_frames(
                    sender.as_mut(),
                    rx,
                    peer_device_id,
                    kind,
                    key.as_deref(),
                    &move_checks,
                );
                tokio::pin!(outbound);
                let mut comparison = tokio::time::interval(COMPARE_INTERVAL);
                loop {
                    tokio::select! {
                        _ = close.notified() => {
                            link.close(CLOSE_BYE, "bye");
                            break;
                        }
                        result = &mut outbound => {
                            if let Err(err) = result {
                                log::info!("[exchange] {peer_device_id} {kind:?}: send error: {err}");
                            }
                            link.close(CLOSE_BYE, "bye");
                            break;
                        }
                        _ = comparison.tick() => self.start_comparison(),
                        inbound = recv_frame(link.as_mut()) => {
                            let frame = match inbound {
                                Some(Ok(frame)) => frame,
                                Some(Err(err)) => {
                                    let from = link.peer_addr().unwrap_or_else(|| "?".to_string());
                                    log::info!("[exchange] {peer_device_id} {kind:?} from {from}: link error: {err}");
                                    link.close(CLOSE_BYE, "bye");
                                    break;
                                }
                                None => {
                                    let why = link.close_reason().unwrap_or_default();
                                    log::info!("[exchange] {peer_device_id} {kind:?}: peer closed the link {why}");
                                    close_code = link.close_code();
                                    break;
                                }
                            };
                            if !self.channels.is_enabled(peer_device_id, kind) {
                                link.close(CLOSE_BYE, "bye");
                                break;
                            }
                            match frame {
                                PeerFrame::QuestDevice { .. } | PeerFrame::SpaceApproval { .. }
                                | PeerFrame::QuestMoveCheck(_) | PeerFrame::QuestMoveDecision { .. } => {
                                    if let (Some(key), Some(session)) = (key.as_deref(), session.as_ref()) {
                                        let peer = SpacePeer {
                                            device_id: peer_device_id, key, kind, local_key: &self.identity.endpoint_id,
                                        };
                                        if let Err(error) = self.receive_pinned_frame(frame, &peer, &session.frames, &move_checks) {
                                            log::warn!("Cannot read the peer frame: {error}");
                                        }
                                    }
                                }
                                _ => self.receive_frame(frame, peer_device_id, &mut partial_updates).await,
                            }
                        }
                    }
                }
            }
            Err(err) => {
                log::warn!("[exchange] {peer_device_id} {kind:?}: sender error: {err}");
                link.close(CLOSE_BYE, "bye");
            }
        }

        close_code
    }

    async fn send_session_frames(
        &self,
        sender: &mut dyn DataLinkSender,
        mut rx: mpsc::Receiver<SessionCommand>,
        peer_device_id: &str,
        kind: ChannelKind,
        key: Option<&str>,
        move_checks: &Mutex<HashMap<String, MoveCheck>>,
    ) -> Result<(), String> {
        // Keep the diagnostic address before queued session frames.
        if kind == ChannelKind::Network {
            if let Some(address) = crate::services::device_service::local_bluetooth_address().await
            {
                sender
                    .send_frame(&PeerFrame::BluetoothAddressUpdate { address })
                    .await?;
            }
        }
        let peer = key.map(|key| SpacePeer {
            device_id: peer_device_id,
            key,
            kind,
            local_key: &self.identity.endpoint_id,
        });
        while let Some(command) = rx.recv().await {
            let (frame, vector) = match command {
                SessionCommand::Forward(frame) => (frame, None),
                SessionCommand::SendUpdates(frame, vector) => (frame, Some(vector)),
            };
            // A queued frame cannot keep an ended local mapping alive.
            let allowed = self.channels.is_enabled(peer_device_id, kind)
                && match &frame {
                    PeerFrame::SpaceVersionVector {
                        space_id,
                        version_vector,
                    } => {
                        self.devices.has_pinned_key(peer_device_id, key)
                            && self
                                .mappings
                                .is_active(peer_device_id, space_id)
                                .unwrap_or(false)
                            && self.docs.version_vector(space_id).is_ok_and(|vector| {
                                STANDARD.encode(vector).as_str() == version_vector
                            })
                    }
                    PeerFrame::SpaceUpdates { space_id, .. } => {
                        key.zip(vector).is_some_and(|(key, vector)| {
                            self.spaces
                                .record_space_device(
                                    space_id,
                                    &vector,
                                    peer_device_id,
                                    key,
                                    kind,
                                    &self.identity.endpoint_id,
                                )
                                .unwrap_or(false)
                        })
                    }
                    PeerFrame::SpaceMappingUpdate {
                        mapped_space_ids, ..
                    } => mapped_space_ids
                        .iter()
                        .all(|id| self.mappings.is_active(peer_device_id, id).unwrap_or(false)),
                    PeerFrame::QuestDevice { device, accepted } => {
                        *accepted
                            && device.device_id == peer_device_id
                            && self.devices.has_pinned_key(peer_device_id, key)
                            && self
                                .mappings
                                .is_active(peer_device_id, &device.space_id)
                                .unwrap_or(false)
                    }
                    PeerFrame::QuestMoveCheck(check) => peer.as_ref().is_some_and(|peer| {
                        self.has_move_check(check, peer, move_checks)
                            .unwrap_or(false)
                    }),
                    PeerFrame::QuestMoveDecision { check, approved } => {
                        *approved
                            && peer.as_ref().is_some_and(|peer| {
                                self.has_space_approval(check, peer).unwrap_or(false)
                            })
                    }
                    PeerFrame::SpaceApproval { .. } => false,
                    _ => true,
                };
            if allowed {
                sender.send_frame(&frame).await?;
                if let (PeerFrame::SpaceVersionVector { space_id, .. }, Some(peer)) =
                    (&frame, &peer)
                {
                    self.send_quest_devices(sender, space_id, peer).await?;
                    if self.channels.is_enabled(peer.device_id, peer.kind)
                        && self.devices.has_pinned_key(peer.device_id, Some(peer.key))
                    {
                        if let Ok(Some(approval_number)) =
                            self.mappings
                                .space_approval(peer.device_id, space_id, peer.key)
                        {
                            sender
                                .send_frame(&PeerFrame::SpaceApproval {
                                    space_id: space_id.clone(),
                                    approval_number,
                                })
                                .await?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn send_quest_devices(
        &self,
        sender: &mut dyn DataLinkSender,
        space: &str,
        peer: &SpacePeer<'_>,
    ) -> Result<(), String> {
        let devices = match self.docs.list_quest_devices(space, peer) {
            Ok(devices) => devices,
            Err(error) => {
                log::warn!("Cannot read quest devices: {error}");
                return Ok(());
            }
        };
        for device in devices {
            if !self.channels.is_enabled(peer.device_id, peer.kind)
                || !self.devices.has_pinned_key(peer.device_id, Some(peer.key))
                || !self.mappings.is_active(peer.device_id, space)?
            {
                break;
            }
            sender
                .send_frame(&PeerFrame::QuestDevice {
                    device,
                    accepted: false,
                })
                .await?;
        }
        Ok(())
    }

    fn receive_pinned_frame(
        &self,
        frame: PeerFrame,
        peer: &SpacePeer<'_>,
        frames: &mpsc::Sender<SessionCommand>,
        checks: &Mutex<HashMap<String, MoveCheck>>,
    ) -> Result<bool, String> {
        if !self.channels.is_enabled(peer.device_id, peer.kind)
            || !self.devices.has_pinned_key(peer.device_id, Some(peer.key))
        {
            return Ok(false);
        }
        match frame {
            PeerFrame::QuestDevice { device, accepted } => {
                self.receive_quest_device(device, accepted, peer, frames)?;
            }
            PeerFrame::SpaceApproval {
                space_id,
                approval_number,
            } => {
                self.send_move_checks(&space_id, &approval_number, peer, frames, checks)?;
            }
            PeerFrame::QuestMoveCheck(check) => {
                if uuid::Uuid::try_parse(&check.check_number).is_ok()
                    && self.has_space_approval(&check, peer)?
                {
                    let _ =
                        frames.try_send(SessionCommand::Forward(PeerFrame::QuestMoveDecision {
                            check,
                            approved: true,
                        }));
                }
            }
            PeerFrame::QuestMoveDecision { check, approved } => {
                let current = self.has_move_check(&check, peer, checks)?;
                let mut checks = checks.lock().map_err(|error| error.to_string())?;
                if checks
                    .get(&check.check_number)
                    .is_some_and(|value| value.check == check)
                {
                    checks.remove(&check.check_number);
                }
                if current && approved {
                    // This decision does not change the quest or complete the move.
                    log::debug!("The peer approves the space for the quest move.");
                    return Ok(true);
                }
            }
            _ => {}
        }
        Ok(false)
    }

    fn has_space_approval(
        &self,
        check: &QuestMoveCheck,
        peer: &SpacePeer<'_>,
    ) -> Result<bool, String> {
        Ok(self.devices.has_pinned_key(peer.device_id, Some(peer.key))
            && self
                .mappings
                .space_approval(peer.device_id, &check.space_id, peer.key)?
                .as_ref()
                == Some(&check.approval_number))
    }

    fn send_move_checks(
        &self,
        space: &str,
        approval_number: &str,
        peer: &SpacePeer<'_>,
        frames: &mpsc::Sender<SessionCommand>,
        checks: &Mutex<HashMap<String, MoveCheck>>,
    ) -> Result<(), String> {
        if uuid::Uuid::try_parse(approval_number).is_err() {
            return Ok(());
        }
        let Some(mapping_number) = self.mappings.space_mapping_number(peer.device_id, space)?
        else {
            return Ok(());
        };
        let rows = self.docs.list_quest_moves(space, peer.local_key)?;
        let mut checks = checks.lock().map_err(|error| error.to_string())?;
        checks.retain(|_, value| {
            value.sent_at.elapsed() < QUEST_MOVE_CHECK_TIME
                && (value.check.space_id != space
                    || (value.mapping_number == mapping_number
                        && value.check.approval_number == approval_number
                        && rows.contains(&value.row)))
        });
        for row in rows {
            if checks.len() == SESSION_FRAME_COUNT {
                break;
            }
            if checks.values().any(|value| value.row == row) {
                continue;
            }
            let check = QuestMoveCheck {
                space_id: space.into(),
                approval_number: approval_number.into(),
                check_number: uuid::Uuid::new_v4().to_string(),
            };
            if frames
                .try_send(SessionCommand::Forward(PeerFrame::QuestMoveCheck(
                    check.clone(),
                )))
                .is_err()
            {
                break;
            }
            checks.insert(
                check.check_number.clone(),
                MoveCheck {
                    check,
                    row,
                    mapping_number: mapping_number.clone(),
                    sent_at: Instant::now(),
                },
            );
        }
        Ok(())
    }

    fn has_move_check(
        &self,
        check: &QuestMoveCheck,
        peer: &SpacePeer<'_>,
        checks: &Mutex<HashMap<String, MoveCheck>>,
    ) -> Result<bool, String> {
        let checks = checks.lock().map_err(|error| error.to_string())?;
        let Some(value) = checks.get(&check.check_number) else {
            return Ok(false);
        };
        Ok(value.check == *check
            && value.sent_at.elapsed() < QUEST_MOVE_CHECK_TIME
            && self.devices.has_pinned_key(peer.device_id, Some(peer.key))
            && self
                .mappings
                .space_mapping_number(peer.device_id, &check.space_id)?
                .as_ref()
                == Some(&value.mapping_number)
            && self
                .docs
                .list_quest_moves(&check.space_id, peer.local_key)?
                .contains(&value.row))
    }

    fn receive_quest_device(
        &self,
        device: QuestDevice,
        accepted: bool,
        peer: &SpacePeer<'_>,
        frames: &mpsc::Sender<SessionCommand>,
    ) -> Result<(), String> {
        if !self.devices.has_pinned_key(peer.device_id, Some(peer.key))
            || !self.mappings.is_active(peer.device_id, &device.space_id)?
        {
            return Ok(());
        }
        let _admission = self.write_lock.read().map_err(|error| error.to_string())?;
        let owners = self.local_write_owners(std::slice::from_ref(&device.space_id))?;
        let _write = owners[0].lock().map_err(|error| error.to_string())?;
        self.check_running()?;
        if accepted {
            self.docs.set_quest_device_accepted(&device, peer)?;
        } else if self.docs.accept_quest_device(&device, peer)? {
            // If the mailbox is full, the next comparison sends the offer again.
            let _ = frames.try_send(SessionCommand::Forward(PeerFrame::QuestDevice {
                device,
                accepted: true,
            }));
        }
        Ok(())
    }

    async fn receive_frame(
        &self,
        frame: PeerFrame,
        peer_device_id: &str,
        partial_updates: &mut HashMap<String, IncomingSpaceUpdates>,
    ) {
        match frame {
            PeerFrame::SpaceVersionVector { space_id, version_vector } => {
                if !self.mappings.is_active(peer_device_id, &space_id).unwrap_or(false) { return; }
                let Ok(bytes) = STANDARD.decode(version_vector) else { return; };
                if let Ok(mut sessions) = self.sessions.lock() {
                    sessions.incoming_vectors.push((peer_device_id.to_string(), space_id, bytes));
                }
                self.wake.notify_one();
            }
            PeerFrame::SpaceUpdates { space_id, updates, update_id, offset, total_len } => {
                if !self.mappings.is_active(peer_device_id, &space_id).unwrap_or(false) {
                    partial_updates.remove(&space_id);
                    return;
                }
                let Ok(bytes) = STANDARD.decode(updates) else { return; };
                if offset == 0 {
                    partial_updates.insert(space_id.clone(), IncomingSpaceUpdates {
                        update_id: update_id.clone(), total_len, bytes: Vec::new(),
                    });
                }
                let Some(partial) = partial_updates.get_mut(&space_id) else { return; };
                if partial.update_id != update_id { return; }
                if partial.total_len != total_len || partial.bytes.len() != offset
                    || bytes.is_empty() || bytes.len() > total_len.saturating_sub(offset)
                {
                    partial_updates.remove(&space_id);
                    return;
                }
                partial.bytes.extend_from_slice(&bytes);
                if partial.bytes.len() != total_len { return; }
                let bytes = partial_updates.remove(&space_id).unwrap().bytes;
                if let Ok(mut sessions) = self.sessions.lock() {
                    sessions.incoming_updates.push((peer_device_id.to_string(), space_id, bytes));
                }
                self.wake.notify_one();
            }
            PeerFrame::SpaceMappingUpdate { mapped_space_ids, custom_spaces, sent_at } => {
                let first_space_id = mapped_space_ids.first().cloned().unwrap_or_else(|| "none".to_string());
                let key = format!("{peer_device_id}:{first_space_id}:{sent_at}");
                let update = IncomingSpaceMappingUpdate {
                    from_device_id: peer_device_id.to_string(),
                    mapped_space_ids,
                    custom_spaces,
                    sent_at,
                };
                if let Ok(mut sessions) = self.sessions.lock() {
                    sessions.incoming_space_mapping_updates.insert(key, update);
                }
                // The frontend takes it.
                self.bus.publish(Event::SpaceMappingRequestsChanged);
            }
            PeerFrame::BluetoothAddressUpdate { address } => {
                let Some(address) = crate::services::device_service::normalize_bluetooth_address(&address) else {
                    return;
                };
                // Diagnostics only, onto a channel that exists.
                self.channels.record_address(peer_device_id, ChannelKind::Bluetooth, &address);
            }
            // Frames before a session go to `DeviceService`, never here.
            PeerFrame::PairStart(_)
            | PeerFrame::PairAccept(_)
            | PeerFrame::PairComplete(_)
            | PeerFrame::IdentifyDevice { .. }
            | PeerFrame::DeviceIdentified { .. }
            // This frame uses the pinned key of the link.
            | PeerFrame::QuestDevice { .. }
            | PeerFrame::SpaceApproval { .. }
            | PeerFrame::QuestMoveCheck(_)
            | PeerFrame::QuestMoveDecision { .. }
            // A frame type this build does not know: skipped, so that the
            // session keeps running.
            | PeerFrame::Unknown => {}
        }
    }

    /// The checks of a sync connection a peer opened: who it is (the key
    /// TLS proved), whether the channel is on here, and whether it crosses
    /// this device's own connection. Then the session runs, or the
    /// connection closes with a code (`CLOSE_*`).
    async fn accept_session(&self, mut link: Box<dyn DataLink>) {
        let kind = link.kind();
        let from_addr = link.peer_addr().unwrap_or_default();
        let device_id = link.peer_key().and_then(|key| {
            self.devices
                .find(crate::repositories::DeviceFilter::PinnedKey(&key))
                .ok()
                .flatten()
                .map(|device| device.peer_device_id)
        });
        let Some(device_id) = device_id else {
            log::warn!("[space_sync][accept] {kind:?} session from {from_addr} rejected: its key is pinned for no pair");
            link.close(CLOSE_NOT_PAIRED, "not paired; pair the devices again");
            return;
        };
        log::info!("[space_sync][accept] {kind:?} session from {device_id} via {from_addr}");

        // ADR-0011 D3: a session needs the channel On here too. A peer whose
        // own switch is on keeps connecting. A missing or unreadable row is
        // Off.
        let on = self
            .channels
            .find(&device_id, kind)
            .is_some_and(|channel| channel.enabled);
        if !on {
            log::warn!("[space_sync][accept] {kind:?} session from {device_id} rejected: the channel is off for this pair");
            link.close(CLOSE_CHANNEL_OFF, "the channel is off for this pair");
            if kind == ChannelKind::Bluetooth {
                self.bluetooth.note_refused(&device_id);
            }
            return;
        }

        // Both devices connected at once: the connection from the smaller
        // device id is kept on both sides.
        let connecting = self.channel(kind).connecting(&device_id);
        if connecting && self.identity.device_id.as_str() < device_id.as_str() {
            log::info!("[space_sync][accept] {kind:?} session from {device_id} rejected: this device's connection is kept");
            link.close(
                CLOSE_CROSSED,
                "crossed connections: the other device's connection is kept",
            );
            return;
        }

        // A held session ends only when its connection drops, so a peer
        // that connects again started again, and the old connection is
        // dead: the old session goes. Wait until it released its slot.
        if self.close_session_on(&device_id, kind) {
            log::info!("[space_sync][accept] {kind:?} {device_id} connected again; closing its held session");
            let until = tokio::time::Instant::now() + HELD_SESSION_RELEASE_WAIT;
            while self.has_session_on(&device_id, kind) && tokio::time::Instant::now() < until {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }

        let held = self
            .hold_session(
                link,
                &device_id,
                kind,
                Box::new(|| {
                    log::info!("[space_sync][accept] {kind:?} session with {device_id} accepted");
                }),
            )
            .await;
        match held {
            // The BLE link closes in ble-gatt-iroh once no iroh connection
            // is left on it, after the close frame went out.
            Ok(_) => {}
            Err(mut link) => {
                log::warn!("[space_sync][accept] {kind:?} session from {device_id} rejected: a session is already active");
                link.close(
                    CLOSE_SESSION_ACTIVE,
                    "a session is already active on this channel",
                );
            }
        }
    }

    // ---- Channel order ----

    /// Reads, for each paired device, which channel a frame goes over
    /// first (the primary, ADR-0007).
    fn record_channel_order(&self, peer_device_ids: &[String]) {
        let orders: Vec<(String, [ChannelKind; 2])> = peer_device_ids
            .iter()
            .map(|peer| {
                (
                    peer.clone(),
                    Self::channel_order(self.channels.primary_kind(peer)),
                )
            })
            .collect();
        if let Ok(mut order) = self.channel_order.lock() {
            order.clear();
            order.extend(orders);
        }
    }

    /// The channels a frame for `peer_device_id` goes over, in order.
    pub fn channel_order_for(&self, peer_device_id: &str) -> [ChannelKind; 2] {
        self.channel_order
            .lock()
            .ok()
            .and_then(|order| order.get(peer_device_id).copied())
            .unwrap_or_else(|| Self::channel_order(None))
    }

    /// The primary first (ADR-0007), otherwise Network first.
    fn channel_order(primary: Option<ChannelKind>) -> [ChannelKind; 2] {
        match primary {
            Some(ChannelKind::Bluetooth) => [ChannelKind::Bluetooth, ChannelKind::Network],
            _ => [ChannelKind::Network, ChannelKind::Bluetooth],
        }
    }

    // ---- The tick ----

    /// Compare vectors independently of the selected quest values.
    pub fn compare(&self) -> Result<SpaceSyncComparison, String> {
        self.check_running()?;
        let _comparison = self.comparison_lock.lock().map_err(|e| e.to_string())?;
        self.check_running()?;
        if let Ok(mut at) = self.compared_at.lock() {
            *at = Some(Instant::now());
        }
        let peers = self.devices.ids();
        self.record_channel_order(&peers);
        self.forward_pending();
        self.network.clone().connect_paired_devices();
        if self.activity_ready() {
            self.bluetooth.clone().connect_paired_devices();
        }
        #[cfg(target_os = "android")]
        if self.activity_ready() {
            start_sync_service_once();
        }
        let (vectors, updates, mut pending_updates) = {
            let mut sessions = self.sessions.lock().map_err(|e| e.to_string())?;
            (
                std::mem::take(&mut sessions.incoming_vectors),
                std::mem::take(&mut sessions.incoming_updates),
                std::mem::take(&mut sessions.pending_updates),
            )
        };
        let pending_spaces: BTreeSet<_> =
            updates.iter().map(|(_, space, _)| space.clone()).collect();
        let mut blocked = BTreeSet::new();
        let mut failed_vectors = Vec::new();
        let mut failed_updates = Vec::new();
        let mut first_error = None;
        for (peer, space, bytes) in vectors {
            if blocked.contains(&space) {
                failed_vectors.push((peer, space, bytes));
                continue;
            }
            let result =
                self.compare_peer_vector(&peer, &space, &bytes, !pending_spaces.contains(&space));
            if let Err(error) = result {
                first_error.get_or_insert(error);
                blocked.insert(space.clone());
                failed_vectors.push((peer, space, bytes));
            }
        }
        for (peer, space, bytes) in updates {
            if blocked.contains(&space) {
                failed_updates.push((peer, space, bytes));
                continue;
            }
            let (mut before, mut published) = pending_updates
                .remove(&space)
                .map(|(before, published)| (Some(before), published))
                .unwrap_or((None, false));
            if let Err(error) =
                self.import_peer_updates(&peer, &space, &bytes, &mut before, &mut published)
            {
                first_error.get_or_insert(error);
                blocked.insert(space.clone());
                if let Some(before) = before {
                    pending_updates.insert(space.clone(), (before, published));
                }
                failed_updates.push((peer, space, bytes));
            }
        }
        if !failed_vectors.is_empty() || !failed_updates.is_empty() {
            let mut sessions = self
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            failed_vectors.append(&mut sessions.incoming_vectors);
            failed_updates.append(&mut sessions.incoming_updates);
            sessions.incoming_vectors = failed_vectors;
            sessions.incoming_updates = failed_updates;
            sessions.pending_updates = pending_updates;
            drop(sessions);
            self.wake_after(COMPARE_INTERVAL);
        }
        let mut comparisons = Vec::new();
        let settled = self
            .edited_at
            .lock()
            .map_err(|error| first_error.clone().unwrap_or_else(|| error.to_string()))?
            .is_none_or(|at| at.elapsed() >= EDIT_SETTLE);
        if !settled {
            let remaining = self
                .edited_at
                .lock()
                .map_err(|e| e.to_string())?
                .map(|at| EDIT_SETTLE.saturating_sub(at.elapsed()))
                .unwrap_or_default();
            self.wake_after(remaining);
        }
        let requested = settled
            && self
                .comparison_requested
                .swap(false, std::sync::atomic::Ordering::AcqRel);
        for peer in peers {
            if !requested || !self.has_any_session(&peer) {
                continue;
            }
            let spaces = match self.mappings.active(&peer) {
                Ok(spaces) => spaces,
                Err(error) => {
                    first_error.get_or_insert(error);
                    continue;
                }
            };
            let mut sent_vectors = 0;
            for space in spaces {
                if blocked.contains(&space) {
                    continue;
                }
                match self.send_vector(&peer, &space) {
                    Ok(()) => sent_vectors += 1,
                    Err(error) => {
                        first_error.get_or_insert(error);
                    }
                }
            }
            comparisons.push(SpaceSyncPeerComparison {
                peer_device_id: peer,
                sent_vectors,
            });
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(SpaceSyncComparison {
            peers: comparisons,
            compared_at: utc_now(),
        })
    }

    fn compare_peer_vector(
        &self,
        peer: &str,
        space: &str,
        bytes: &[u8],
        record_synced: bool,
    ) -> Result<(), String> {
        let _admission = self.write_lock.read().map_err(|error| error.to_string())?;
        let owners = self.local_write_owners(&[space.to_string()])?;
        let _write = owners[0].lock().map_err(|error| error.to_string())?;
        self.check_running()?;
        if !self.mappings.is_active(peer, space)? {
            return Ok(());
        }
        let equal = self.docs.compare_version_vector(space, bytes)?;
        if equal {
            if record_synced {
                self.mappings.record_synced(peer, space, &utc_now())?;
            }
        } else {
            let vector = self.docs.version_vector(space)?;
            let updates = self.docs.export_updates(space, bytes)?;
            if !updates.is_empty() {
                if self.docs.version_vector(space)? != vector {
                    self.start_comparison();
                    return Ok(());
                }
                let vector: Arc<[u8]> = vector.into();
                let update_id = uuid::Uuid::new_v4().to_string();
                let chunk_len = crate::services::channel_service::iroh_link::MAX_FRAME_LEN / 2;
                for (index, chunk) in updates.chunks(chunk_len).enumerate() {
                    self.send_command(
                        peer,
                        SessionCommand::SendUpdates(
                            PeerFrame::SpaceUpdates {
                                space_id: space.to_string(),
                                updates: STANDARD.encode(chunk),
                                update_id: update_id.clone(),
                                offset: index * chunk_len,
                                total_len: updates.len(),
                            },
                            Arc::clone(&vector),
                        ),
                    );
                }
            }
            self.send_vector(peer, space)?;
        }
        self.sessions
            .lock()
            .map_err(|error| error.to_string())?
            .peer_version_vectors
            .insert((peer.to_string(), space.to_string()), bytes.to_vec());
        self.bus.publish(Event::SyncQueueChanged);
        Ok(())
    }

    fn import_peer_updates(
        &self,
        peer: &str,
        space: &str,
        bytes: &[u8],
        pending: &mut Option<state::SpaceState>,
        published: &mut bool,
    ) -> Result<(), String> {
        let _admission = self.write_lock.read().map_err(|error| error.to_string())?;
        let ids = [space.to_string()];
        let owners = self.local_write_owners(&ids)?;
        let _write = owners[0].lock().map_err(|error| error.to_string())?;
        self.check_running()?;
        if !self.mappings.is_active(peer, space)? {
            return Ok(());
        }
        if pending.is_none() {
            *pending = Some(state::SpaceState::get_selected(
                self.docs.as_ref(),
                &self.reminders,
                &ids,
            )?);
        }
        let before = pending.as_ref().ok_or("peer comparison state is missing")?;
        if !*published {
            let first = self
                .mappings
                .rows(peer)?
                .iter()
                .any(|(id, synced, _, _)| id == space && synced.is_none());
            self.docs.import_updates(space, bytes)?;
            let references_moved = self.quests.scoped(&ids)?.move_stored_quest_references()?;
            let after = state::SpaceState::get_selected(self.docs.as_ref(), &self.reminders, &ids)?;
            before.publish_selected(&after, &self.bus, &ids);
            if first || references_moved {
                self.bus.publish(Event::SpaceDataChanged);
            } else if before.spaces.get(space).map(|s| (&s.name, &s.created_at))
                != after.spaces.get(space).map(|s| (&s.name, &s.created_at))
            {
                self.bus.publish(Event::SpaceUpdated {
                    space_id: space.to_string(),
                });
            }
            *published = true;
            if before.vectors != after.vectors {
                self.wake();
            }
        }
        self.mappings.record_synced(peer, space, &utc_now())?;
        self.bus.publish(Event::SyncQueueChanged);
        self.send_vector(peer, space)?;
        Ok(())
    }

    fn send_vector(&self, peer: &str, space: &str) -> Result<(), String> {
        self.queue_for_peer(
            peer,
            PeerFrame::SpaceVersionVector {
                space_id: space.to_string(),
                version_vector: STANDARD.encode(self.docs.version_vector(space)?),
            },
        );
        Ok(())
    }

    /// One desktop CLI-import pass. The caller schedules the returned reminder
    /// quest ids through ReminderService::schedule_reminders after this call.
    /// A failed pass retains its previous values for the next call.
    pub fn compare_cli_updates(&self) -> Result<Vec<String>, String> {
        let _comparison = self.comparison_lock.lock().map_err(|e| e.to_string())?;
        let _write = self.write_lock.write().map_err(|error| error.to_string())?;
        self.check_running()?;
        let mut previous_rows = self.cli_rows.lock().map_err(|e| e.to_string())?;
        let mut pending = self.cli_before.lock().map_err(|e| e.to_string())?;
        let next_rows = Self::local_rows(&self.spaces)?;
        if let Some((rows, _)) = previous_rows.as_ref() {
            for (id, _) in rows {
                if !next_rows.0.iter().any(|(next, _)| next == id) {
                    self.docs.release_space(id);
                }
            }
        }
        for (id, _) in &next_rows.0 {
            self.docs.space_status(id)?;
        }
        if pending.is_none() {
            let mut before = state::SpaceState::get(self.docs.as_ref(), &self.reminders)?;
            if let Some((_, reminders)) = previous_rows.as_ref() {
                for (id, rows) in reminders {
                    before.reminders.insert(id.clone(), rows.clone());
                }
            }
            *pending = Some(before);
        }
        let before = pending.as_ref().ok_or("CLI comparison state is missing")?;
        let changed_spaces = self.docs.compare_update_files()?;
        let next_rows = Self::local_rows(&self.spaces)?;
        if changed_spaces.is_empty() && previous_rows.as_ref() == Some(&next_rows) {
            let spaces = self.docs.list_spaces()?;
            let mut same_vectors = before.vectors.len() == spaces.len();
            for space in spaces {
                if before.vectors.get(&space.id) != Some(&self.docs.version_vector(&space.id)?) {
                    same_vectors = false;
                    break;
                }
            }
            if same_vectors {
                return Ok(Vec::new());
            }
        }
        let references_moved = self.quests.move_stored_quest_references()?;
        let next_rows = Self::local_rows(&self.spaces)?;
        let after = state::SpaceState::get(self.docs.as_ref(), &self.reminders)?;
        let local_spaces_changed = previous_rows
            .as_ref()
            .is_some_and(|(spaces, _)| spaces != &next_rows.0);
        let space_removed = previous_rows.as_ref().is_some_and(|(spaces, _)| {
            spaces
                .iter()
                .any(|(id, _)| !next_rows.0.iter().any(|(next, _)| next == id))
        });
        let changed_quests = before.publish(&after, &self.bus, space_removed);
        if local_spaces_changed || references_moved {
            self.bus.publish(Event::SpaceDataChanged);
        }
        for (id, space) in &after.spaces {
            if before
                .spaces
                .get(id)
                .is_some_and(|old| old.name != space.name || old.created_at != space.created_at)
            {
                self.bus.publish(Event::SpaceUpdated {
                    space_id: id.clone(),
                });
            }
        }
        let mut reminders_changed = BTreeSet::new();
        if let Some((_, old_reminders)) = previous_rows.as_ref() {
            for id in old_reminders.keys().chain(next_rows.1.keys()) {
                let rules = |rows: Option<&Vec<crate::models::Reminder>>| {
                    let mut values = rows
                        .into_iter()
                        .flatten()
                        .map(|row| {
                            (
                                row.id.clone(),
                                row.quest_id.clone(),
                                row.kind.clone(),
                                row.mm_offset,
                                (row.kind == crate::models::reminder::REMINDER_ABSOLUTE)
                                    .then(|| row.due_at_utc.clone())
                                    .flatten(),
                            )
                        })
                        .collect::<Vec<_>>();
                    values.sort();
                    values
                };
                if !changed_quests.contains(id)
                    && rules(old_reminders.get(id)) != rules(next_rows.1.get(id))
                {
                    reminders_changed.insert(id.clone());
                }
            }
        }
        if before.vectors != after.vectors || !changed_spaces.is_empty() {
            self.bus.publish(Event::SyncQueueChanged);
            self.wake();
        }
        *previous_rows = Some(next_rows);
        *pending = Some(after);
        Ok(reminders_changed.into_iter().collect())
    }

    /// Publish an app write or peer import and retain already published identities
    /// in the CLI comparison. Unrelated imported identities remain to be compared.
    pub fn publish_changes(
        &self,
        before: &state::SpaceState,
        after: &state::SpaceState,
        space_deleted: bool,
    ) -> BTreeSet<String> {
        self.publish_notification_changes(before, after, space_deleted, false)
    }

    fn publish_notification_changes(
        &self,
        before: &state::SpaceState,
        after: &state::SpaceState,
        space_deleted: bool,
        imported: bool,
    ) -> BTreeSet<String> {
        let changed = if imported {
            before.publish_import(after, &self.bus, space_deleted)
        } else {
            before.publish(after, &self.bus, space_deleted)
        };
        if let Ok(mut baseline) = self.cli_before.lock() {
            if let Some(baseline) = baseline.as_mut() {
                for id in &changed {
                    if let Some(value) = after.quests.get(id) {
                        baseline.quests.insert(id.clone(), value.clone());
                    } else {
                        baseline.quests.remove(id);
                    }
                    if let Some(rows) = after.reminders.get(id) {
                        baseline.reminders.insert(id.clone(), rows.clone());
                    } else {
                        baseline.reminders.remove(id);
                    }
                }
                for (id, value) in &after.spaces {
                    if before.spaces.get(id) != Some(value) {
                        baseline.spaces.insert(id.clone(), value.clone());
                    }
                }
                for id in before.spaces.keys() {
                    if !after.spaces.contains_key(id) {
                        baseline.spaces.remove(id);
                    }
                }
            }
        }
        if let Ok(mut rows) = self.cli_rows.lock() {
            if let Some((_, reminders)) = rows.as_mut() {
                for id in &changed {
                    if let Some(value) = after.reminders.get(id) {
                        reminders.insert(id.clone(), value.clone());
                    } else {
                        reminders.remove(id);
                    }
                }
            }
        }
        changed
    }

    /// Serialize a local write with peer and CLI imports, then publish selected facts.
    pub fn update_local<T>(
        &self,
        space_deleted: bool,
        write: impl FnOnce() -> Result<T, String>,
    ) -> Result<T, String> {
        self.update_local_notifications(space_deleted, false, write)
    }

    /// Keep backup events separate from normal notification cancellation.
    #[cfg(any(feature = "ui-plane", test))]
    pub(crate) fn import_local<T>(
        &self,
        write: impl FnOnce() -> Result<T, String>,
    ) -> Result<T, String> {
        self.update_local_notifications(false, true, write)
    }

    #[cfg(any(feature = "ui-plane", test))]
    pub(crate) fn with_source_write<T>(
        &self,
        write: impl FnOnce() -> Result<T, String>,
    ) -> Result<T, String> {
        let _comparison = self
            .comparison_lock
            .lock()
            .map_err(|error| error.to_string())?;
        let _write = self.write_lock.write().map_err(|error| error.to_string())?;
        self.check_running()?;
        write()
    }

    fn update_local_notifications<T>(
        &self,
        space_deleted: bool,
        imported: bool,
        write: impl FnOnce() -> Result<T, String>,
    ) -> Result<T, String> {
        let _comparison = self
            .comparison_lock
            .lock()
            .map_err(|error| error.to_string())?;
        let _write = self.write_lock.write().map_err(|error| error.to_string())?;
        self.check_running()?;
        let order_before: BTreeMap<_, _> = Self::local_rows(&self.spaces)?.0.into_iter().collect();
        let before = state::SpaceState::get(self.docs.as_ref(), &self.reminders)?;
        let mut pending = self
            .pending_local
            .lock()
            .map_err(|error| error.to_string())?;
        if let Some(previous) = pending.as_ref() {
            previous.publish_reminder_moves(&before, &self.bus, &BTreeSet::new());
            *pending = None;
        }
        *pending = Some(before.clone());
        let result = write();
        if imported && result.is_ok() {
            *pending = None;
        }
        let references_moved = self.quests.move_stored_quest_references()?;
        let after = state::SpaceState::get(self.docs.as_ref(), &self.reminders)?;
        let changed = self.publish_notification_changes(
            &before,
            &after,
            space_deleted,
            imported && result.is_ok(),
        );
        if let Some(previous) = pending.as_ref() {
            previous.publish_reminder_moves(&after, &self.bus, &changed);
            *pending = None;
        }
        drop(pending);
        for (id, value) in &after.spaces {
            if before
                .spaces
                .get(id)
                .is_some_and(|old| old.name != value.name || old.created_at != value.created_at)
            {
                self.bus.publish(Event::SpaceUpdated {
                    space_id: id.clone(),
                });
            }
        }
        let order_after: BTreeMap<_, _> = Self::local_rows(&self.spaces)?.0.into_iter().collect();
        self.record_local_spaces(&order_before, &order_after);
        if references_moved
            || order_before != order_after
            || before.spaces.keys().ne(after.spaces.keys())
        {
            self.bus.publish(Event::SpaceDataChanged);
        }
        if before.vectors != after.vectors {
            self.bus.publish(Event::SyncQueueChanged);
            self.wake();
        }
        result
    }

    pub fn record_local_spaces(
        &self,
        before: &BTreeMap<String, i64>,
        after: &BTreeMap<String, i64>,
    ) {
        if let Ok(mut rows) = self.cli_rows.lock() {
            if let Some((spaces, _)) = rows.as_mut() {
                for id in before.keys().chain(after.keys()) {
                    if before.get(id) == after.get(id) {
                        continue;
                    }
                    spaces.retain(|(existing, _)| existing != id);
                    if let Some(order) = after.get(id) {
                        spaces.push((id.clone(), *order));
                    }
                }
                spaces.sort();
            }
        }
    }

    fn local_rows(spaces: &SpaceRepository) -> Result<LocalRows, String> {
        spaces.local_data().read(|db| {
            let mut local_spaces = db
                .list_spaces()?
                .into_iter()
                .map(|row| (row.id, row.item_order))
                .collect::<Vec<_>>();
            local_spaces.sort();
            let mut reminders: BTreeMap<String, Vec<crate::models::Reminder>> = BTreeMap::new();
            for row in db.list_reminders()? {
                reminders.entry(row.quest_id.clone()).or_default().push(row);
            }
            for rows in reminders.values_mut() {
                rows.sort_by(|a, b| a.id.cmp(&b.id));
            }
            Ok((local_spaces, reminders))
        })
    }

    // ---- Space mappings ----

    pub fn list_mappings(&self, peer: &str) -> Result<Vec<String>, String> {
        self.mappings.active(peer)
    }

    pub fn update_mappings(&self, peer: &str, ids: Vec<String>) -> Result<Vec<String>, String> {
        let _comparison = self
            .comparison_lock
            .lock()
            .map_err(|error| error.to_string())?;
        let _write = self.write_lock.write().map_err(|error| error.to_string())?;
        self.check_running()?;
        let before: BTreeSet<_> = self.mappings.active(peer)?.into_iter().collect();
        let desired = mapping::normalized_space_ids(ids);
        let requested: Vec<_> = desired
            .iter()
            .filter(|id| !before.contains(*id))
            .cloned()
            .collect();
        if !requested.is_empty() && !self.is_peer_reachable(peer) {
            return Err(PEER_NOT_REACHABLE.to_string());
        }
        let mapped =
            mapping::set_mappings(&self.devices, &self.spaces, &self.mappings, peer, desired)?;
        if let Ok(mut sessions) = self.sessions.lock() {
            if let Some(frames) = sessions.pending_frames.get_mut(peer) {
                frames.retain(|command| match command.frame() {
                    PeerFrame::SpaceVersionVector { space_id, .. }
                    | PeerFrame::SpaceUpdates { space_id, .. } => mapped.contains(space_id),
                    _ => true,
                });
            }
        }
        let custom = mapping::custom_space_descriptors(&self.spaces, &requested)?;
        for id in requested {
            let descriptors = custom
                .iter()
                .filter(|space| space.space_id == id)
                .cloned()
                .collect::<Vec<_>>();
            self.send_mapping_update(peer, &[id], &descriptors)?;
        }
        self.wake();
        self.bus.publish(Event::SyncQueueChanged);
        Ok(mapped)
    }

    pub fn accept_remote_mappings(
        &self,
        peer: &str,
        ids: Vec<String>,
        custom: Vec<CustomSpaceDescriptor>,
    ) -> Result<SpaceMappingApplyResult, String> {
        let _comparison = self
            .comparison_lock
            .lock()
            .map_err(|error| error.to_string())?;
        let _write = self.write_lock.write().map_err(|error| error.to_string())?;
        self.check_running()?;
        let (resolved, unresolved_custom_spaces) =
            mapping::partition_remote_mapped_spaces(&self.spaces, ids, custom)?;
        let mut desired = self.mappings.active(peer)?;
        desired.extend(resolved.iter().cloned());
        let mapped_space_ids =
            mapping::set_mappings(&self.devices, &self.spaces, &self.mappings, peer, desired)?;
        self.mappings.record_space_approvals(peer, &resolved)?;
        self.bus.publish(Event::SpaceDataChanged);
        self.bus.publish(Event::SyncQueueChanged);
        self.wake();
        Ok(SpaceMappingApplyResult {
            mapped_space_ids,
            unresolved_custom_spaces,
        })
    }

    pub fn set_custom_space_mapping(
        &self,
        peer: &str,
        remote_space_id: String,
        remote_space_name: Option<String>,
        resolution_mode: SpaceResolutionMode,
        existing_space_id: Option<String>,
    ) -> Result<SpaceMappingApplyResult, String> {
        let _comparison = self
            .comparison_lock
            .lock()
            .map_err(|error| error.to_string())?;
        let _write = self.write_lock.write().map_err(|error| error.to_string())?;
        self.check_running()?;
        let order_before: BTreeMap<_, _> = Self::local_rows(&self.spaces)?.0.into_iter().collect();
        if mapping::is_builtin_space_id(&remote_space_id) {
            return Err("expected a custom space id".to_string());
        }
        let before = state::SpaceState::get(self.docs.as_ref(), &self.reminders)?;
        match resolution_mode {
            SpaceResolutionMode::CreateNew => {
                let name = remote_space_name
                    .filter(|name| !name.trim().is_empty())
                    .unwrap_or_else(|| mapping::placeholder_space_name(&remote_space_id));
                mapping::create_space(self.docs.as_ref(), &self.spaces, &remote_space_id, &name)?;
            }
            SpaceResolutionMode::UseExisting => {
                if existing_space_id.as_deref() != Some(remote_space_id.as_str()) {
                    return Err("Fini cannot use a space with a different ID.".into());
                }
            }
        }
        let mut desired = self.mappings.active(peer)?;
        desired.push(remote_space_id.clone());
        let mapped_space_ids =
            mapping::set_mappings(&self.devices, &self.spaces, &self.mappings, peer, desired)?;
        self.mappings
            .record_space_approvals(peer, &[remote_space_id])?;
        let after = state::SpaceState::get(self.docs.as_ref(), &self.reminders)?;
        self.publish_changes(&before, &after, true);
        for (id, value) in &after.spaces {
            if before
                .spaces
                .get(id)
                .is_some_and(|old| old.name != value.name || old.created_at != value.created_at)
            {
                self.bus.publish(Event::SpaceUpdated {
                    space_id: id.clone(),
                });
            }
        }
        let order_after: BTreeMap<_, _> = Self::local_rows(&self.spaces)?.0.into_iter().collect();
        self.record_local_spaces(&order_before, &order_after);
        self.bus.publish(Event::SpaceDataChanged);
        self.bus.publish(Event::SyncQueueChanged);
        self.wake();
        self.send_mapping_update(
            peer,
            &mapped_space_ids,
            &mapping::custom_space_descriptors(&self.spaces, &mapped_space_ids)?,
        )?;
        Ok(SpaceMappingApplyResult {
            mapped_space_ids,
            unresolved_custom_spaces: Vec::new(),
        })
    }

    fn send_mapping_update(
        &self,
        peer: &str,
        ids: &[String],
        custom: &[CustomSpaceDescriptor],
    ) -> Result<(), String> {
        if !self.is_peer_reachable(peer) {
            return Err(PEER_NOT_REACHABLE.to_string());
        }
        self.queue_for_peer(
            peer,
            PeerFrame::SpaceMappingUpdate {
                mapped_space_ids: ids.to_vec(),
                custom_spaces: custom.to_vec(),
                sent_at: utc_now(),
            },
        );
        Ok(())
    }

    fn is_peer_reachable(&self, peer: &str) -> bool {
        [ChannelKind::Network, ChannelKind::Bluetooth]
            .into_iter()
            .any(|kind| self.channels.is_enabled(peer, kind) && self.has_session_on(peer, kind))
    }

    pub fn status(&self, peer_device_id: Option<String>) -> Result<SpaceSyncStatus, String> {
        let mut status = SpaceSyncStatus {
            peer_device_id: peer_device_id.clone(),
            mapped_space_ids: Vec::new(),
            last_synced_at: None,
            last_synced_at_by_space: BTreeMap::new(),
            end_of_sync_at_by_space: BTreeMap::new(),
        };
        if let Some(peer) = peer_device_id {
            for (space, synced, ended, _) in self.mappings.rows(&peer)? {
                if ended.is_none() {
                    status.mapped_space_ids.push(space.clone());
                    status.last_synced_at_by_space.insert(space, synced);
                } else {
                    status.end_of_sync_at_by_space.insert(space, ended);
                }
            }
            status.last_synced_at = status
                .last_synced_at_by_space
                .values()
                .flatten()
                .max()
                .cloned();
        }
        Ok(status)
    }

    pub fn queue_summary(&self, peer_device_id: String) -> Result<SyncQueueSummary, String> {
        let mapped = self.mappings.active(&peer_device_id)?;
        let mut synced;
        let vectors = self
            .sessions
            .lock()
            .map_err(|e| e.to_string())?
            .peer_version_vectors
            .clone();
        synced = vectors.keys().any(|(peer, _)| peer == &peer_device_id);
        for space in &mapped {
            let equal = match vectors.get(&(peer_device_id.clone(), space.clone())) {
                Some(vector) => self.docs.compare_version_vector(space, vector)?,
                None => false,
            };
            synced &= equal;
        }
        let last_synced_at = self
            .mappings
            .rows(&peer_device_id)?
            .into_iter()
            .filter(|(_, _, ended, _)| ended.is_none())
            .filter_map(|(_, at, _, _)| at)
            .max();
        let other_version = (self.channel(ChannelKind::Network).has_other_version(&peer_device_id) || self.channel(ChannelKind::Bluetooth).has_other_version(&peer_device_id)).then(|| {
            use crate::services::update_recovery::{detect_install_channel, InstallChannel};
            match detect_install_channel() {
                InstallChannel::AppImage => "Update Fini on both devices. Download and replace the AppImage, then open Fini again.",
                InstallChannel::Flatpak => "Update Fini on both devices. Run `flatpak update`, then open Fini again.",
                InstallChannel::LinuxPackage => "Update Fini on both devices through the system package manager, then open Fini again.",
                InstallChannel::DevBuild => "Rebuild both devices with the same version of Fini, then open Fini again.",
                _ => "Install the same current Fini release on both devices, then open Fini again.",
            }.to_string()
        });
        Ok(SyncQueueSummary {
            peer_device_id,
            synced,
            last_synced_at,
            other_version,
        })
    }
}

#[async_trait]
impl SessionHandler for SpaceSyncService {
    fn has_session(&self, peer_device_id: &str, kind: ChannelKind) -> bool {
        self.has_session_on(peer_device_id, kind)
    }

    async fn hold<'a>(
        &'a self,
        link: Box<dyn DataLink>,
        peer_device_id: &'a str,
        kind: ChannelKind,
        on_held: Box<dyn FnOnce() + Send + 'a>,
    ) -> Result<Option<u32>, Box<dyn DataLink>> {
        self.hold_session(link, peer_device_id, kind, on_held).await
    }

    async fn accept(&self, link: Box<dyn DataLink>) {
        self.accept_session(link).await;
    }
}

/// Starts the Android foreground service that keeps this process alive in
/// the background, once. Only with the Nearby Devices permission: Android
/// 14 and later need it for a `connectedDevice` service, and the start
/// would end the process without it. Without the permission, or when the
/// call does not get to Kotlin, the next tick tries again. When Android
/// refuses the start, Kotlin tries again (`SyncForegroundService.startIfRefused`).
#[cfg(target_os = "android")]
fn start_sync_service_once() {
    if !crate::services::ble_plugin::permission_granted() {
        return;
    }
    static STARTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    start_until_success(&STARTED, || {
        crate::utils::android_context::call_static_context_void(
            "com.fini.app.SyncForegroundService",
            "start",
        )
    });
}

/// Runs `start` while `done` is false, and sets `done` only when `start`
/// succeeds, so that a failed start runs again on the next call. Two calls
/// at the same time do not both run `start`.
#[cfg(any(target_os = "android", test))]
fn start_until_success(
    done: &std::sync::atomic::AtomicBool,
    start: impl FnOnce() -> Result<(), String>,
) -> bool {
    use std::sync::atomic::Ordering;
    if done
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return false;
    }
    match start() {
        Ok(()) => true,
        Err(err) => {
            log::warn!("[space-sync] foreground service start failed; trying again on the next tick: {err}");
            done.store(false, Ordering::Release);
            false
        }
    }
}

#[path = "space-sync/mapping.rs"]
mod mapping;
#[path = "space-sync/state.rs"]
pub mod state;

// ---- What the sessions receive, waiting for a tick ----

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IncomingSpaceMappingUpdate {
    pub from_device_id: String,
    pub mapped_space_ids: Vec<String>,
    pub custom_spaces: Vec<CustomSpaceDescriptor>,
    pub sent_at: String,
}

/// A session owns its partial transfers. Disconnecting discards them; the
/// next version-vector comparison resends the still-missing durable updates.
struct IncomingSpaceUpdates {
    update_id: String,
    total_len: usize,
    bytes: Vec<u8>,
}

#[cfg(test)]
#[path = "space-sync/tests.rs"]
mod tests;
