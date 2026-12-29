use std::collections::{BTreeMap, BTreeSet};
use std::fs;
#[cfg(unix)]
use std::fs::File;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use loro::{
    Container, ContainerType, ExportMode, LoroDoc, LoroMap, LoroText, LoroValue, ValueOrContainer,
};

use super::db_data_source::QUEST_DEVICE_NUMBER;
use super::quest_doc_data_source::QuestEdit;
use super::space_doc_data_source::{QuestDevice, SpacePeer};
use super::{DbDataSource, DbSession, LocalWrite, SpaceDocDataSource, SpaceLoadState, SpaceStatus};
use crate::models::quest::{energy_name, parse_energy_name, parse_priority_name, priority_name};
use crate::models::{ChannelKind, Quest, QuestOccurrence, Space};

type VersionVectors = BTreeMap<String, BTreeMap<u64, i32>>;
type QuestVector = (String, String, BTreeMap<u64, i32>);
type QuestSnapshot = (String, String, Vec<u8>);
type QuestRemovals = Vec<(String, String)>;

#[derive(serde::Serialize, serde::Deserialize)]
struct PeerData<T>(u32, String, SpaceData, Vec<T>, QuestRemovals);

#[derive(serde::Deserialize, serde::Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
struct SpaceData {
    number: u64,
    name: String,
    created_at: String,
}

#[derive(Clone)]
enum SpaceRead {
    Unloaded,
    Loading,
    Ready(String),
    Failed(String),
}

/// The lock covers doc edits, imports, file publication, and cache publication.
/// Each tuple holds the space doc, metadata, update names, and last snapshot bytes.
#[allow(
    clippy::type_complexity,
    reason = "Keep the approved per-space cache private to the adapter"
)]
pub struct LoroSpaceDocDataSource {
    root: PathBuf,
    quests: Arc<dyn super::QuestDocDataSource>,
    vectors: Mutex<BTreeMap<String, Vec<u8>>>,
    selected: Option<String>,
    sources: Mutex<BTreeMap<String, Arc<Self>>>,
    released_sources: Mutex<Vec<std::sync::Weak<Self>>>,
    local_data: Mutex<Option<Arc<dyn super::DbDataSource>>>,
    status: Mutex<(SpaceRead, u64)>,
    snapshot_status: Mutex<(SpaceRead, u64)>,
    snapshot_read: Mutex<()>,
    closed: Arc<AtomicBool>,
    docs: Mutex<BTreeMap<String, (LoroDoc, Space, BTreeSet<PathBuf>, Option<Vec<u8>>)>>,
}

impl LoroSpaceDocDataSource {
    const FORMAT: &'static str = "space-quest-2";
    const SNAPSHOT_VERSION: u32 = 1;
    const PEER_VERSION: u32 = 4;
    pub fn new(data_dir: &Path) -> Result<Self, String> {
        Ok(Self {
            root: data_dir.join("spaces"),
            quests: Arc::new(super::LoroQuestDocDataSource::new(data_dir)),
            vectors: Mutex::new(BTreeMap::new()),
            selected: None,
            sources: Mutex::new(BTreeMap::new()),
            released_sources: Mutex::new(Vec::new()),
            local_data: Mutex::new(None),
            status: Mutex::new((SpaceRead::Unloaded, 0)),
            snapshot_status: Mutex::new((SpaceRead::Unloaded, 0)),
            snapshot_read: Mutex::new(()),
            closed: Arc::new(AtomicBool::new(false)),
            docs: Mutex::new(BTreeMap::new()),
        })
    }

    fn source(&self, id: &str) -> Result<Arc<Self>, String> {
        let source = self.source_entry(id)?;
        self.space_path(id)?;
        Ok(source)
    }

    fn source_entry(&self, id: &str) -> Result<Arc<Self>, String> {
        if self.closed.load(Ordering::Acquire) {
            return Err("space source is closed".into());
        }
        if !Self::is_id(id) {
            return Err(format!("invalid space id: {id:?}"));
        }
        let mut sources = self.sources.lock().map_err(|e| e.to_string())?;
        if self.closed.load(Ordering::Acquire) {
            return Err("space source is closed".into());
        }
        Ok(sources
            .entry(id.into())
            .or_insert_with(|| {
                Arc::new(Self {
                    root: self.root.clone(),
                    quests: self.quests.clone(),
                    vectors: Mutex::new(BTreeMap::new()),
                    selected: Some(id.into()),
                    sources: Mutex::new(BTreeMap::new()),
                    released_sources: Mutex::new(Vec::new()),
                    local_data: Mutex::new(None),
                    status: Mutex::new((SpaceRead::Unloaded, 0)),
                    snapshot_status: Mutex::new((SpaceRead::Unloaded, 0)),
                    snapshot_read: Mutex::new(()),
                    closed: self.closed.clone(),
                    docs: Mutex::new(BTreeMap::new()),
                })
            })
            .clone())
    }

    #[allow(
        clippy::type_complexity,
        reason = "The lock owns the private per-space cache"
    )]
    fn docs(
        &self,
        read_files: bool,
    ) -> Result<
        MutexGuard<'_, BTreeMap<String, (LoroDoc, Space, BTreeSet<PathBuf>, Option<Vec<u8>>)>>,
        String,
    > {
        if self.closed.load(Ordering::Acquire) {
            return Err("space source is closed".into());
        }
        let mut docs = self.docs.lock().map_err(|e| e.to_string())?;
        if self.closed.load(Ordering::Acquire) {
            return Err("space source is closed".into());
        }
        if self.selected.is_none() {
            self.read_docs(&mut docs)?;
            return Ok(docs);
        }
        let ready = match &self.status.lock().map_err(|e| e.to_string())?.0 {
            SpaceRead::Failed(error) => return Err(error.clone()),
            state => matches!(state, SpaceRead::Ready(_)),
        };
        if read_files || !ready {
            docs.clear();
            self.read_docs(&mut docs)?;
        }
        Ok(docs)
    }

    fn set_status(&self, status: SpaceRead) -> Result<(), String> {
        self.status.lock().map_err(|e| e.to_string())?.0 = status;
        Ok(())
    }

    pub(super) fn is_id(id: &str) -> bool {
        let mut parts = Path::new(id).components();
        !id.contains(['/', '\\', ':', '\0'])
            && matches!(parts.next(), Some(Component::Normal(_)))
            && parts.next().is_none()
    }

    fn space_path(&self, id: &str) -> Result<PathBuf, String> {
        if !Self::is_id(id) {
            return Err(format!("invalid space id: {id:?}"));
        }
        let path = self.root.join(id);
        if path
            .symlink_metadata()
            .is_ok_and(|m| m.file_type().is_symlink())
        {
            return Err(format!("space folder is a symbolic link: {id}"));
        }
        Ok(path)
    }

    fn local_data(&self) -> Result<Option<Arc<dyn DbDataSource>>, String> {
        Ok(self
            .local_data
            .lock()
            .map_err(|error| error.to_string())?
            .clone())
    }

    // Keep the SQLite write lock until the file operation ends.
    fn write_space_data<T>(
        &self,
        work: impl FnOnce(Option<&mut dyn DbSession>) -> Result<T, String>,
    ) -> Result<T, String> {
        let Some(db) = self.local_data()? else {
            return work(None);
        };
        db.write_transaction(|db| work(Some(db)))
    }

    fn check_quest_space(
        &self,
        db: Option<&mut dyn DbSession>,
        space: &str,
        id: &str,
    ) -> Result<(), String> {
        let agrees = if let Some(db) = db {
            db.quest_spaces(Some(space))?.iter().any(|row| row.0 == id)
        } else {
            self.quest_numbers(space)?.contains_key(id)
        };
        if !agrees {
            return Err("The quest space changed. Read the quest and try again.".into());
        }
        Ok(())
    }

    fn read_space_doc(&self, space: &str) -> Result<LoroDoc, String> {
        let doc = self.read_space(space)?.0;
        if doc
            .export_pending_updates()
            .map_err(|error| error.to_string())?
            .is_some()
        {
            return Err("The space document is incomplete.".into());
        }
        Self::read_quest_numbers(&doc)?;
        Ok(doc)
    }

    fn read_space_snapshot(&self, id: &str, db: &mut dyn DbSession) -> Result<LoroDoc, String> {
        if self.local_data()?.is_some() {
            let source = self.source_entry(id)?;
            let space_id = id.to_owned();
            db.read_space_status_after_session(
                id,
                Box::new(move |db| {
                    let _ = source.read_snapshot_status(&space_id, db, None);
                }),
            );
        }
        self.read_snapshot_doc(id, db).map(|(doc, _)| doc)
    }

    fn read_snapshot_doc(
        &self,
        id: &str,
        db: &mut dyn DbSession,
    ) -> Result<(LoroDoc, Space), String> {
        if self.closed.load(Ordering::Acquire) {
            return Err("space source is closed".into());
        }
        let doc = match db.space_snapshot(id)? {
            Some(bytes) => Self::read_full_doc(&bytes)?,
            None => self.read_space_doc(id)?,
        };
        let space = Self::read_cache(&doc, id)?;
        if self.closed.load(Ordering::Acquire) {
            return Err("space source is closed".into());
        }
        Ok((doc, space))
    }

    fn read_snapshot_status(
        &self,
        id: &str,
        db: &dyn DbDataSource,
        start_revision: Option<u64>,
    ) -> Result<(), String> {
        // Lock before opening a new session. An older SQLite session can
        // request a read, but cannot publish its own snapshot.
        let _read = self.snapshot_read.lock().map_err(|e| e.to_string())?;
        if self.closed.load(Ordering::Acquire) {
            return Err("space source is closed".into());
        }
        {
            let mut status = self.snapshot_status.lock().map_err(|e| e.to_string())?;
            if let Some(revision) = start_revision {
                match &status.0 {
                    SpaceRead::Ready(_) => return Ok(()),
                    SpaceRead::Failed(error) if status.1 != revision => return Err(error.clone()),
                    _ => {}
                }
            }
            if !matches!(status.0, SpaceRead::Ready(_)) {
                status.0 = SpaceRead::Loading;
            }
        }
        let result = db.read(|db| self.read_snapshot_doc(id, db));
        let (state, result) = match result {
            Ok((_, space)) => (SpaceRead::Ready(space.name), Ok(())),
            Err(error) => {
                let error = format!("space {id}: {error}");
                (SpaceRead::Failed(error.clone()), Err(error))
            }
        };
        let mut status = self.snapshot_status.lock().map_err(|e| e.to_string())?;
        if self.closed.load(Ordering::Acquire) {
            return Err("space source is closed".into());
        }
        *status = (state, status.1.wrapping_add(1));
        result
    }

    fn write_space_snapshot(
        id: &str,
        doc: &LoroDoc,
        data: &SpaceData,
        db: &mut dyn DbSession,
    ) -> Result<(), String> {
        Self::write_space_fields(doc, data)?;
        let bytes = doc
            .export(ExportMode::Snapshot)
            .map_err(|e| e.to_string())?;
        db.write(LocalWrite::SpaceSnapshot(Self::read_cache(doc, id)?, bytes))
    }

    fn update_space_snapshot(
        &self,
        id: &str,
        name: &str,
        created_at: Option<&str>,
        db: &mut dyn DbSession,
    ) -> Result<Space, String> {
        let doc = self.read_space_snapshot(id, db)?;
        if let Some(data) = Self::change_space_data(&doc, id, name, created_at)? {
            Self::write_space_snapshot(id, &doc, &data, db)?;
        }
        Self::read_cache(&doc, id)
    }

    // The local value is the quest number before the first share. After the
    // first share the value is the device ID and public key. A snapshot alone does not set it.
    fn quest_device_key(id: &str) -> String {
        format!("quest.device.{id}")
    }

    fn quest_device_number_key(id: &str) -> String {
        format!("{QUEST_DEVICE_NUMBER}{id}")
    }

    fn quest_device_number(space: &str, number: &str) -> Result<String, String> {
        serde_json::to_string(&(space, number)).map_err(|error| error.to_string())
    }

    fn check_quest_device_number(
        db: &mut dyn DbSession,
        id: &str,
        space: &str,
        number: Option<&str>,
    ) -> Result<(), String> {
        let Some(current) = db.find_setting(&Self::quest_device_number_key(id))? else {
            return Ok(());
        };
        if number
            .map(|number| Self::quest_device_number(space, number))
            .transpose()?
            != Some(current)
        {
            return Err("The quest number or space does not agree with the first share.".into());
        }
        Ok(())
    }

    fn quest_device_accepted_key(id: &str, peer: &str) -> Result<String, String> {
        let ids = serde_json::to_string(&(id, peer)).map_err(|error| error.to_string())?;
        Ok(format!("quest.device-accepted.{ids}"))
    }

    fn quest_device_accepted_value(
        device: &QuestDevice,
        peer: &SpacePeer<'_>,
    ) -> Result<String, String> {
        serde_json::to_string(&(&device.space_id, &device.quest_number, peer.key))
            .map_err(|error| error.to_string())
    }

    fn space_peer_is_active(
        db: &mut dyn DbSession,
        space: &str,
        peer: &SpacePeer<'_>,
    ) -> Result<bool, String> {
        if peer.key.is_empty()
            || peer.local_key.is_empty()
            || peer.key == peer.local_key
            || !Self::is_id(peer.device_id)
        {
            return Ok(false);
        }
        let devices = db.list_devices()?;
        let mut devices = devices
            .iter()
            .filter(|row| row.endpoint_id.as_deref() == Some(peer.key));
        let paired = devices
            .next()
            .is_some_and(|row| row.peer_device_id == peer.device_id)
            && devices.next().is_none();
        Ok(paired
            && db.list_channels()?.iter().any(|row| {
                row.device_id == peer.device_id
                    && row.channel_kind == peer.kind.code()
                    && row.enabled
            })
            && db.list_mappings()?.iter().any(|row| {
                row.peer_device_id == peer.device_id
                    && row.space_id == space
                    && row.end_of_sync_at.is_none()
            }))
    }

    fn quest_device_number_agrees(
        &self,
        device: &QuestDevice,
        db: &mut dyn DbSession,
    ) -> Result<bool, String> {
        let space = &device.space_id;
        let id = &device.quest_id;
        if !Self::is_id(id) || !Self::is_quest_number(&device.quest_number) {
            return Ok(false);
        }
        if !db
            .quest_spaces(Some(space))?
            .iter()
            .any(|row| row.0 == *id && row.2 == device.quest_number)
        {
            return Ok(false);
        }
        self.quests.get(id, space, Some(db))?;
        Ok(true)
    }

    fn write_quest_snapshot(
        &self,
        quest: &Quest,
        local: bool,
        db: &mut dyn DbSession,
    ) -> Result<(), String> {
        let space = &quest.space_id;
        self.read_space_snapshot(space, db)?;
        if let Some(row) = db
            .quest_spaces(None)?
            .into_iter()
            .find(|row| row.0 == quest.id)
        {
            if &row.1 != space || local {
                return Err("The quest is in a different space.".into());
            }
            Self::check_quest_device_number(db, &quest.id, space, Some(&row.2))?;
            if quest.moved_to.is_none()
                && self
                    .quests
                    .get(&quest.id, space, Some(db))?
                    .moved_to
                    .is_some()
            {
                return Err("Fini cannot restore a moved quest.".into());
            }
            return self.quests.write(quest, Some(db));
        }
        let key = Self::quest_device_key(&quest.id);
        if db.quest_copy(&quest.id)?.is_some()
            || db.quest_is_removed(&quest.id, space)?
            || db.find_setting(&key)?.is_some()
            || db
                .find_setting(&Self::quest_device_number_key(&quest.id))?
                .is_some()
        {
            return Err("Fini already has this quest.".into());
        }
        let number = uuid::Uuid::new_v4().to_string();
        db.write(LocalWrite::QuestSpace(
            quest.id.clone(),
            space.clone(),
            number.clone(),
            local,
        ))?;
        if local {
            db.write(LocalWrite::Setting(key, number))?;
        }
        self.quests.create(quest, Some(db))
    }

    fn write_quest_data(&self, space: &str, quest: &Quest, local: bool) -> Result<(), String> {
        if quest.space_id != space || !Self::is_id(&quest.id) {
            return Err("The quest ID or space does not match.".into());
        }
        self.write_space_data(|db| {
            let _lock = self.docs.lock().map_err(|e| e.to_string())?;
            if let Some(db) = db {
                return self.write_quest_snapshot(quest, local, db);
            }
            let number = uuid::Uuid::new_v4().to_string();
            self.source(space)?.update_doc(space, |doc| {
                let numbers = Self::read_quest_numbers(doc)?;
                if local {
                    if doc.get_map("quests").get(&quest.id).is_some() {
                        return Err("Fini already has this quest.".into());
                    }
                    self.quests.create(quest, None)?;
                } else {
                    if numbers.contains_key(&quest.id)
                        && quest.moved_to.is_none()
                        && self.quests.get(&quest.id, space, None)?.moved_to.is_some()
                    {
                        return Err("Fini cannot restore a moved quest.".into());
                    }
                    self.quests.write(quest, None)?;
                }
                if !numbers.contains_key(&quest.id) {
                    doc.get_map("quests")
                        .insert(&quest.id, number.as_str())
                        .map_err(|error| error.to_string())?;
                }
                Ok(())
            })
        })
    }

    fn space_ids(&self) -> Result<BTreeSet<String>, String> {
        if let Some(db) = self.local_data.lock().map_err(|e| e.to_string())?.clone() {
            return db
                .read(|db| db.list_spaces())
                .map(|rows| rows.into_iter().map(|row| row.id).collect());
        }
        let entries = match fs::read_dir(&self.root) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(self
                    .sources
                    .lock()
                    .map_err(|e| e.to_string())?
                    .keys()
                    .cloned()
                    .collect())
            }
            Err(e) => return Err(e.to_string()),
        };
        let mut ids = BTreeSet::new();
        for entry in entries {
            let entry = entry.map_err(|e| e.to_string())?;
            let kind = entry.file_type().map_err(|e| e.to_string())?;
            if kind.is_dir() || kind.is_symlink() {
                let id = entry
                    .file_name()
                    .into_string()
                    .map_err(|name| format!("space id is not UTF-8: {name:?}"))?;
                ids.insert(id);
            }
        }
        ids.extend(
            self.sources
                .lock()
                .map_err(|e| e.to_string())?
                .keys()
                .cloned(),
        );
        Ok(ids)
    }

    #[allow(
        clippy::type_complexity,
        reason = "The cache has no public storage type"
    )]
    fn read_docs(
        &self,
        docs: &mut BTreeMap<String, (LoroDoc, Space, BTreeSet<PathBuf>, Option<Vec<u8>>)>,
    ) -> Result<(), String> {
        if let Some(id) = &self.selected {
            {
                // Keep the last name during a read of a ready space.
                let mut status = self.status.lock().map_err(|e| e.to_string())?;
                if !matches!(status.0, SpaceRead::Ready(_)) {
                    status.0 = SpaceRead::Loading;
                }
            }
            let (state, result) = match self.read_space(id) {
                Ok(entry) => {
                    let name = entry.1.name.clone();
                    docs.insert(id.clone(), entry);
                    (SpaceRead::Ready(name), Ok(()))
                }
                Err(error) => {
                    let error = format!("space {id}: {error}");
                    (SpaceRead::Failed(error.clone()), Err(error))
                }
            };
            let mut status = self.status.lock().map_err(|e| e.to_string())?;
            *status = (state, status.1.wrapping_add(1));
            return result;
        }
        let mut next = BTreeMap::new();
        for id in self.space_ids()? {
            let source = self.source(&id)?;
            let loaded = source.docs(false)?;
            next.insert(
                id.clone(),
                loaded.get(&id).ok_or("space cache is absent")?.clone(),
            );
        }
        *docs = next;
        Ok(())
    }

    fn read_snapshot(path: &Path) -> Result<Option<Vec<u8>>, String> {
        match fs::read(path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.to_string()),
        }
    }

    pub(super) fn update_names(path: &Path) -> Result<BTreeSet<PathBuf>, String> {
        let entries = match fs::read_dir(path.join("updates")) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeSet::new()),
            Err(e) => return Err(e.to_string()),
        };
        let mut names = BTreeSet::new();
        for entry in entries {
            let entry = entry.map_err(|e| e.to_string())?;
            if entry.file_type().map_err(|e| e.to_string())?.is_file()
                && entry.path().extension().is_some_and(|s| s == "bin")
            {
                names.insert(entry.path());
            }
        }
        Ok(names)
    }

    #[allow(
        clippy::type_complexity,
        reason = "One complete read publishes the doc and both caches together"
    )]
    fn read_space(
        &self,
        id: &str,
    ) -> Result<(LoroDoc, Space, BTreeSet<PathBuf>, Option<Vec<u8>>), String> {
        let path = self.space_path(id)?;
        loop {
            if self.closed.load(Ordering::Acquire) {
                return Err("space source is closed".into());
            }
            let snapshot = Self::read_snapshot(&path.join("snapshot.bin"))?;
            let names = Self::update_names(&path)?;
            let mut updates = Vec::new();
            let mut retry = false;
            for name in &names {
                match fs::read(name) {
                    Ok(bytes) => updates.push(bytes),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        retry = true;
                        break;
                    }
                    Err(e) => return Err(e.to_string()),
                }
            }
            let after = Self::read_snapshot(&path.join("snapshot.bin"))?;
            if retry || snapshot != after {
                continue;
            }
            if !path.is_dir() {
                return Err(format!("space folder is absent: {id}"));
            }
            let doc = LoroDoc::new();
            if let Some(bytes) = &snapshot {
                doc.import(bytes).map_err(|e| e.to_string())?;
            }
            doc.import_batch(&updates).map_err(|e| e.to_string())?;
            let space = Self::read_cache(&doc, id)?;
            return Ok((doc, space, names, snapshot));
        }
    }

    fn new_space_doc(space: &Space) -> Result<LoroDoc, String> {
        let doc = LoroDoc::new();
        let meta = doc.get_map("meta");
        for (key, value) in [
            ("id", space.id.as_str()),
            ("format", Self::FORMAT),
            ("name", space.name.as_str()),
            ("created_at", space.created_at.as_str()),
        ] {
            meta.insert(key, value).map_err(|e| e.to_string())?;
        }
        doc.commit();
        Ok(doc)
    }

    fn read_cache(doc: &LoroDoc, id: &str) -> Result<Space, String> {
        Self::read_maps(doc, &["meta", "quests"])?;
        let meta = doc.get_map("meta");
        if Self::text(&meta, "format")? != Self::FORMAT || Self::text(&meta, "id")? != id {
            return Err("space document format or id does not match".into());
        }
        let space = Space {
            id: id.into(),
            name: Self::text(&meta, "name")?,
            item_order: 0,
            created_at: Self::text(&meta, "created_at")?,
        };
        Self::read_quest_numbers(doc)?;
        Ok(space)
    }

    pub(super) fn read_maps(doc: &LoroDoc, names: &[&str]) -> Result<(), String> {
        let LoroValue::Map(maps) = doc.get_value() else {
            return Err("document contents must be maps".into());
        };
        if maps.iter().any(|(name, value)| {
            !names.contains(&name.as_str())
                || !matches!(value, LoroValue::Container(id) if id.container_type() == ContainerType::Map)
        }) {
            return Err("document maps do not match the format".into());
        }
        Ok(())
    }

    fn is_quest_number(number: &str) -> bool {
        uuid::Uuid::parse_str(number).is_ok_and(|id| id.to_string() == number)
    }

    pub(crate) fn migration_quest_number(space: &str, id: &str) -> String {
        format!("v32/{space}/{id}")
    }

    fn peer_quest_number_agrees(space: &str, id: &str, number: &str) -> bool {
        Self::is_quest_number(number) || number == Self::migration_quest_number(space, id)
    }

    fn read_quest_numbers(doc: &LoroDoc) -> Result<BTreeMap<String, String>, String> {
        let mut numbers = BTreeMap::new();
        let mut error = None;
        doc.get_map("quests").for_each(|id, value| {
            if !Self::is_id(id) {
                error = Some("quest id does not match the format");
                return;
            }
            match value {
                ValueOrContainer::Value(LoroValue::String(number))
                    if Self::is_quest_number(&number) =>
                {
                    numbers.insert(id.to_owned(), number.to_string());
                }
                ValueOrContainer::Value(LoroValue::Bool(false)) => {}
                _ => error = Some("space membership does not match the format"),
            }
        });
        if let Some(error) = error {
            return Err(error.into());
        }
        Ok(numbers)
    }

    pub(crate) fn quest_numbers(&self, space: &str) -> Result<BTreeMap<String, String>, String> {
        Self::read_quest_numbers(&self.read_space_doc(space)?)
    }

    pub(crate) fn write_quest_copy(&self, space: &str, id: &str) -> Result<(), String> {
        let number = uuid::Uuid::new_v4().to_string();
        self.source(space)?.update_doc(space, |doc| {
            doc.get_map("quests")
                .insert(id, number.as_str())
                .map_err(|error| error.to_string())?;
            Ok(())
        })
    }

    pub(super) fn read_full_doc(bytes: &[u8]) -> Result<LoroDoc, String> {
        let doc = LoroDoc::new();
        doc.import(bytes).map_err(|e| e.to_string())?;
        if doc.is_shallow()
            || doc
                .export_pending_updates()
                .map_err(|e| e.to_string())?
                .is_some()
        {
            return Err("document contents are incomplete".into());
        }
        Ok(doc)
    }

    fn read_snapshots(bytes: &[u8]) -> Result<BTreeMap<String, Vec<u8>>, String> {
        let (version, snapshots): (u32, Vec<(String, Vec<u8>)>) =
            serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        if version != Self::SNAPSHOT_VERSION {
            return Err("snapshot format does not match".into());
        }
        let count = snapshots.len();
        let snapshots: BTreeMap<_, _> = snapshots.into_iter().collect();
        if snapshots.len() != count {
            return Err("two snapshots have the same id".into());
        }
        Ok(snapshots)
    }

    fn read_space_data(doc: &LoroDoc, id: &str) -> Result<SpaceData, String> {
        let space = Self::read_cache(doc, id)?;
        let number = Self::optional_text(&doc.get_map("meta"), "space_number")?
            .map(|value| value.parse::<u64>().map_err(|error| error.to_string()))
            .transpose()?
            .unwrap_or(0);
        Ok(SpaceData {
            number,
            name: space.name,
            created_at: space.created_at,
        })
    }

    fn write_space_fields(doc: &LoroDoc, data: &SpaceData) -> Result<(), String> {
        let meta = doc.get_map("meta");
        for (key, value) in [
            ("space_number", data.number.to_string().as_str()),
            ("name", data.name.as_str()),
            ("created_at", data.created_at.as_str()),
        ] {
            meta.insert(key, value).map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    fn change_space_data(
        doc: &LoroDoc,
        id: &str,
        name: &str,
        created_at: Option<&str>,
    ) -> Result<Option<SpaceData>, String> {
        let mut data = Self::read_space_data(doc, id)?;
        if data.name == name && created_at.is_none_or(|value| value == data.created_at) {
            return Ok(None);
        }
        data.number = data
            .number
            .checked_add(1)
            .ok_or("The space number is too large.")?;
        data.name = name.into();
        if let Some(created_at) = created_at {
            data.created_at = created_at.into();
        }
        Ok(Some(data))
    }

    fn peer_vector(&self, space: &str, db: &mut dyn DbSession) -> Result<Vec<u8>, String> {
        let data = Self::read_space_data(&self.read_space_snapshot(space, db)?, space)?;
        let mut quests = Vec::new();
        for (id, _, number, _) in db.quest_spaces(Some(space))? {
            let vector = self.quests.version_vector(&id, Some(db))?;
            let (id, number) = Self::peer_quest_id(db, space, id, number)?;
            quests.push((id, number, vector));
        }
        quests.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        Self::write_peer_data(space, data, quests, db)
    }

    fn read_peer_vector(space: &str, bytes: &[u8]) -> Result<Vec<u8>, String> {
        let mut data: PeerData<QuestVector> =
            serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
        let mut ids = Self::removal_ids(space, &data.4)?;
        if data.0 != Self::PEER_VERSION
            || data.1 != space
            || !Self::is_id(space)
            || data.3.iter().any(|(id, number, vector)| {
                !Self::is_id(id)
                    || !ids.insert(id)
                    || !Self::peer_quest_number_agrees(space, id, number)
                    || vector.values().any(|&count| count <= 0)
            })
        {
            return Err("The peer vector format or space ID does not agree.".into());
        }
        data.3.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        data.4.sort_unstable();
        serde_json::to_vec(&data).map_err(|error| error.to_string())
    }

    fn peer_snapshots(&self, space: &str, db: &mut dyn DbSession) -> Result<Vec<u8>, String> {
        let data = Self::read_space_data(&self.read_space_snapshot(space, db)?, space)?;
        let mut quests = Vec::new();
        for (id, _, number, _) in db.quest_spaces(Some(space))? {
            let native = self.quests.export_snapshot(&id, Some(db))?;
            let (id, number) = Self::peer_quest_id(db, space, id, number)?;
            quests.push((id, number, native));
        }
        quests.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        Self::write_peer_data(space, data, quests, db)
    }

    fn peer_quest_id(
        db: &mut dyn DbSession,
        space: &str,
        id: String,
        number: String,
    ) -> Result<(String, String), String> {
        let Some(copy) = db.quest_copy(&id)? else {
            return Ok((id, number));
        };
        if space != copy.space_id || number != Self::migration_quest_number(space, &id) {
            return Err("The quest copy space or number does not agree.".into());
        }
        let number = Self::migration_quest_number(space, &copy.quest_id);
        Ok((copy.quest_id, number))
    }

    fn local_quest_id(
        db: &mut dyn DbSession,
        space: &str,
        id: String,
        number: String,
    ) -> Result<Option<(String, String)>, String> {
        if let Some(local) = db.quest_copy_id(space, &id)? {
            if number != Self::migration_quest_number(space, &id) {
                return Ok(None);
            }
            let number = Self::migration_quest_number(space, &local);
            return Ok(Some((local, number)));
        }
        Ok(db.quest_copy(&id)?.is_none().then_some((id, number)))
    }

    fn write_peer_data<T: serde::Serialize>(
        space: &str,
        data: SpaceData,
        quests: Vec<T>,
        db: &mut dyn DbSession,
    ) -> Result<Vec<u8>, String> {
        let mut removals = db
            .list_quest_removals(space)?
            .into_iter()
            .map(|(id, number)| Self::peer_quest_id(db, space, id, number))
            .collect::<Result<Vec<_>, _>>()?;
        removals.sort_unstable();
        serde_json::to_vec(&PeerData(
            Self::PEER_VERSION,
            space.into(),
            data,
            quests,
            removals,
        ))
        .map_err(|error| error.to_string())
    }

    fn removal_ids<'a>(
        space: &str,
        removals: &'a QuestRemovals,
    ) -> Result<BTreeSet<&'a str>, String> {
        let mut ids = BTreeSet::new();
        for (id, number) in removals {
            if !Self::is_id(id)
                || !ids.insert(id.as_str())
                || !Self::peer_quest_number_agrees(space, id, number)
            {
                return Err("The peer removal ID or quest number is incorrect.".into());
            }
        }
        Ok(ids)
    }

    fn read_peer_snapshots(space: &str, bytes: &[u8]) -> Result<PeerData<QuestSnapshot>, String> {
        let data: PeerData<QuestSnapshot> =
            serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
        if data.0 != Self::PEER_VERSION || data.1 != space || !Self::is_id(space) {
            return Err("The peer data format or space ID does not agree.".into());
        }
        let mut ids = Self::removal_ids(space, &data.4)?;
        for (id, number, native) in &data.3 {
            if !Self::is_id(id)
                || !ids.insert(id)
                || !Self::peer_quest_number_agrees(space, id, number)
            {
                return Err("The peer quest ID or number is incorrect.".into());
            }
            let doc = Self::read_full_doc(native)?;
            super::LoroQuestDocDataSource::read_contents(&doc, id, space)?;
        }
        Ok(data)
    }

    fn merge_peer_updates(
        &self,
        space: &str,
        bytes: &[u8],
        peer: Option<&SpacePeer<'_>>,
    ) -> Result<Result<(), String>, String> {
        let PeerData(_, _, data, quests, removals) = match Self::read_peer_snapshots(space, bytes) {
            Ok(snapshot) => snapshot,
            Err(error) => return Ok(Err(error)),
        };
        self.write_space_data(|db| {
            let db = db.ok_or("The space needs a database.")?;
            if let Some(peer) = peer {
                if !Self::space_peer_is_active(db, space, peer)? {
                    return Ok(Err("The peer cannot read or change this space.".into()));
                }
            }
            let doc = self.read_space_snapshot(space, db)?;
            let current = Self::read_space_data(&doc, space)?;
            let placements: BTreeMap<_, _> = db
                .quest_spaces(None)?
                .into_iter()
                .map(|(id, space, number, _)| (id, (space, number)))
                .collect();
            let mut current_quests = Vec::new();
            let mut skipped_copy = false;
            for (peer_id, number, native) in quests {
                let Some((id, number)) = Self::local_quest_id(db, space, peer_id.clone(), number)?
                else {
                    return Ok(Err("The peer quest space or number does not agree.".into()));
                };
                if db.quest_is_removed(&id, space)? {
                    continue;
                }
                if id != peer_id {
                    let doc = Self::read_full_doc(&native)?;
                    let (quest, _) =
                        super::LoroQuestDocDataSource::read_contents(&doc, &peer_id, space)?;
                    if quest.moved_to.is_some() {
                        return Ok(Err("The peer cannot move this quest copy.".into()));
                    }
                }
                let owner = db.find_setting(&Self::quest_device_key(&id))?;
                let first_share = db.find_setting(&Self::quest_device_number_key(&id))?;
                if let Some((placed_space, placed_number)) = placements.get(&id) {
                    if placed_space != space
                        && peer.is_some()
                        && id == peer_id
                        && number == Self::migration_quest_number(space, &id)
                    {
                        // Leave the quest in its space. Other quests in this update can still change.
                        skipped_copy = true;
                        continue;
                    }
                    let peer_number = Self::quest_device_number(space, &number)?;
                    if placed_space != space
                        || placed_number != &number
                        || first_share.is_some_and(|value| value != peer_number)
                    {
                        return Ok(Err("The peer quest space or number does not agree.".into()));
                    }
                    if owner.as_deref().is_some_and(Self::is_quest_number) {
                        return Ok(Err("The peer cannot change this local quest.".into()));
                    }
                    let before = self.quests.get(&id, space, Some(db))?;
                    if before.moved_to.is_some() {
                        let doc =
                            Self::read_full_doc(&self.quests.export_snapshot(&id, Some(db))?)?;
                        doc.import(&native).map_err(|error| error.to_string())?;
                        let (after, _) =
                            super::LoroQuestDocDataSource::read_contents(&doc, &peer_id, space)?;
                        if before.moved_to != after.moved_to {
                            return Ok(Err("The peer cannot restore a moved quest.".into()));
                        }
                    }
                } else if owner.is_some() || first_share.is_some() {
                    let peer_owner = peer.map(|peer| format!("{}/{}", peer.device_id, peer.key));
                    if peer_owner.is_none()
                        || owner != peer_owner
                        || first_share != Some(Self::quest_device_number(space, &number)?)
                    {
                        return Ok(Err("The peer cannot add this quest again.".into()));
                    }
                }
                current_quests.push((id, number, native));
            }
            if skipped_copy && current_quests.is_empty() {
                return Ok(Err("The peer quest space or number does not agree.".into()));
            }
            let mut local_removals = Vec::new();
            for (id, number) in removals {
                let Some(removal) = Self::local_quest_id(db, space, id, number)? else {
                    return Ok(Err("The peer quest space or number does not agree.".into()));
                };
                local_removals.push(removal);
            }
            for (id, number) in local_removals {
                // A removal cannot set the first share. If content arrives later,
                // its quest number can be recorded. The next comparison with a
                // peer that has the removal mark sends the removal again.
                if db.quest_is_removed(&id, space)? || !db.quest_is_shared(&id, space, &number)? {
                    continue;
                }
                if let Some((placed_space, placed_number)) = placements.get(&id) {
                    if placed_space != space
                        || placed_number != &number
                        || self.quests.get(&id, space, Some(db))?.moved_to.is_some()
                    {
                        continue;
                    }
                }
                db.purge_quest(&id, space, Some(&number), placements.contains_key(&id))?;
            }
            for (id, number, native) in current_quests {
                let placed = placements.contains_key(&id);
                if !placed {
                    db.write(LocalWrite::QuestSpace(
                        id.clone(),
                        space.into(),
                        number.clone(),
                        false,
                    ))?;
                }
                // A new placement uses the peer snapshot, not files left by a deleted space.
                self.quests.import_updates(&id, &native, placed, Some(db))?;
                if peer.is_some() {
                    db.record_quest_share(&id, space, &number)?;
                }
            }
            if data > current {
                Self::write_space_snapshot(space, &doc, &data, db)?;
            }
            Ok(Ok(()))
        })
    }

    pub(crate) fn import_backup_snapshot(
        space_id: &str,
        bytes: &[u8],
    ) -> Result<(Space, Vec<Quest>, Vec<QuestOccurrence>), String> {
        let (space, snapshots): (Space, Vec<(String, Vec<u8>)>) =
            serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
        if space.id != space_id || !Self::is_id(space_id) {
            return Err("The backup space ID does not agree.".into());
        }
        let mut ids = BTreeSet::new();
        let mut quests = Vec::new();
        let mut days = Vec::new();
        for (id, bytes) in snapshots {
            if !Self::is_id(&id) || !ids.insert(id.clone()) {
                return Err("The backup quest ID is incorrect.".into());
            }
            let doc = Self::read_full_doc(&bytes)?;
            let (quest, marks) = super::LoroQuestDocDataSource::read_contents(&doc, &id, space_id)?;
            quests.push(quest);
            days.extend(marks);
        }
        Ok((space, quests, days))
    }

    pub(super) fn map(value: ValueOrContainer) -> Result<LoroMap, String> {
        match value {
            ValueOrContainer::Container(Container::Map(map)) => Ok(map),
            _ => Err("expected a Loro map".into()),
        }
    }

    fn optional_text(map: &LoroMap, key: &str) -> Result<Option<String>, String> {
        match map.get(key) {
            None | Some(ValueOrContainer::Value(LoroValue::Null)) => Ok(None),
            Some(ValueOrContainer::Value(LoroValue::String(value))) => Ok(Some(value.to_string())),
            Some(ValueOrContainer::Container(Container::Text(text))) => Ok(Some(text.to_string())),
            _ => Err(format!("expected text or null: {key}")),
        }
    }

    pub(super) fn text(map: &LoroMap, key: &str) -> Result<String, String> {
        Self::optional_text(map, key)?.ok_or_else(|| format!("missing text: {key}"))
    }

    fn write_optional(map: &LoroMap, key: &str, value: Option<&str>) -> Result<(), String> {
        match value {
            Some(value) => map.insert(key, value),
            None => map.insert(key, LoroValue::Null),
        }
        .map_err(|e| e.to_string())
    }

    fn write_description(map: &LoroMap, value: Option<&str>) -> Result<(), String> {
        match value {
            None => map
                .insert("description", LoroValue::Null)
                .map_err(|e| e.to_string()),
            Some(value) => {
                let text = match map.get("description") {
                    Some(ValueOrContainer::Container(Container::Text(text))) => text,
                    None | Some(ValueOrContainer::Value(LoroValue::Null)) => map
                        .insert_container("description", LoroText::new())
                        .map_err(|e| e.to_string())?,
                    _ => return Err("expected a description text child".into()),
                };
                text.update(value, Default::default())
                    .map_err(|e| e.to_string())
            }
        }
    }

    pub(super) fn read_quest(map: &LoroMap, space: &str, id: &str) -> Result<Quest, String> {
        let description = Self::optional_text(map, "description")?;
        let deleted_at = Self::optional_text(map, "deleted_at")?;
        let moved_to = Self::optional_text(map, "moved_to")?;
        if moved_to
            .as_ref()
            .is_some_and(|target| target.is_empty() || target == id)
            || (moved_to.is_some() && deleted_at.is_none())
        {
            return Err("invalid moved quest deletion record".into());
        }
        Ok(Quest {
            id: id.into(),
            space_id: space.into(),
            title: Self::text(map, "title")?,
            is_checklist: !crate::models::checklist::parse(
                description.as_deref().unwrap_or_default(),
            )
            .is_empty(),
            description,
            status: Self::text(map, "status")?,
            energy: parse_energy_name(&Self::text(map, "energy")?).ok_or("invalid quest energy")?,
            priority: parse_priority_name(&Self::text(map, "priority")?)
                .ok_or("invalid quest priority")?,
            due: Self::optional_text(map, "due")?,
            due_time: Self::optional_text(map, "due_time")?,
            repeat_rule: Self::optional_text(map, "repeat_rule")?,
            completed_at: Self::optional_text(map, "completed_at")?,
            order_rank: Self::text(map, "order_rank")?,
            focus_enter_count: 0,
            created_at: Self::text(map, "created_at")?,
            updated_at: Self::text(map, "updated_at")?,
            deleted_at,
            moved_to,
        })
    }

    pub(super) fn write_quest(map: &LoroMap, quest: &Quest) -> Result<(), String> {
        for (key, value) in [
            ("title", quest.title.as_str()),
            ("status", quest.status.as_str()),
            ("energy", energy_name(quest.energy)),
            ("priority", priority_name(quest.priority)),
            ("order_rank", quest.order_rank.as_str()),
            ("created_at", quest.created_at.as_str()),
            ("updated_at", quest.updated_at.as_str()),
        ] {
            map.insert(key, value).map_err(|e| e.to_string())?;
        }
        for (key, value) in [
            ("due", quest.due.as_deref()),
            ("due_time", quest.due_time.as_deref()),
            ("repeat_rule", quest.repeat_rule.as_deref()),
            ("completed_at", quest.completed_at.as_deref()),
            ("deleted_at", quest.deleted_at.as_deref()),
            ("moved_to", quest.moved_to.as_deref()),
        ] {
            Self::write_optional(map, key, value)?;
        }
        Self::write_description(map, quest.description.as_deref())
    }

    pub(super) fn read_occurrence(map: &LoroMap, key: &str) -> Result<QuestOccurrence, String> {
        let (quest_id, period_key) = key
            .rsplit_once('/')
            .filter(|(quest_id, period_key)| !quest_id.is_empty() && !period_key.is_empty())
            .ok_or("invalid occurrence key")?;
        Ok(QuestOccurrence {
            quest_id: quest_id.into(),
            period_key: period_key.into(),
            status: Self::optional_text(map, "status")?,
            closed_at: Self::optional_text(map, "closed_at")?,
            title: Self::optional_text(map, "title")?,
            description: Self::optional_text(map, "description")?,
            energy: Self::optional_text(map, "energy")?
                .map(|s| parse_energy_name(&s).ok_or("invalid occurrence energy"))
                .transpose()?,
            priority: Self::optional_text(map, "priority")?
                .map(|s| parse_priority_name(&s).ok_or("invalid occurrence priority"))
                .transpose()?,
            due_time: Self::optional_text(map, "due_time")?,
            created_at: Self::text(map, "created_at")?,
            updated_at: Self::text(map, "updated_at")?,
        })
    }

    pub(super) fn write_occurrence(map: &LoroMap, day: &QuestOccurrence) -> Result<(), String> {
        for (key, value) in [
            ("status", day.status.as_deref()),
            ("closed_at", day.closed_at.as_deref()),
            ("title", day.title.as_deref()),
            ("energy", day.energy.map(energy_name)),
            ("priority", day.priority.map(priority_name)),
            ("due_time", day.due_time.as_deref()),
        ] {
            Self::write_optional(map, key, value)?;
        }
        Self::write_description(map, day.description.as_deref())?;
        map.insert("created_at", day.created_at.as_str())
            .map_err(|e| e.to_string())?;
        map.insert("updated_at", day.updated_at.as_str())
            .map_err(|e| e.to_string())
    }

    pub(super) fn write_file(path: &Path, bytes: &[u8], replace: bool) -> Result<(), String> {
        let parent = path.parent().ok_or("missing file parent")?;
        let mut file = tempfile::NamedTempFile::new_in(parent).map_err(|e| e.to_string())?;
        file.write_all(bytes).map_err(|e| e.to_string())?;
        file.as_file().sync_all().map_err(|e| e.to_string())?;
        if replace {
            file.persist(path)
        } else {
            file.persist_noclobber(path)
        }
        .map_err(|e| e.to_string())?;
        Self::sync_directory(parent)
    }

    pub(super) fn sync_directory(path: &Path) -> Result<(), String> {
        #[cfg(unix)]
        File::open(path)
            .and_then(|f| f.sync_all())
            .map_err(|e| e.to_string())?;
        #[cfg(not(unix))]
        let _ = path;
        Ok(())
    }

    fn write_update(&self, id: &str, doc: &LoroDoc, bytes: &[u8]) -> Result<PathBuf, String> {
        let path = self.space_path(id)?;
        fs::create_dir_all(path.join("updates")).map_err(|e| e.to_string())?;
        Self::sync_directory(&path)?;
        Self::sync_directory(&self.root)?;
        if let Some(parent) = self.root.parent() {
            Self::sync_directory(parent)?;
        }
        let prefix = format!("{}-", doc.peer_id());
        let n = Self::update_names(&path)?
            .iter()
            .filter_map(|p| {
                p.file_stem()?
                    .to_str()?
                    .strip_prefix(&prefix)?
                    .parse::<u64>()
                    .ok()
            })
            .max()
            .unwrap_or(0)
            + 1;
        let target = path.join("updates").join(format!("{prefix}{n}.bin"));
        Self::write_file(&target, bytes, false)?;
        Ok(target)
    }

    fn update_doc(
        &self,
        id: &str,
        work: impl FnOnce(&LoroDoc) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut docs = self.docs(true)?;
        let entry = docs
            .get_mut(id)
            .ok_or_else(|| format!("space not found: {id}"))?;
        let result: Result<(), String> = (|| {
            let before = entry.0.oplog_vv();
            work(&entry.0)?;
            // Different messages keep saved edits separate, including after import.
            // A merge interval alone does not prevent imported changes from merging.
            entry
                .0
                .set_next_commit_message(&uuid::Uuid::new_v4().to_string());
            entry.0.commit();
            if before != entry.0.oplog_vv() {
                let bytes = entry
                    .0
                    .export(ExportMode::updates(&before))
                    .map_err(|e| e.to_string())?;
                let name = self.write_update(id, &entry.0, &bytes)?;
                entry.2.insert(name);
            }
            entry.1 = Self::read_cache(&entry.0, id)?;
            Ok(())
        })();
        if let Err(error) = &result {
            docs.remove(id);
            self.set_status(SpaceRead::Failed(error.clone()))?;
        } else {
            self.set_status(SpaceRead::Ready(entry.1.name.clone()))?;
        }
        result
    }

    #[allow(
        clippy::type_complexity,
        reason = "Snapshot publication uses the private per-space cache"
    )]
    fn write_snapshot(
        &self,
        space_id: &str,
        entry: &mut (LoroDoc, Space, BTreeSet<PathBuf>, Option<Vec<u8>>),
    ) -> Result<(), String> {
        let path = self.space_path(space_id)?;
        let bytes = entry
            .0
            .export(ExportMode::Snapshot)
            .map_err(|e| e.to_string())?;
        // A pending-export error is not an empty pending queue.
        let has_pending = entry
            .0
            .export_pending_updates()
            .map_err(|e| e.to_string())?
            .is_some();
        Self::write_file(&path.join("snapshot.bin"), &bytes, true)?;
        entry.3 = Some(bytes);
        if !has_pending {
            for name in &entry.2 {
                match fs::remove_file(name) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.to_string()),
                }
            }
            if path.join("updates").exists() {
                Self::sync_directory(&path.join("updates"))?;
            }
            entry.2.clear();
        }
        Ok(())
    }

    pub(super) fn field_value(quest: &Quest, field: &str) -> Result<Option<String>, String> {
        Ok(match field {
            "title" => Some(quest.title.clone()),
            "description" => quest.description.clone(),
            "status" => Some(quest.status.clone()),
            "energy" => Some(energy_name(quest.energy).into()),
            "priority" => Some(priority_name(quest.priority).into()),
            "due" => quest.due.clone(),
            "due_time" => quest.due_time.clone(),
            "repeat_rule" => quest.repeat_rule.clone(),
            "completed_at" => quest.completed_at.clone(),
            "deleted_at" => quest.deleted_at.clone(),
            "order_rank" => Some(quest.order_rank.clone()),
            "created_at" => Some(quest.created_at.clone()),
            "updated_at" => Some(quest.updated_at.clone()),
            _ => return Err(format!("unknown quest field: {field}")),
        })
    }
}

impl SpaceDocDataSource for LoroSpaceDocDataSource {
    fn set_local_data(&self, db: Arc<dyn super::DbDataSource>) {
        *self
            .local_data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(db);
    }
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.quests.close();
        // The root lock also covers a complete read that entered before close.
        let _docs = self
            .docs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut sources: Vec<_> = self
            .sources
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        sources.extend(
            self.released_sources
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .drain(..)
                .filter_map(|source| source.upgrade()),
        );
        for source in sources {
            let _read = source
                .snapshot_read
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let _docs = source
                .docs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }
    fn compare_space_files(&self, id: &str) -> Result<(), String> {
        if self.local_data()?.is_some() {
            self.version_vector(id)?;
            return Ok(());
        }
        self.source(id)?.compare_update_files().map(|_| ())
    }

    fn release_space(&self, id: &str) {
        if let Ok(mut sources) = self.sources.lock() {
            // A caller can still hold the released source. Close must wait for it too.
            if let Some(source) = sources.remove(id) {
                let mut released = self
                    .released_sources
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                released.retain(|source| source.strong_count() != 0);
                released.push(Arc::downgrade(&source));
            }
        }
    }

    fn space_status(&self, id: &str) -> Result<SpaceStatus, String> {
        let snapshot = self.local_data()?.is_some();
        let source = self
            .sources
            .lock()
            .map_err(|e| e.to_string())?
            .get(id)
            .cloned();
        let status = match source {
            Some(source) if !snapshot && source.docs.is_poisoned() => {
                SpaceRead::Failed("space document lock failed".into())
            }
            Some(source) => {
                let status = if snapshot {
                    &source.snapshot_status
                } else {
                    &source.status
                };
                status.lock().map_err(|e| e.to_string())?.0.clone()
            }
            None if !Self::is_id(id) => SpaceRead::Failed(format!("invalid space id: {id:?}")),
            None => SpaceRead::Unloaded,
        };
        let status = if self.closed.load(Ordering::Acquire) {
            SpaceRead::Failed("space source is closed".into())
        } else {
            status
        };
        let (state, name, error) = match status {
            SpaceRead::Unloaded => (SpaceLoadState::Unloaded, None, None),
            SpaceRead::Loading => (SpaceLoadState::Loading, None, None),
            SpaceRead::Ready(name) => (SpaceLoadState::Ready, Some(name), None),
            SpaceRead::Failed(error) => (SpaceLoadState::Failed, None, Some(error)),
        };
        Ok(SpaceStatus {
            id: id.into(),
            name,
            state,
            error,
        })
    }

    fn space(&self, id: &str) -> Result<Space, String> {
        if let Some(db) = self.local_data()? {
            return db.read(|db| self.space_in(id, db));
        }
        let source = self.source(id)?;
        let docs = source.docs(false)?;
        docs.get(id)
            .map(|entry| entry.1.clone())
            .ok_or_else(|| format!("space not found: {id}"))
    }

    fn space_in(&self, id: &str, db: &mut dyn DbSession) -> Result<Space, String> {
        Self::read_cache(&self.read_space_snapshot(id, db)?, id)
    }

    /// Read the stored space doc into its cache; return immediately for a valid cache.
    /// An explicit call can read again after failure. It does not reset data or start services.
    fn start_space(&self, id: &str) -> Result<(), String> {
        if let Some(db) = self.local_data()? {
            let source = self.source_entry(id)?;
            let revision = source.snapshot_status.lock().map_err(|e| e.to_string())?.1;
            return source.read_snapshot_status(id, &*db, Some(revision));
        }
        let source = self.source(id)?;
        let revision = source.status.lock().map_err(|e| e.to_string())?.1;
        let mut docs = source.docs.lock().map_err(|e| e.to_string())?;
        if self.closed.load(Ordering::Acquire) {
            return Err("space source is closed".into());
        }
        {
            let status = source.status.lock().map_err(|e| e.to_string())?;
            match &status.0 {
                SpaceRead::Ready(_) if docs.contains_key(id) => return Ok(()),
                SpaceRead::Failed(error) if status.1 != revision => {
                    return Err(error.clone());
                }
                _ => {}
            }
        }
        docs.clear();
        source.read_docs(&mut docs)
    }

    fn list_spaces(&self) -> Result<Vec<Space>, String> {
        if let Some(db) = self.local_data()? {
            return db.read(|db| {
                db.list_spaces()?
                    .into_iter()
                    .map(|row| Self::read_cache(&self.read_space_snapshot(&row.id, db)?, &row.id))
                    .collect()
            });
        }
        Ok(self.docs(false)?.values().map(|e| e.1.clone()).collect())
    }

    fn list_quests(&self, space_id: &str) -> Result<Vec<Quest>, String> {
        if let Some(db) = self.local_data()? {
            return db.read(|db| self.list_quests_in(space_id, db));
        }
        if self.selected.is_none() {
            return self.source(space_id)?.list_quests(space_id);
        }
        let docs = self.docs(true)?;
        let entry = docs.get(space_id).ok_or("space not found")?;
        let quests = Self::read_quest_numbers(&entry.0)?
            .keys()
            .map(|id| self.quests.get(id, space_id, None))
            .collect::<Result<Vec<_>, _>>()?;
        if self.read_space(space_id)?.0.oplog_vv() != entry.0.oplog_vv() {
            return Err("space changed during read".into());
        }
        Ok(quests)
    }

    fn list_occurrences(&self, space_id: &str) -> Result<Vec<QuestOccurrence>, String> {
        if let Some(db) = self.local_data()? {
            return db.read(|db| self.list_occurrences_in(space_id, db));
        }
        if self.selected.is_none() {
            return self.source(space_id)?.list_occurrences(space_id);
        }
        let before = self.version_vector(space_id)?;
        let mut result = Vec::new();
        for quest in self.list_quests(space_id)? {
            result.extend(self.quests.occurrences(&quest.id, None)?);
        }
        if self.version_vector(space_id)? != before {
            return Err("space changed during read".into());
        }
        Ok(result)
    }

    fn list_quests_in(&self, space_id: &str, db: &mut dyn DbSession) -> Result<Vec<Quest>, String> {
        self.read_space_snapshot(space_id, db)?;
        db.quest_spaces(Some(space_id))?
            .into_iter()
            .map(|(id, _, _, _)| self.quests.get(&id, space_id, Some(db)))
            .collect()
    }

    fn list_occurrences_in(
        &self,
        space_id: &str,
        db: &mut dyn DbSession,
    ) -> Result<Vec<QuestOccurrence>, String> {
        self.read_space_snapshot(space_id, db)?;
        let mut result = Vec::new();
        for (id, _, _, _) in db.quest_spaces(Some(space_id))? {
            result.extend(self.quests.occurrences(&id, Some(db))?);
        }
        Ok(result)
    }

    fn get_quest_in(&self, id: &str, db: &mut dyn DbSession) -> Result<Option<Quest>, String> {
        db.quest_spaces(None)?
            .into_iter()
            .find(|row| row.0 == id)
            .map(|(_, space, _, _)| self.quests.get(id, &space, Some(db)))
            .transpose()
    }

    fn get_quest(&self, id: &str) -> Result<Option<Quest>, String> {
        if let Some(db) = self.local_data()? {
            return db.read(|db| self.get_quest_in(id, db));
        }
        for space in self.space_ids()? {
            if let Some(quest) = self
                .list_quests(&space)?
                .into_iter()
                .find(|quest| quest.id == id)
            {
                return Ok(Some(quest));
            }
        }
        Ok(None)
    }

    fn create_space_in(&self, space: &Space, db: &mut dyn DbSession) -> Result<(), String> {
        if self.closed.load(Ordering::Acquire) {
            return Err("space source is closed".into());
        }
        if self.space_path(&space.id)?.exists()
            || db.list_spaces()?.iter().any(|row| row.id == space.id)
        {
            return Err(format!("space already exists: {}", space.id));
        }
        let doc = Self::new_space_doc(space)?;
        let bytes = doc
            .export(ExportMode::Snapshot)
            .map_err(|e| e.to_string())?;
        db.write(LocalWrite::Space(space.clone()))?;
        db.write(LocalWrite::SpaceSnapshot(space.clone(), bytes))?;
        self.space_in(&space.id, db).map(|_| ())
    }

    fn create_space(&self, space: &Space) -> Result<(), String> {
        if self.selected.is_none() {
            return self.write_space_data(|_| self.source(&space.id)?.create_space(space));
        }
        if self.closed.load(Ordering::Acquire) {
            return Err("space source is closed".into());
        }
        let mut docs = self.docs.lock().map_err(|e| e.to_string())?;
        if self.closed.load(Ordering::Acquire) {
            return Err("space source is closed".into());
        }
        let path = self.space_path(&space.id)?;
        if docs.contains_key(&space.id) || path.exists() {
            return Err(format!("space already exists: {}", space.id));
        }
        let result: Result<(), String> = (|| {
            let doc = Self::new_space_doc(space)?;
            let bytes = doc
                .export(ExportMode::Snapshot)
                .map_err(|e| e.to_string())?;
            fs::create_dir_all(path.join("updates")).map_err(|e| e.to_string())?;
            Self::sync_directory(&path)?;
            Self::sync_directory(&self.root)?;
            if let Some(parent) = self.root.parent() {
                Self::sync_directory(parent)?;
            }
            Self::write_file(&path.join("snapshot.bin"), &bytes, false)?;
            docs.insert(
                space.id.clone(),
                (doc, space.clone(), BTreeSet::new(), Some(bytes)),
            );
            Ok(())
        })();
        if result.is_ok() {
            self.set_status(SpaceRead::Ready(space.name.clone()))?;
        }
        result
    }

    fn update_space(&self, space: &Space) -> Result<(), String> {
        let created_at = Some(space.created_at.as_str());
        if self.selected.is_none() {
            return self.write_space_data(|db| {
                if let Some(db) = db {
                    return self
                        .update_space_snapshot(&space.id, &space.name, created_at, db)
                        .map(|_| ());
                }
                self.source(&space.id)?.update_space(space)
            });
        }
        self.update_doc(&space.id, |doc| {
            if let Some(data) = Self::change_space_data(doc, &space.id, &space.name, created_at)? {
                Self::write_space_fields(doc, &data)?;
            }
            Ok(())
        })
    }

    fn update_space_in(
        &self,
        id: &str,
        name: &str,
        db: &mut dyn DbSession,
    ) -> Result<Space, String> {
        self.update_space_snapshot(id, name, None, db)
    }

    fn delete_space_files(&self, space_id: &str) -> Result<(), String> {
        let db = self.local_data()?.ok_or("The space requires a database.")?;
        db.write_transaction(|db| {
            if db.list_spaces()?.iter().any(|space| space.id == space_id) {
                return Err("Fini cannot delete files for a local space.".into());
            }
            let source = self.source(space_id)?;
            let mut docs = source.docs.lock().map_err(|error| error.to_string())?;
            let path = source.space_path(space_id)?;
            match fs::remove_dir_all(path) {
                Ok(()) => Self::sync_directory(&self.root)?,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.to_string()),
            }
            docs.remove(space_id);
            source.set_status(SpaceRead::Unloaded)?;
            self.release_space(space_id);
            Ok(())
        })
    }

    fn create_quest(&self, space_id: &str, quest: &Quest) -> Result<(), String> {
        self.write_quest_data(space_id, quest, true)
    }

    fn write_quest(&self, space_id: &str, quest: &Quest) -> Result<(), String> {
        self.write_quest_data(space_id, quest, false)
    }
    fn write_quest_in(&self, quest: &Quest, db: &mut dyn DbSession) -> Result<(), String> {
        if !Self::is_id(&quest.id) {
            return Err("The quest ID or space does not match.".into());
        }
        let _lock = self.docs.lock().map_err(|e| e.to_string())?;
        self.write_quest_snapshot(quest, false, db)
    }

    fn update_quest(&self, space_id: &str, quest: &Quest) -> Result<(), String> {
        self.write_space_data(|db| {
            let _lock = self.docs.lock().map_err(|e| e.to_string())?;
            if quest.space_id != space_id {
                return Err("quest is outside the requested scope".into());
            }
            if let Some(db) = db {
                self.check_quest_space(Some(db), space_id, &quest.id)?;
                self.quests.write(quest, Some(db))
            } else {
                self.check_quest_space(None, space_id, &quest.id)?;
                self.quests.write(quest, None)
            }
        })
    }

    fn write_quest_edit(
        &self,
        space: &str,
        id: &str,
        edit: &mut QuestEdit<'_>,
        db: &mut dyn DbSession,
    ) -> Result<(), String> {
        let _lock = self.docs.lock().map_err(|e| e.to_string())?;
        self.check_quest_space(Some(db), space, id)?;
        let updates = self.quests.quest_edit(id, space, edit, Some(db))?;
        if !updates.is_empty() {
            self.quests.import_updates(id, &updates, true, Some(db))?;
        }
        Ok(())
    }

    fn move_quest_space(
        &self,
        id: &str,
        source: &str,
        destination: &str,
    ) -> Result<(Quest, Vec<QuestOccurrence>), String> {
        let db = self
            .local_data()?
            .ok_or("The quest move requires a database.")?;
        db.write_transaction(|db| {
            let row = db
                .quest_spaces(Some(source))?
                .into_iter()
                .find(|row| row.0 == id && row.3)
                .ok_or("Fini cannot move this quest.")?;
            if source == destination
                || db.find_setting(&Self::quest_device_key(id))?.as_deref() != Some(&row.2)
                || db
                    .find_setting(&Self::quest_device_number_key(id))?
                    .is_some()
                || db.list_mappings()?.iter().any(|row| {
                    row.end_of_sync_at.is_none()
                        && (row.space_id == source || row.space_id == destination)
                })
            {
                return Err("Fini cannot move this quest.".into());
            }
            self.read_space_snapshot(source, db)?;
            self.read_space_snapshot(destination, db)?;
            let mut quest = self.quests.get(id, source, Some(db))?;
            if quest.deleted_at.is_some() || quest.moved_to.is_some() {
                return Err("The quest is deleted.".into());
            }
            let marks = self.quests.occurrences(id, Some(db))?;
            db.write(LocalWrite::MoveQuestSpace(
                id.into(),
                source.into(),
                destination.into(),
            ))?;
            quest.space_id = destination.into();
            Ok((quest, marks))
        })
    }

    fn write_occurrence(&self, space_id: &str, day: &QuestOccurrence) -> Result<(), String> {
        self.write_space_data(|db| {
            if let Some(db) = db {
                self.write_occurrence_in(space_id, day, db)
            } else {
                let _lock = self.docs.lock().map_err(|e| e.to_string())?;
                self.check_quest_space(None, space_id, &day.quest_id)?;
                self.quests.write_occurrence(day, None)
            }
        })
    }

    fn write_occurrence_in(
        &self,
        space_id: &str,
        day: &QuestOccurrence,
        db: &mut dyn DbSession,
    ) -> Result<(), String> {
        let _lock = self.docs.lock().map_err(|e| e.to_string())?;
        self.check_quest_space(Some(db), space_id, &day.quest_id)?;
        self.quests.write_occurrence(day, Some(db))
    }

    fn delete_occurrence(&self, space_id: &str, quest_id: &str, day: &str) -> Result<(), String> {
        self.write_space_data(|db| {
            let _lock = self.docs.lock().map_err(|e| e.to_string())?;
            if let Some(db) = db {
                self.check_quest_space(Some(db), space_id, quest_id)?;
                self.quests.delete_occurrence(quest_id, day, Some(db))
            } else {
                self.check_quest_space(None, space_id, quest_id)?;
                self.quests.delete_occurrence(quest_id, day, None)
            }
        })
    }

    fn version_vector(&self, space_id: &str) -> Result<Vec<u8>, String> {
        if let Some(db) = self.local_data()? {
            return db.read(|db| self.peer_vector(space_id, db));
        }
        if self.selected.is_none() {
            return self.write_space_data(|_| self.source(space_id)?.version_vector(space_id));
        }
        let docs = self.docs(true)?;
        let doc = &docs.get(space_id).ok_or("space not found")?.0;
        let mut vectors = BTreeMap::from([(
            String::new(),
            doc.oplog_vv()
                .iter()
                .map(|(&id, &count)| (id, count))
                .collect(),
        )]);
        for id in Self::read_quest_numbers(doc)?.into_keys() {
            let vector = self.quests.version_vector(&id, None)?;
            vectors.insert(id, vector);
        }
        serde_json::to_vec(&(Self::SNAPSHOT_VERSION, space_id, vectors)).map_err(|e| e.to_string())
    }

    fn record_space_device(
        &self,
        space: &str,
        vector: &[u8],
        peer: &str,
        key: &str,
        kind: ChannelKind,
        local_key: &str,
    ) -> Result<bool, String> {
        let peer = SpacePeer {
            device_id: peer,
            key,
            kind,
            local_key,
        };
        self.write_space_data(|db| {
            let db = db.ok_or("The space needs a database.")?;
            if !Self::space_peer_is_active(db, space, &peer)?
                || self.peer_vector(space, db)? != vector
            {
                return Ok(false);
            }
            for (id, _, number, may_move) in db.quest_spaces(Some(space))? {
                Self::check_quest_device_number(db, &id, space, Some(&number))?;
                let key = Self::quest_device_key(&id);
                let number_key = Self::quest_device_number_key(&id);
                if may_move
                    && db.find_setting(&key)?.as_deref() == Some(number.as_str())
                    && db.find_setting(&number_key)?.is_none()
                {
                    let device = db
                        .find_setting("device.id")?
                        .filter(|id| Self::is_id(id))
                        .ok_or("Fini cannot read the local device ID.")?;
                    db.write(LocalWrite::Setting(key, format!("{device}/{local_key}")))?;
                    db.write(LocalWrite::Setting(
                        number_key,
                        Self::quest_device_number(space, &number)?,
                    ))?;
                    db.write(LocalWrite::ShareQuestSpace(id.clone(), space.into()))?;
                }
                db.record_quest_share(&id, space, &number)?;
            }
            Ok(true)
        })
    }

    fn list_quest_devices(
        &self,
        space: &str,
        peer: &SpacePeer<'_>,
    ) -> Result<Vec<QuestDevice>, String> {
        self.write_space_data(|db| {
            let db = db.ok_or("The space needs a database.")?;
            let Some(device_id) = db.find_setting("device.id")?.filter(|id| Self::is_id(id)) else {
                return Ok(Vec::new());
            };
            if !Self::space_peer_is_active(db, space, peer)? {
                return Ok(Vec::new());
            }
            let owner = format!("{device_id}/{}", peer.local_key);
            let mut devices = Vec::new();
            for (id, _, number, _) in db.quest_spaces(Some(space))? {
                if db.find_setting(&Self::quest_device_key(&id))?.as_deref() != Some(owner.as_str())
                    || db.find_setting(&Self::quest_device_number_key(&id))?
                        != Some(Self::quest_device_number(space, &number)?)
                {
                    continue;
                }
                let device = QuestDevice {
                    space_id: space.into(),
                    quest_id: id,
                    quest_number: number,
                    device_id: device_id.clone(),
                };
                let key = Self::quest_device_accepted_key(&device.quest_id, peer.device_id)?;
                if db.find_setting(&key)? != Some(Self::quest_device_accepted_value(&device, peer)?)
                {
                    devices.push(device);
                }
            }
            Ok(devices)
        })
    }

    fn accept_quest_device(
        &self,
        device: &QuestDevice,
        peer: &SpacePeer<'_>,
    ) -> Result<bool, String> {
        let space = &device.space_id;
        if device.device_id != peer.device_id || !Self::is_id(space) {
            return Ok(false);
        }
        self.write_space_data(|db| {
            let db = db.ok_or("The space needs a database.")?;
            if !Self::space_peer_is_active(db, space, peer)?
                || !self.quest_device_number_agrees(device, db)?
            {
                return Ok(false);
            }
            let key = Self::quest_device_key(&device.quest_id);
            let number_key = Self::quest_device_number_key(&device.quest_id);
            let owner = format!("{}/{}", peer.device_id, peer.key);
            let number = Self::quest_device_number(space, &device.quest_number)?;
            match (db.find_setting(&key)?, db.find_setting(&number_key)?) {
                (None, None) => {
                    // Fini can read a file after a failed directory sync.
                    self.quests.sync_updates(&device.quest_id, Some(db))?;
                    let path = self.space_path(space)?;
                    Self::sync_directory(&path.join("updates"))?;
                    Self::sync_directory(&path)?;
                    db.write(LocalWrite::Setting(key, owner))?;
                    db.write(LocalWrite::Setting(number_key, number))?;
                    Ok(true)
                }
                (Some(current_owner), Some(current_number)) => {
                    Ok(current_owner == owner && current_number == number)
                }
                _ => Ok(false),
            }
        })
    }

    fn set_quest_device_accepted(
        &self,
        device: &QuestDevice,
        peer: &SpacePeer<'_>,
    ) -> Result<(), String> {
        let space = &device.space_id;
        if !Self::is_id(space) || !Self::is_id(&device.device_id) {
            return Ok(());
        }
        self.write_space_data(|db| {
            let db = db.ok_or("The space needs a database.")?;
            if db.find_setting("device.id")?.as_deref() != Some(device.device_id.as_str())
                || !Self::space_peer_is_active(db, space, peer)?
                || !self.quest_device_number_agrees(device, db)?
                || db.find_setting(&Self::quest_device_key(&device.quest_id))?
                    != Some(format!("{}/{}", device.device_id, peer.local_key))
                || db.find_setting(&Self::quest_device_number_key(&device.quest_id))?
                    != Some(Self::quest_device_number(space, &device.quest_number)?)
            {
                return Ok(());
            }
            // This setting stops a repeated send. It does not give move permission.
            let key = Self::quest_device_accepted_key(&device.quest_id, peer.device_id)?;
            let value = Self::quest_device_accepted_value(device, peer)?;
            if db.find_setting(&key)?.as_ref() != Some(&value) {
                db.write(LocalWrite::Setting(key, value))?;
            }
            Ok(())
        })
    }

    fn compare_version_vector(&self, space_id: &str, peer: &[u8]) -> Result<bool, String> {
        if self.local_data()?.is_some() {
            return Ok(self.version_vector(space_id)? == Self::read_peer_vector(space_id, peer)?);
        }
        let (version, id, vectors): (u32, String, VersionVectors) =
            serde_json::from_slice(peer).map_err(|e| e.to_string())?;
        if version != Self::SNAPSHOT_VERSION
            || id != space_id
            || !vectors.contains_key("")
            || vectors.iter().any(|(id, vector)| {
                (!id.is_empty() && !Self::is_id(id)) || vector.values().any(|&count| count <= 0)
            })
        {
            return Err("unknown quest vectors format".into());
        }
        let peer = serde_json::to_vec(&(version, id, vectors)).map_err(|e| e.to_string())?;
        Ok(self.version_vector(space_id)? == peer)
    }

    fn compare_peer_vector(&self, space_id: &str, peer: &[u8]) -> Result<Option<bool>, String> {
        let Ok(peer) = Self::read_peer_vector(space_id, peer) else {
            return Ok(None);
        };
        Ok(Some(self.version_vector(space_id)? == peer))
    }

    fn export_peer_updates(
        &self,
        space_id: &str,
        peer: &[u8],
    ) -> Result<(Vec<u8>, Vec<u8>), String> {
        let peer = (!peer.is_empty())
            .then(|| Self::read_peer_vector(space_id, peer))
            .transpose()?;
        self.write_space_data(|db| {
            let db = db.ok_or("The space needs a database.")?;
            let vector = self.peer_vector(space_id, db)?;
            let bytes = if peer.as_ref() == Some(&vector) {
                Vec::new()
            } else {
                self.peer_snapshots(space_id, db)?
            };
            Ok((vector, bytes))
        })
    }

    fn import_peer_updates(
        &self,
        space_id: &str,
        bytes: &[u8],
        peer: &SpacePeer<'_>,
    ) -> Result<Result<(), String>, String> {
        self.merge_peer_updates(space_id, bytes, Some(peer))
    }

    fn export_updates(&self, space_id: &str, peer: &[u8]) -> Result<Vec<u8>, String> {
        if self.local_data()?.is_some() {
            return self
                .export_peer_updates(space_id, peer)
                .map(|(_, bytes)| bytes);
        }
        if !peer.is_empty() && self.compare_version_vector(space_id, peer)? {
            return Ok(Vec::new());
        }
        self.export_snapshot(space_id)
    }

    fn import_updates(&self, space_id: &str, bytes: &[u8]) -> Result<(), String> {
        if bytes.is_empty() {
            return Ok(());
        }
        if self.local_data()?.is_some() {
            return self.merge_peer_updates(space_id, bytes, None)?;
        }
        self.write_space_data(|mut db| {
            self.import_snapshot(space_id, bytes)?;
            let mut snapshots = Self::read_snapshots(bytes)?;
            let bytes = snapshots.remove("").ok_or("space document is absent")?;
            let incoming = Self::read_quest_numbers(&Self::read_full_doc(&bytes)?)?;
            let _lock = self.docs.lock().map_err(|e| e.to_string())?;
            let source = self.source(space_id)?;
            let mut docs = source.docs(true)?;
            let entry = docs.get_mut(space_id).ok_or("space not found")?;
            let before = Self::read_quest_numbers(&entry.0)?;
            let doc = entry.0.fork();
            doc.import(&bytes).map_err(|e| e.to_string())?;
            let space = Self::read_cache(&doc, space_id)?;
            let numbers = Self::read_quest_numbers(&doc)?;
            if let Some(db) = db.as_deref_mut() {
                for (id, number) in &incoming {
                    if db
                        .find_setting(&Self::quest_device_key(id))?
                        .is_some_and(|value| Self::is_quest_number(&value))
                    {
                        return Err("The peer cannot change this local quest.".into());
                    }
                    Self::check_quest_device_number(db, id, space_id, Some(number))?;
                }
                for (id, number) in &before {
                    if numbers.get(id) != Some(number)
                        && db.find_setting(&Self::quest_device_key(id))?.as_deref()
                            == Some(number.as_str())
                    {
                        return Err("The peer cannot change this local quest.".into());
                    }
                }
            }
            snapshots.retain(|id, _| numbers.get(id) == incoming.get(id));
            let ids: BTreeSet<_> = numbers
                .iter()
                .filter(|(id, number)| before.get(*id) != Some(*number))
                .map(|(id, _)| id.as_str())
                .collect();
            if !ids.is_empty() {
                let spaces = if let Some(db) = db {
                    db.list_spaces()?.into_iter().map(|row| row.id).collect()
                } else {
                    self.space_ids()?
                };
                for id in spaces.into_iter().filter(|id| id != space_id) {
                    let other = self.read_space(&id)?.0;
                    if Self::read_quest_numbers(&other)?
                        .keys()
                        .any(|id| ids.contains(id.as_str()))
                    {
                        return Err("quest is still in another space".into());
                    }
                }
            }
            for (id, native) in snapshots {
                self.quests.import_updates(&id, &native, true, None)?;
            }
            if doc.oplog_vv() != entry.0.oplog_vv() {
                let name = match source.write_update(space_id, &doc, &bytes) {
                    Ok(name) => name,
                    Err(error) => {
                        source.set_status(SpaceRead::Unloaded)?;
                        return Err(error);
                    }
                };
                entry.2.insert(name);
                entry.0 = doc;
            }
            entry.1 = space;
            source.set_status(SpaceRead::Ready(entry.1.name.clone()))
        })
    }

    fn export_snapshot(&self, space_id: &str) -> Result<Vec<u8>, String> {
        if self.local_data()?.is_some() {
            return self.export_updates(space_id, &[]);
        }
        if self.selected.is_none() {
            return self.write_space_data(|_| self.source(space_id)?.export_snapshot(space_id));
        }
        let docs = self.docs(true)?;
        let doc = &docs.get(space_id).ok_or("space not found")?.0;
        if doc
            .export_pending_updates()
            .map_err(|e| e.to_string())?
            .is_some()
        {
            return Err("space has pending dependency updates".into());
        }
        let mut snapshots = BTreeMap::from([(
            String::new(),
            doc.export(ExportMode::Snapshot)
                .map_err(|e| e.to_string())?,
        )]);
        for id in Self::read_quest_numbers(doc)?.into_keys() {
            let bytes = self.quests.export_snapshot(&id, None)?;
            snapshots.insert(id, bytes);
        }
        if self.read_space(space_id)?.0.oplog_vv() != doc.oplog_vv() {
            return Err("space changed during export".into());
        }
        serde_json::to_vec(&(
            Self::SNAPSHOT_VERSION,
            snapshots.into_iter().collect::<Vec<_>>(),
        ))
        .map_err(|e| e.to_string())
    }

    fn export_backup_snapshot(
        &self,
        space_id: &str,
        db: &mut dyn DbSession,
    ) -> Result<Vec<u8>, String> {
        let doc = self.read_space_snapshot(space_id, db)?;
        let space = Self::read_cache(&doc, space_id)?;
        let mut snapshots = BTreeMap::new();
        for (id, _, number, _) in db.quest_spaces(Some(space_id))? {
            let bytes = self.quests.export_snapshot(&id, Some(db))?;
            let (native, _) = Self::peer_quest_id(db, space_id, id.clone(), number)?;
            let bytes = if id == native {
                bytes
            } else {
                super::LoroQuestDocDataSource::backup_copy(&bytes, &id, &native)?
            };
            snapshots.insert(id, bytes);
        }
        serde_json::to_vec(&(space, snapshots.into_iter().collect::<Vec<_>>()))
            .map_err(|error| error.to_string())
    }

    fn import_snapshot(
        &self,
        space_id: &str,
        bytes: &[u8],
    ) -> Result<(Space, Vec<Quest>, Vec<QuestOccurrence>), String> {
        let mut snapshots = Self::read_snapshots(bytes)?;
        let doc = Self::read_full_doc(&snapshots.remove("").ok_or("space document is absent")?)?;
        let space = Self::read_cache(&doc, space_id)?;
        let ids = Self::read_quest_numbers(&doc)?;
        if ids.len() != snapshots.len() {
            return Err("quest snapshots membership does not match".into());
        }
        let mut quests = Vec::new();
        let mut days = Vec::new();
        for id in ids.into_keys() {
            let doc = Self::read_full_doc(snapshots.get(&id).ok_or("quest document is absent")?)?;
            let (quest, marks) = super::LoroQuestDocDataSource::read_contents(&doc, &id, space_id)?;
            quests.push(quest);
            days.extend(marks);
        }
        Ok((space, quests, days))
    }

    fn compare_update_files(&self) -> Result<Vec<String>, String> {
        let mut changed = Vec::new();
        let ids = match &self.selected {
            Some(id) => BTreeSet::from([id.clone()]),
            None => self.space_ids()?,
        };
        for id in ids {
            let vector = self.version_vector(&id)?;
            let mut vectors = self.vectors.lock().map_err(|e| e.to_string())?;
            if vectors.get(&id) != Some(&vector) {
                changed.push(id.clone());
                vectors.insert(id, vector);
            }
        }
        Ok(changed)
    }

    fn export_snapshot_file(&self, space_id: &str) -> Result<(), String> {
        if let Some(db) = self.local_data()? {
            return db.read(|db| self.read_space_snapshot(space_id, db).map(|_| ()));
        }
        if self.selected.is_none() {
            return self
                .write_space_data(|_| self.source(space_id)?.export_snapshot_file(space_id));
        }
        let mut docs = self.docs(true)?;
        self.write_snapshot(space_id, docs.get_mut(space_id).ok_or("space not found")?)
    }

    fn space_history(
        &self,
        space_id: &str,
        quest_id: &str,
        field: &str,
    ) -> Result<Vec<Quest>, String> {
        if let Some(db) = self.local_data()? {
            return db.read(|db| {
                self.check_quest_space(Some(db), space_id, quest_id)?;
                self.quests
                    .list_history(quest_id, space_id, field, Some(db))
            });
        }
        let before = self.version_vector(space_id)?;
        if !self
            .list_quests(space_id)?
            .iter()
            .any(|quest| quest.id == quest_id)
        {
            return Err("quest is outside the requested scope".into());
        }
        let history = self.quests.list_history(quest_id, space_id, field, None)?;
        if self.version_vector(space_id)? != before {
            return Err("space changed during read".into());
        }
        Ok(history)
    }

    fn list_history(&self, quest_id: &str, field: &str) -> Result<Vec<Quest>, String> {
        match self.get_quest(quest_id)? {
            Some(quest) => self.space_history(&quest.space_id, quest_id, field),
            None => Ok(Vec::new()),
        }
    }
}
