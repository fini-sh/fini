use std::collections::{BTreeMap, BTreeSet};
use std::fs;
#[cfg(unix)]
use std::fs::File;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};

use loro::{
    Container, ContainerType, ExportMode, LoroDoc, LoroMap, LoroText, LoroValue, ValueOrContainer,
};

use super::db_data_source::QuestMove;
use super::quest_doc_data_source::QuestEdit;
use super::space_doc_data_source::{QuestDevice, SpacePeer};
use super::{DbDataSource, DbSession, LocalWrite, SpaceDocDataSource, SpaceLoadState, SpaceStatus};
use crate::models::quest::{energy_name, parse_energy_name, parse_priority_name, priority_name};
use crate::models::{ChannelKind, Quest, QuestOccurrence, Space};

type VersionVectors = BTreeMap<String, BTreeMap<u64, i32>>;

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
    loaded: AtomicBool,
    revision: AtomicU64,
    error: Mutex<Option<String>>,
    closed: Arc<AtomicBool>,
    docs: Mutex<BTreeMap<String, (LoroDoc, Space, BTreeSet<PathBuf>, Option<Vec<u8>>)>>,
    needs_reload: AtomicBool,
}

impl LoroSpaceDocDataSource {
    const FORMAT: &'static str = "space-quest-2";
    const SNAPSHOT_VERSION: u32 = 1;
    pub fn new(data_dir: &Path) -> Result<Self, String> {
        Ok(Self {
            root: data_dir.join("spaces"),
            quests: Arc::new(super::LoroQuestDocDataSource::new(data_dir)),
            vectors: Mutex::new(BTreeMap::new()),
            selected: None,
            sources: Mutex::new(BTreeMap::new()),
            released_sources: Mutex::new(Vec::new()),
            local_data: Mutex::new(None),
            loaded: AtomicBool::new(false),
            revision: AtomicU64::new(0),
            error: Mutex::new(None),
            closed: Arc::new(AtomicBool::new(false)),
            docs: Mutex::new(BTreeMap::new()),
            needs_reload: AtomicBool::new(false),
        })
    }

    fn source(&self, id: &str) -> Result<Arc<Self>, String> {
        if self.closed.load(Ordering::Acquire) {
            return Err("space source is closed".into());
        }
        self.space_path(id)?;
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
                    loaded: AtomicBool::new(false),
                    revision: AtomicU64::new(0),
                    error: Mutex::new(None),
                    closed: self.closed.clone(),
                    docs: Mutex::new(BTreeMap::new()),
                    needs_reload: AtomicBool::new(false),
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
        if let Some(error) = self.error.lock().map_err(|e| e.to_string())?.clone() {
            return Err(error);
        }
        if !self.loaded.load(Ordering::Acquire) || self.needs_reload.load(Ordering::Acquire) {
            docs.clear();
            if let Err(error) = self.read_docs(&mut docs) {
                *self.error.lock().map_err(|e| e.to_string())? = Some(error.clone());
                self.revision.fetch_add(1, Ordering::Release);
                return Err(error);
            }
            self.loaded.store(true, Ordering::Release);
            self.needs_reload.store(false, Ordering::Release);
            self.revision.fetch_add(1, Ordering::Release);
        }
        Ok(docs)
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
        space: &str,
        quest: Option<&str>,
        deletes_space: bool,
        work: impl FnOnce(Option<&mut dyn DbSession>) -> Result<T, String>,
    ) -> Result<T, String> {
        let Some(db) = self.local_data()? else {
            return work(None);
        };
        db.write_transaction(|db| {
            Self::check_space_data(db, space, quest, deletes_space)?;
            work(Some(db))
        })
    }

    fn check_space_data(
        db: &mut dyn DbSession,
        space: &str,
        quest: Option<&str>,
        deletes_space: bool,
    ) -> Result<(), String> {
        for row in db.list_quest_moves()? {
            let same_space = row.source_space_id == space || row.destination_space_id == space;
            if (row.confirmed && (same_space || quest == Some(row.quest_id.as_str())))
                || (deletes_space && same_space)
            {
                return Err("The quest move prevents this operation.".into());
            }
        }
        Ok(())
    }

    fn read_move_doc(&self, space: &str) -> Result<LoroDoc, String> {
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

    // The local value is the quest number before the first share. After the
    // first share the value is the device ID and public key. A snapshot alone does not set it.
    fn quest_device_key(id: &str) -> String {
        format!("quest.device.{id}")
    }

    fn quest_device_number_key(id: &str) -> String {
        format!("quest.device-number.{id}")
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
        if !Self::is_id(id)
            || !Self::is_quest_number(&device.quest_number)
            || Self::read_quest_numbers(&self.read_move_doc(space)?)?.get(id)
                != Some(&device.quest_number)
        {
            return Ok(false);
        }
        for row in db.list_spaces()?.into_iter().filter(|row| &row.id != space) {
            if Self::read_quest_numbers(&self.read_move_doc(&row.id)?)?.contains_key(id) {
                return Ok(false);
            }
        }
        self.quests.get(id, space)?;
        Ok(true)
    }

    fn write_quest_data(&self, space: &str, quest: &Quest, local: bool) -> Result<(), String> {
        if quest.space_id != space || !Self::is_id(&quest.id) {
            return Err("The quest ID or space does not match.".into());
        }
        self.write_space_data(space, Some(&quest.id), false, |mut db| {
            let _lock = self.docs.lock().map_err(|e| e.to_string())?;
            let key = Self::quest_device_key(&quest.id);
            if let Some(db) = db.as_deref_mut() {
                if local && db.find_setting(&key)?.is_some() {
                    return Err("Fini already has this quest.".into());
                }
                for row in db.list_spaces()?.into_iter().filter(|row| row.id != space) {
                    if Self::read_quest_numbers(&self.read_space(&row.id)?.0)?
                        .contains_key(&quest.id)
                    {
                        return Err("The quest is in a different space.".into());
                    }
                }
            }
            let number = uuid::Uuid::new_v4().to_string();
            self.source(space)?.update_doc(space, |doc| {
                let numbers = Self::read_quest_numbers(doc)?;
                if let Some(db) = db.as_deref_mut() {
                    Self::check_quest_device_number(
                        db,
                        &quest.id,
                        space,
                        numbers.get(&quest.id).map(String::as_str),
                    )?;
                }
                if local {
                    if doc.get_map("quests").get(&quest.id).is_some() {
                        return Err("Fini already has this quest.".into());
                    }
                    self.quests.create(quest)?;
                } else {
                    if numbers.contains_key(&quest.id)
                        && quest.moved_to.is_none()
                        && self.quests.get(&quest.id, space)?.moved_to.is_some()
                    {
                        return Err("Fini cannot restore a moved quest.".into());
                    }
                    self.quests.write(quest)?;
                }
                if !numbers.contains_key(&quest.id) {
                    doc.get_map("quests")
                        .insert(&quest.id, number.as_str())
                        .map_err(|error| error.to_string())?;
                }
                Ok(())
            })?;
            if let Some(db) = db.filter(|_| local) {
                db.write(LocalWrite::Setting(key, number))?;
            }
            Ok(())
        })
    }

    fn complete_quest_move(&self, row: &QuestMove, db: &mut dyn DbSession) -> Result<(), String> {
        let id = &row.quest_id;
        let source = &row.source_space_id;
        let destination = &row.destination_space_id;
        if !Self::is_id(id)
            || source == destination
            || row.source_number == row.destination_number
            || !Self::is_quest_number(&row.source_number)
            || !Self::is_quest_number(&row.destination_number)
        {
            return Err("The quest move has invalid data.".into());
        }
        let key = Self::quest_device_key(id);
        if !row.confirmed
            || db
                .find_setting(&Self::quest_device_number_key(id))?
                .is_some()
            || db.find_setting(&key)?.as_deref() != Some(row.source_number.as_str())
        {
            return Err("The quest move does not have local permission.".into());
        }
        self.quests.get(id, source)?;
        let source_doc = self.read_move_doc(source)?;
        let destination_doc = self.read_move_doc(destination)?;
        let source_numbers = Self::read_quest_numbers(&source_doc)?;
        let destination_numbers = Self::read_quest_numbers(&destination_doc)?;
        let source_removed = matches!(
            source_doc.get_map("quests").get(id),
            Some(ValueOrContainer::Value(LoroValue::Bool(false)))
        );
        let destination_added = destination_numbers.get(id) == Some(&row.destination_number);
        if (!source_removed && source_numbers.get(id) != Some(&row.source_number))
            || (source_removed && !destination_added)
            || (!destination_added && destination_numbers.contains_key(id))
        {
            return Err("The quest space does not match the recorded move.".into());
        }
        for space in db.list_spaces()? {
            if &space.id != source
                && &space.id != destination
                && Self::read_quest_numbers(&self.read_move_doc(&space.id)?)?.contains_key(id)
            {
                return Err("The quest is in a different space.".into());
            }
        }
        if !destination_added {
            self.source(destination)?.update_doc(destination, |doc| {
                doc.get_map("quests")
                    .insert(id, row.destination_number.as_str())
                    .map_err(|error| error.to_string())
            })?;
        }
        Self::sync_directory(&self.space_path(destination)?.join("updates"))?;
        if !source_removed {
            self.source(source)?.update_doc(source, |doc| {
                doc.get_map("quests")
                    .insert(id, false)
                    .map_err(|error| error.to_string())
            })?;
        }
        Self::sync_directory(&self.space_path(source)?.join("updates"))?;
        if !row.updates.is_empty() {
            self.quests.import_updates(id, &row.updates)?;
            self.quests.sync_updates(id)?;
        }
        db.write(LocalWrite::MoveQuest {
            source_id: id.clone(),
            quest_id: id.clone(),
            space_id: destination.clone(),
        })?;
        db.write(LocalWrite::Setting(key, row.destination_number.clone()))?;
        db.write(LocalWrite::RemoveQuestMove(row.clone()))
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
        let mut next = BTreeMap::new();
        if let Some(id) = &self.selected {
            next.insert(
                id.clone(),
                self.read_space(id)
                    .map_err(|error| format!("space {id}: {error}"))?,
            );
        } else {
            for id in self.space_ids()? {
                let source = self.source(&id)?;
                let loaded = source.docs()?;
                next.insert(
                    id.clone(),
                    loaded.get(&id).ok_or("space cache is absent")?.clone(),
                );
            }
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
        self.needs_reload.store(true, Ordering::Release);
        let mut docs = self.docs()?;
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
            *self.error.lock().map_err(|e| e.to_string())? = Some(error.clone());
            docs.remove(id);
            self.needs_reload.store(true, Ordering::Release);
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
            let _docs = source
                .docs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }
    fn compare_space_files(&self, id: &str) -> Result<(), String> {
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
        if self.closed.load(Ordering::Acquire) {
            return Ok(SpaceStatus {
                id: id.into(),
                name: None,
                state: SpaceLoadState::Failed,
                error: Some("space source is closed".into()),
            });
        }
        let source = match self.source(id) {
            Ok(source) => source,
            Err(error) => {
                return Ok(SpaceStatus {
                    id: id.into(),
                    name: None,
                    state: SpaceLoadState::Failed,
                    error: Some(error),
                })
            }
        };
        let mut status = SpaceStatus {
            id: id.into(),
            name: None,
            state: SpaceLoadState::Unloaded,
            error: None,
        };
        match source.docs.try_lock() {
            Err(TryLockError::WouldBlock) => status.state = SpaceLoadState::Loading,
            Err(TryLockError::Poisoned(error)) => {
                status.state = SpaceLoadState::Failed;
                status.error = Some(error.to_string());
            }
            Ok(docs) => {
                if let Some(error) = source.error.lock().map_err(|e| e.to_string())?.clone() {
                    status.state = SpaceLoadState::Failed;
                    status.error = Some(error);
                } else if source.needs_reload.load(Ordering::Acquire) {
                    status.state = SpaceLoadState::Unloaded;
                } else if let Some(entry) = docs.get(id) {
                    status.state = SpaceLoadState::Ready;
                    status.name = Some(entry.1.name.clone());
                }
            }
        }
        Ok(status)
    }

    fn space(&self, id: &str) -> Result<Space, String> {
        let source = self.source(id)?;
        let docs = source.docs()?;
        docs.get(id)
            .map(|entry| entry.1.clone())
            .ok_or_else(|| format!("space not found: {id}"))
    }

    /// Read the stored space doc into its cache; return immediately for a valid cache.
    /// An explicit call can read again after failure. It does not reset data or start services.
    fn start_space(&self, id: &str) -> Result<(), String> {
        let source = self.source(id)?;
        let revision = source.revision.load(Ordering::Acquire);
        let mut docs = source.docs.lock().map_err(|e| e.to_string())?;
        if self.closed.load(Ordering::Acquire) {
            return Err("space source is closed".into());
        }
        if source.revision.load(Ordering::Acquire) != revision {
            if let Some(error) = source.error.lock().map_err(|e| e.to_string())?.clone() {
                return Err(error);
            }
        }
        if source.error.lock().map_err(|e| e.to_string())?.is_none()
            && source.loaded.load(Ordering::Acquire)
            && !source.needs_reload.load(Ordering::Acquire)
            && docs.contains_key(id)
        {
            return Ok(());
        }
        docs.clear();
        let result = match source.read_docs(&mut docs) {
            Ok(()) => {
                *source.error.lock().map_err(|e| e.to_string())? = None;
                source.loaded.store(true, Ordering::Release);
                source.needs_reload.store(false, Ordering::Release);
                Ok(())
            }
            Err(error) => {
                *source.error.lock().map_err(|e| e.to_string())? = Some(error.clone());
                Err(error)
            }
        };
        source.revision.fetch_add(1, Ordering::Release);
        result
    }

    fn list_spaces(&self) -> Result<Vec<Space>, String> {
        Ok(self.docs()?.values().map(|e| e.1.clone()).collect())
    }

    fn list_quests(&self, space_id: &str) -> Result<Vec<Quest>, String> {
        if self.selected.is_none() {
            return self.source(space_id)?.list_quests(space_id);
        }
        self.needs_reload.store(true, Ordering::Release);
        let docs = self.docs()?;
        let entry = docs.get(space_id).ok_or("space not found")?;
        let quests = Self::read_quest_numbers(&entry.0)?
            .keys()
            .map(|id| self.quests.get(id, space_id))
            .collect::<Result<Vec<_>, _>>()?;
        if self.read_space(space_id)?.0.oplog_vv() != entry.0.oplog_vv() {
            return Err("space changed during read".into());
        }
        Ok(quests)
    }

    fn list_occurrences(&self, space_id: &str) -> Result<Vec<QuestOccurrence>, String> {
        if self.selected.is_none() {
            let db = self.local_data()?;
            let check = || {
                if let Some(db) = &db {
                    db.read(|db| Self::check_space_data(db, space_id, None, false))?;
                }
                Ok::<(), String>(())
            };
            check()?;
            let result = self.source(space_id)?.list_occurrences(space_id)?;
            check()?;
            return Ok(result);
        }
        let before = self.version_vector(space_id)?;
        let mut result = Vec::new();
        for quest in self.list_quests(space_id)? {
            result.extend(self.quests.occurrences(&quest.id)?);
        }
        if self.version_vector(space_id)? != before {
            return Err("space changed during read".into());
        }
        Ok(result)
    }

    fn get_quest(&self, id: &str) -> Result<Option<Quest>, String> {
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

    fn create_space(&self, space: &Space) -> Result<(), String> {
        if self.selected.is_none() {
            return self.write_space_data(&space.id, None, false, |_| {
                self.source(&space.id)?.create_space(space)
            });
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
            let doc = LoroDoc::new();
            doc.get_map("meta")
                .insert("id", space.id.as_str())
                .map_err(|e| e.to_string())?;
            doc.get_map("meta")
                .insert("format", Self::FORMAT)
                .map_err(|e| e.to_string())?;
            doc.get_map("meta")
                .insert("name", space.name.as_str())
                .map_err(|e| e.to_string())?;
            doc.get_map("meta")
                .insert("created_at", space.created_at.as_str())
                .map_err(|e| e.to_string())?;
            doc.commit();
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
        if result.is_err() {
            self.needs_reload.store(true, Ordering::Release);
        } else {
            self.loaded.store(true, Ordering::Release);
            *self.error.lock().map_err(|e| e.to_string())? = None;
        }
        result
    }

    fn update_space(&self, space: &Space) -> Result<(), String> {
        if self.selected.is_none() {
            return self.write_space_data(&space.id, None, false, |_| {
                self.source(&space.id)?.update_space(space)
            });
        }
        self.update_doc(&space.id, |doc| {
            doc.get_map("meta")
                .insert("name", space.name.as_str())
                .map_err(|e| e.to_string())?;
            doc.get_map("meta")
                .insert("created_at", space.created_at.as_str())
                .map_err(|e| e.to_string())
        })
    }

    fn delete_space(&self, space_id: &str) -> Result<(), String> {
        if self.selected.is_none() {
            return self.write_space_data(space_id, None, true, |_| {
                self.source(space_id)?.delete_space(space_id)?;
                self.sources
                    .lock()
                    .map_err(|e| e.to_string())?
                    .remove(space_id);
                Ok(())
            });
        }
        let mut docs = self.docs()?;
        if let Some(entry) = docs.get(space_id) {
            Self::read_cache(&entry.0, space_id)?;
        }
        let path = self.space_path(space_id)?;
        if path.exists() && !docs.contains_key(space_id) {
            return Err(format!("cannot delete unreadable space: {space_id}"));
        }
        match fs::remove_dir_all(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                self.needs_reload.store(true, Ordering::Release);
                return Err(e.to_string());
            }
        }
        if self.root.exists() {
            if let Err(error) = Self::sync_directory(&self.root) {
                self.needs_reload.store(true, Ordering::Release);
                return Err(error);
            }
        }
        docs.remove(space_id);
        Ok(())
    }

    fn create_quest(&self, space_id: &str, quest: &Quest) -> Result<(), String> {
        self.write_quest_data(space_id, quest, true)
    }

    fn write_quest(&self, space_id: &str, quest: &Quest) -> Result<(), String> {
        self.write_quest_data(space_id, quest, false)
    }

    fn update_quest(&self, space_id: &str, quest: &Quest) -> Result<(), String> {
        self.write_space_data(space_id, Some(&quest.id), false, |_| {
            let _lock = self.docs.lock().map_err(|e| e.to_string())?;
            let doc = self.read_space(space_id)?.0;
            if quest.space_id != space_id
                || !Self::read_quest_numbers(&doc)?.contains_key(&quest.id)
            {
                return Err("quest is outside the requested scope".into());
            }
            self.quests.write(quest)
        })
    }

    fn write_quest_edit(
        &self,
        space: &str,
        id: &str,
        edit: &mut QuestEdit<'_>,
    ) -> Result<(), String> {
        self.write_space_data(space, Some(id), false, |_| {
            let _lock = self.docs.lock().map_err(|e| e.to_string())?;
            if !Self::read_quest_numbers(&self.read_space(space)?.0)?.contains_key(id) {
                return Err("The quest space changed. Read the quest and try again.".into());
            }
            let (updates, _) = self.quests.quest_edit(id, space, edit)?;
            if !updates.is_empty() {
                self.quests.import_updates(id, &updates)?;
            }
            Ok(())
        })
    }

    fn delete_quest(&self, space_id: &str, quest_id: &str) -> Result<(), String> {
        if self.selected.is_none() {
            return self.write_space_data(space_id, Some(quest_id), false, |_| {
                let _lock = self.docs.lock().map_err(|e| e.to_string())?;
                self.source(space_id)?.delete_quest(space_id, quest_id)
            });
        }
        if !Self::is_id(quest_id) {
            return Err("quest id does not match the format".into());
        }
        self.update_doc(space_id, |doc| {
            doc.get_map("quests")
                .insert(quest_id, false)
                .map_err(|e| e.to_string())
        })
    }

    fn record_quest_move_with_edit(
        &self,
        quest_id: &str,
        source: &str,
        destination: &str,
        edit: Option<&mut QuestEdit<'_>>,
    ) -> Result<bool, String> {
        let db = self
            .local_data()?
            .ok_or("The quest move requires a database.")?;
        let confirmed = db.write_transaction(|db| {
            let spaces = db.list_spaces()?;
            if source == destination
                || [source, destination]
                    .iter()
                    .any(|id| !spaces.iter().any(|row| row.id == *id))
            {
                return Err("A space for the quest move is missing.".into());
            }
            let source_number = Self::read_quest_numbers(&self.read_move_doc(source)?)?
                .remove(quest_id)
                .ok_or("The quest is not in the source space.")?;
            if self.quests.get(quest_id, source)?.deleted_at.is_some() {
                return Err("The quest is deleted.".into());
            }
            for space in spaces.iter().filter(|row| row.id != source) {
                if Self::read_quest_numbers(&self.read_move_doc(&space.id)?)?.contains_key(quest_id)
                {
                    return Err("The quest is in a different space.".into());
                }
            }
            let row = if let Some(row) = db
                .list_quest_moves()?
                .into_iter()
                .find(|row| row.quest_id == quest_id)
            {
                if row.confirmed
                    || row.source_space_id != source
                    || row.source_number != source_number
                    || row.destination_space_id != destination
                {
                    return Err("Fini already has a different quest move for this quest.".into());
                }
                row
            } else {
                let row = QuestMove {
                    quest_id: quest_id.into(),
                    source_space_id: source.into(),
                    source_number,
                    destination_space_id: destination.into(),
                    destination_number: uuid::Uuid::new_v4().to_string(),
                    confirmed: false,
                    updates: Vec::new(),
                    focus_history: None,
                };
                db.write(LocalWrite::RecordQuestMove(row.clone()))?;
                row
            };
            let local = db
                .find_setting(&Self::quest_device_number_key(quest_id))?
                .is_none()
                && db
                    .find_setting(&Self::quest_device_key(quest_id))?
                    .as_deref()
                    == Some(row.source_number.as_str());
            let active = db.list_mappings()?.iter().any(|mapping| {
                mapping.end_of_sync_at.is_none()
                    && (mapping.space_id == source || mapping.space_id == destination)
            });
            if !local || active {
                return Ok(None);
            }
            let (updates, focus_history) = edit
                .map(|edit| self.quests.quest_edit(quest_id, source, edit))
                .transpose()?
                .unwrap_or_default();
            let row = QuestMove {
                updates,
                focus_history,
                ..row
            };
            db.write(LocalWrite::UpdateQuestMove(row.clone()))?;
            Ok(Some(QuestMove {
                confirmed: true,
                ..row
            }))
        })?;
        let Some(row) = confirmed else {
            return Ok(false);
        };
        // Commit the decision and the quest updates before the first document write.
        db.write_transaction(|db| {
            if let Some(current) = db
                .list_quest_moves()?
                .into_iter()
                .find(|r| r.quest_id == quest_id)
            {
                if current != row {
                    return Err("The quest move does not match.".into());
                }
                self.complete_quest_move(&row, db)?;
            }
            Ok(true)
        })
    }

    fn complete_quest_moves(&self) -> Result<(), String> {
        let db = self
            .local_data()?
            .ok_or("The quest move requires a database.")?;
        while db.write_transaction(|db| {
            let Some(row) = db.list_quest_moves()?.into_iter().find(|row| row.confirmed) else {
                return Ok(false);
            };
            self.complete_quest_move(&row, db)?;
            Ok(true)
        })? {}
        Ok(())
    }

    fn list_quest_moves(&self, space: &str, local_key: &str) -> Result<Vec<QuestMove>, String> {
        let db = self
            .local_data()?
            .ok_or("The quest move requires a database.")?;
        db.read(|db| {
            let Some(device_id) = db.find_setting("device.id")? else {
                return Ok(Vec::new());
            };
            let owner = format!("{device_id}/{local_key}");
            let mut moves = Vec::new();
            for row in db
                .list_quest_moves()?
                .into_iter()
                .filter(|row| !row.confirmed && row.destination_space_id == space)
            {
                if db
                    .find_setting(&Self::quest_device_key(&row.quest_id))?
                    .as_deref()
                    != Some(owner.as_str())
                    || db.find_setting(&Self::quest_device_number_key(&row.quest_id))?
                        != Some(Self::quest_device_number(
                            &row.source_space_id,
                            &row.source_number,
                        )?)
                    || !Self::is_quest_number(&row.destination_number)
                    || Self::read_quest_numbers(&self.read_move_doc(&row.source_space_id)?)?
                        .get(&row.quest_id)
                        != Some(&row.source_number)
                    || self
                        .quests
                        .get(&row.quest_id, &row.source_space_id)?
                        .deleted_at
                        .is_some()
                {
                    continue;
                }
                moves.push(row);
            }
            Ok(moves)
        })
    }

    fn write_occurrence(&self, space_id: &str, day: &QuestOccurrence) -> Result<(), String> {
        self.write_space_data(space_id, Some(&day.quest_id), false, |_| {
            let _lock = self.docs.lock().map_err(|e| e.to_string())?;
            if !Self::read_quest_numbers(&self.read_space(space_id)?.0)?.contains_key(&day.quest_id)
            {
                return Err("occurrence quest not found".into());
            }
            self.quests.write_occurrence(day)
        })
    }

    fn delete_occurrence(&self, space_id: &str, quest_id: &str, day: &str) -> Result<(), String> {
        self.write_space_data(space_id, Some(quest_id), false, |_| {
            let _lock = self.docs.lock().map_err(|e| e.to_string())?;
            if !Self::read_quest_numbers(&self.read_space(space_id)?.0)?.contains_key(quest_id) {
                return Err("occurrence quest not found".into());
            }
            self.quests.delete_occurrence(quest_id, day)
        })
    }

    fn version_vector(&self, space_id: &str) -> Result<Vec<u8>, String> {
        if self.selected.is_none() {
            return self.write_space_data(space_id, None, false, |_| {
                self.source(space_id)?.version_vector(space_id)
            });
        }
        self.needs_reload.store(true, Ordering::Release);
        let docs = self.docs()?;
        let doc = &docs.get(space_id).ok_or("space not found")?.0;
        let mut vectors = BTreeMap::from([(
            String::new(),
            doc.oplog_vv()
                .iter()
                .map(|(&id, &count)| (id, count))
                .collect(),
        )]);
        for id in Self::read_quest_numbers(doc)?.into_keys() {
            let vector = self.quests.version_vector(&id)?;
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
        self.write_space_data(space, None, false, |db| {
            let db = db.ok_or("The space needs a database.")?;
            if !Self::space_peer_is_active(db, space, &peer)?
                || self.source(space)?.version_vector(space)? != vector
            {
                return Ok(false);
            }
            for (id, number) in Self::read_quest_numbers(&self.read_move_doc(space)?)? {
                Self::check_quest_device_number(db, &id, space, Some(&number))?;
                let key = Self::quest_device_key(&id);
                let number_key = Self::quest_device_number_key(&id);
                if db.find_setting(&key)?.as_deref() == Some(number.as_str())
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
                }
            }
            Ok(true)
        })
    }

    fn list_quest_devices(
        &self,
        space: &str,
        peer: &SpacePeer<'_>,
    ) -> Result<Vec<QuestDevice>, String> {
        self.write_space_data(space, None, false, |db| {
            let db = db.ok_or("The space needs a database.")?;
            let Some(device_id) = db.find_setting("device.id")?.filter(|id| Self::is_id(id)) else {
                return Ok(Vec::new());
            };
            if !Self::space_peer_is_active(db, space, peer)? {
                return Ok(Vec::new());
            }
            let owner = format!("{device_id}/{}", peer.local_key);
            let mut devices = Vec::new();
            for (id, number) in Self::read_quest_numbers(&self.read_move_doc(space)?)? {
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
        self.write_space_data(space, Some(&device.quest_id), false, |db| {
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
                    self.quests.sync_updates(&device.quest_id)?;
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
        self.write_space_data(space, Some(&device.quest_id), false, |db| {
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

    fn export_updates(&self, space_id: &str, peer: &[u8]) -> Result<Vec<u8>, String> {
        if !peer.is_empty() && self.compare_version_vector(space_id, peer)? {
            return Ok(Vec::new());
        }
        self.export_snapshot(space_id)
    }

    fn import_updates(&self, space_id: &str, bytes: &[u8]) -> Result<(), String> {
        if bytes.is_empty() {
            return Ok(());
        }
        self.write_space_data(space_id, None, false, |mut db| {
            self.import_snapshot(space_id, bytes)?;
            let mut snapshots = Self::read_snapshots(bytes)?;
            let bytes = snapshots.remove("").ok_or("space document is absent")?;
            let incoming = Self::read_quest_numbers(&Self::read_full_doc(&bytes)?)?;
            if let Some(db) = db.as_deref_mut() {
                if db
                    .list_quest_moves()?
                    .iter()
                    .any(|row| row.confirmed && incoming.contains_key(&row.quest_id))
                {
                    return Err("The quest move prevents this operation.".into());
                }
            }
            let _lock = self.docs.lock().map_err(|e| e.to_string())?;
            let source = self.source(space_id)?;
            source.needs_reload.store(true, Ordering::Release);
            let mut docs = source.docs()?;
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
                self.quests.import_updates(&id, &native)?;
            }
            if doc.oplog_vv() != entry.0.oplog_vv() {
                source.needs_reload.store(true, Ordering::Release);
                let name = source.write_update(space_id, &doc, &bytes)?;
                entry.2.insert(name);
                entry.0 = doc;
                source.needs_reload.store(false, Ordering::Release);
            }
            entry.1 = space;
            Ok(())
        })
    }

    fn export_snapshot(&self, space_id: &str) -> Result<Vec<u8>, String> {
        if self.selected.is_none() {
            return self.write_space_data(space_id, None, false, |_| {
                self.source(space_id)?.export_snapshot(space_id)
            });
        }
        self.needs_reload.store(true, Ordering::Release);
        let docs = self.docs()?;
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
            let bytes = self.quests.export_snapshot(&id)?;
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
        if self.selected.is_none() {
            return self.write_space_data(space_id, None, false, |_| {
                self.source(space_id)?.export_snapshot_file(space_id)
            });
        }
        self.needs_reload.store(true, Ordering::Release);
        let mut docs = self.docs()?;
        self.write_snapshot(space_id, docs.get_mut(space_id).ok_or("space not found")?)
    }

    fn space_history(
        &self,
        space_id: &str,
        quest_id: &str,
        field: &str,
    ) -> Result<Vec<Quest>, String> {
        let before = self.version_vector(space_id)?;
        if !self
            .list_quests(space_id)?
            .iter()
            .any(|quest| quest.id == quest_id)
        {
            return Err("quest is outside the requested scope".into());
        }
        let history = self.quests.list_history(quest_id, space_id, field)?;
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
