use super::quest_doc_data_source::QuestEdit;
use super::{DbSession, LocalWrite, LoroSpaceDocDataSource, QuestDocDataSource};
use crate::models::{Quest, QuestOccurrence};
use loro::{ExportMode, Frontiers, LoroDoc, ID};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::Mutex,
};

/// Each operation reads one document and releases it when the operation ends.
/// Reads build quest values from the stored updates.
pub struct LoroQuestDocDataSource {
    root: PathBuf,
    lock: Mutex<()>,
    closed: std::sync::atomic::AtomicBool,
}

impl LoroQuestDocDataSource {
    const FORMAT: &'static str = "quest-1";
    pub fn new(data: &Path) -> Self {
        Self {
            root: data.join("quests"),
            lock: Mutex::new(()),
            closed: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn path(&self, id: &str) -> Result<PathBuf, String> {
        if !LoroSpaceDocDataSource::is_id(id) {
            return Err("invalid quest id".into());
        }
        let path = self.root.join(id);
        if path
            .symlink_metadata()
            .is_ok_and(|m| m.file_type().is_symlink())
        {
            return Err("quest folder is a symbolic link".into());
        }
        Ok(path)
    }

    fn read(&self, id: &str, db: Option<&mut dyn DbSession>) -> Result<LoroDoc, String> {
        self.open(id, db)?
            .ok_or_else(|| format!("quest document is absent: {id}"))
    }

    fn open(&self, id: &str, db: Option<&mut dyn DbSession>) -> Result<Option<LoroDoc>, String> {
        let mut db = db;
        let native = Self::native_id(id, &mut db)?;
        self.open_with_id(id, &native, db)
    }

    fn native_id(id: &str, db: &mut Option<&mut dyn DbSession>) -> Result<String, String> {
        Ok(match db {
            Some(db) => db
                .quest_copy(id)?
                .map_or_else(|| id.into(), |copy| copy.quest_id),
            None => id.into(),
        })
    }

    fn open_with_id(
        &self,
        id: &str,
        native: &str,
        db: Option<&mut dyn DbSession>,
    ) -> Result<Option<LoroDoc>, String> {
        if self.closed.load(std::sync::atomic::Ordering::Acquire) {
            return Err("quest source is closed".into());
        }
        let doc = LoroDoc::new();
        if let Some(db) = db {
            if let Some(bytes) = db.quest_snapshot(id)? {
                doc.import(&bytes).map_err(|e| e.to_string())?;
                Self::read_contents(&doc, native, "")?;
                return Ok(Some(doc));
            }
        }
        let path = self.path(id)?;
        if !path.exists() {
            return Ok(None);
        }
        if !path.is_dir() {
            return Err(format!("quest document is absent: {id}"));
        }
        let names = LoroSpaceDocDataSource::update_names(&path)?;
        if names.is_empty() {
            return Err("quest document has no native updates".into());
        }
        let bytes = names
            .iter()
            .map(fs::read)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        doc.import_batch(&bytes).map_err(|e| e.to_string())?;
        Self::read_contents(&doc, native, "")?;
        Ok(Some(doc))
    }

    pub(crate) fn read_copy(
        &self,
        id: &str,
        native: &str,
        space: &str,
    ) -> Result<(Quest, Vec<QuestOccurrence>), String> {
        let doc = self
            .open_with_id(id, native, None)?
            .ok_or("The quest document is absent.")?;
        Self::read_local_contents(&doc, id, space)
    }

    pub(crate) fn create_copy(
        &self,
        quest: &Quest,
        native: &str,
        days: &[QuestOccurrence],
    ) -> Result<(), String> {
        let doc = Self::copy_doc(quest, native, days)?;
        self.save(&quest.id, &doc, &loro::VersionVector::default(), None)
    }

    pub(super) fn backup_copy(bytes: &[u8], local: &str, native: &str) -> Result<Vec<u8>, String> {
        let doc = LoroSpaceDocDataSource::read_full_doc(bytes)?;
        let (quest, days) = Self::read_contents(&doc, native, "")?;
        Self::copy_doc(&quest, local, &days)?
            .export(ExportMode::Snapshot)
            .map_err(|error| error.to_string())
    }

    fn copy_doc(quest: &Quest, native: &str, days: &[QuestOccurrence]) -> Result<LoroDoc, String> {
        let doc = Self::new_doc(native)?;
        LoroSpaceDocDataSource::write_quest(&doc.get_map("quest"), quest)?;
        for day in days {
            Self::write_day(&doc, day)?;
        }
        Self::read_contents(&doc, native, "")?;
        doc.commit();
        Ok(doc)
    }

    fn new_doc(id: &str) -> Result<LoroDoc, String> {
        let doc = LoroDoc::new();
        let meta = doc.get_map("meta");
        meta.insert("id", id).map_err(|error| error.to_string())?;
        meta.insert("format", Self::FORMAT)
            .map_err(|error| error.to_string())?;
        Ok(doc)
    }

    fn read_local_contents(
        doc: &LoroDoc,
        id: &str,
        space: &str,
    ) -> Result<(Quest, Vec<QuestOccurrence>), String> {
        let native = LoroSpaceDocDataSource::text(&doc.get_map("meta"), "id")?;
        let (mut quest, mut days) = Self::read_contents(doc, &native, space)?;
        quest.id = id.into();
        for day in &mut days {
            day.quest_id = id.into();
        }
        Ok((quest, days))
    }

    pub(super) fn read_contents(
        doc: &LoroDoc,
        id: &str,
        space: &str,
    ) -> Result<(Quest, Vec<QuestOccurrence>), String> {
        LoroSpaceDocDataSource::read_maps(doc, &["meta", "quest", "occurrences"])?;
        let meta = doc.get_map("meta");
        if LoroSpaceDocDataSource::text(&meta, "id")? != id
            || LoroSpaceDocDataSource::text(&meta, "format")? != Self::FORMAT
        {
            return Err("unknown quest document format or id".into());
        }
        let quest = LoroSpaceDocDataSource::read_quest(&doc.get_map("quest"), space, id)?;
        let days = Self::read_occurrences(doc, id)?;
        Ok((quest, days))
    }

    fn read_occurrences(doc: &LoroDoc, id: &str) -> Result<Vec<QuestOccurrence>, String> {
        let mut days = Vec::new();
        doc.get_map("occurrences").for_each(|key, value| {
            days.push(
                LoroSpaceDocDataSource::map(value)
                    .and_then(|map| LoroSpaceDocDataSource::read_occurrence(&map, key)),
            );
        });
        let days = days.into_iter().collect::<Result<Vec<_>, _>>()?;
        if days.iter().any(|day| day.quest_id != id) {
            return Err("occurrence quest id does not match".into());
        }
        Ok(days)
    }

    fn write_day(doc: &LoroDoc, day: &QuestOccurrence) -> Result<(), String> {
        let native = LoroSpaceDocDataSource::text(&doc.get_map("meta"), "id")?;
        let map = doc
            .get_map("occurrences")
            .ensure_mergeable_map(&format!("{native}/{}", day.period_key))
            .map_err(|e| e.to_string())?;
        LoroSpaceDocDataSource::write_occurrence(&map, day)
    }

    fn publish(&self, id: &str, bytes: &[u8]) -> Result<(), String> {
        let path = self.path(id)?;
        fs::create_dir_all(path.join("updates")).map_err(|e| e.to_string())?;
        LoroSpaceDocDataSource::sync_directory(&path)?;
        LoroSpaceDocDataSource::sync_directory(&self.root)?;
        LoroSpaceDocDataSource::sync_directory(self.root.parent().ok_or("missing data folder")?)?;
        LoroSpaceDocDataSource::write_file(
            &path
                .join("updates")
                .join(format!("{}.bin", uuid::Uuid::new_v4())),
            bytes,
            false,
        )
    }

    fn update(
        &self,
        id: &str,
        create: bool,
        mut db: Option<&mut dyn DbSession>,
        work: impl FnOnce(&LoroDoc) -> Result<(), String>,
    ) -> Result<(), String> {
        let _lock = self.lock.lock().map_err(|e| e.to_string())?;
        let native = Self::native_id(id, &mut db)?;
        let current = match &mut db {
            Some(db) => self.open_with_id(id, &native, Some(&mut **db))?,
            None => self.open_with_id(id, &native, None)?,
        };
        let (doc, before) = match current {
            Some(doc) => {
                let before = doc.oplog_vv();
                (doc, before)
            }
            None if create => (Self::new_doc(&native)?, loro::VersionVector::default()),
            None => return Err(format!("quest document is absent: {id}")),
        };
        work(&doc)?;
        Self::read_contents(&doc, &native, "")?;
        doc.set_next_commit_message(&uuid::Uuid::new_v4().to_string());
        doc.commit();
        self.save(id, &doc, &before, db)
    }

    fn save(
        &self,
        id: &str,
        doc: &LoroDoc,
        before: &loro::VersionVector,
        db: Option<&mut dyn DbSession>,
    ) -> Result<(), String> {
        if doc.oplog_vv() == *before {
            return Ok(());
        }
        if let Some(db) = db {
            let bytes = doc
                .export(ExportMode::Snapshot)
                .map_err(|e| e.to_string())?;
            return db.write(LocalWrite::QuestSnapshot(id.into(), bytes));
        }
        let bytes = doc
            .export(ExportMode::updates(before))
            .map_err(|e| e.to_string())?;
        self.publish(id, &bytes)
    }
}

impl QuestDocDataSource for LoroQuestDocDataSource {
    fn close(&self) {
        let _lock = self
            .lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.closed
            .store(true, std::sync::atomic::Ordering::Release);
    }
    fn get(&self, id: &str, space: &str, db: Option<&mut dyn DbSession>) -> Result<Quest, String> {
        let _lock = self.lock.lock().map_err(|e| e.to_string())?;
        LoroSpaceDocDataSource::read_quest(&self.read(id, db)?.get_map("quest"), space, id)
    }
    fn create(&self, quest: &Quest, db: Option<&mut dyn DbSession>) -> Result<(), String> {
        self.update(&quest.id, true, db, |doc| {
            let map = doc.get_map("quest");
            if map.get("title").is_some() {
                return Err("Fini already has this quest.".into());
            }
            LoroSpaceDocDataSource::write_quest(&map, quest)
        })
    }
    fn write(&self, quest: &Quest, db: Option<&mut dyn DbSession>) -> Result<(), String> {
        self.update(&quest.id, true, db, |doc| {
            LoroSpaceDocDataSource::write_quest(&doc.get_map("quest"), quest)
        })
    }
    fn quest_edit(
        &self,
        id: &str,
        space: &str,
        edit: &mut QuestEdit<'_>,
        db: Option<&mut dyn DbSession>,
    ) -> Result<Vec<u8>, String> {
        let _lock = self.lock.lock().map_err(|e| e.to_string())?;
        let doc = self.read(id, db)?;
        let before = doc.oplog_vv();
        if doc.is_shallow()
            || doc
                .export_pending_updates()
                .map_err(|e| e.to_string())?
                .is_some()
        {
            return Err("quest document contents are incomplete".into());
        }
        let native = LoroSpaceDocDataSource::text(&doc.get_map("meta"), "id")?;
        let (quest, days) = Self::read_local_contents(&doc, id, space)?;
        let change = edit(&quest, &days)?;
        if change.quest_row_changed && change.quest != quest {
            LoroSpaceDocDataSource::write_quest(&doc.get_map("quest"), &change.quest)?;
        }
        for day in &change.occurrences {
            Self::write_day(&doc, day)?;
        }
        for day in &change.removed_occurrences {
            doc.get_map("occurrences")
                .delete(&format!("{native}/{day}"))
                .map_err(|e| e.to_string())?;
        }
        Self::read_contents(&doc, &native, space)?;
        doc.set_next_commit_message(&uuid::Uuid::new_v4().to_string());
        doc.commit();
        if doc.oplog_vv() == before {
            return Ok(Vec::new());
        }
        doc.export(ExportMode::updates(&before))
            .map_err(|e| e.to_string())
    }
    fn occurrences(
        &self,
        id: &str,
        db: Option<&mut dyn DbSession>,
    ) -> Result<Vec<QuestOccurrence>, String> {
        let _lock = self.lock.lock().map_err(|e| e.to_string())?;
        Ok(Self::read_local_contents(&self.read(id, db)?, id, "")?.1)
    }
    fn write_occurrence(
        &self,
        day: &QuestOccurrence,
        db: Option<&mut dyn DbSession>,
    ) -> Result<(), String> {
        self.update(&day.quest_id, false, db, |doc| Self::write_day(doc, day))
    }
    fn delete_occurrence(
        &self,
        id: &str,
        day: &str,
        db: Option<&mut dyn DbSession>,
    ) -> Result<(), String> {
        self.update(id, false, db, |doc| {
            let native = LoroSpaceDocDataSource::text(&doc.get_map("meta"), "id")?;
            doc.get_map("occurrences")
                .delete(&format!("{native}/{day}"))
                .map_err(|e| e.to_string())
        })
    }
    fn version_vector(
        &self,
        id: &str,
        db: Option<&mut dyn DbSession>,
    ) -> Result<BTreeMap<u64, i32>, String> {
        let _lock = self.lock.lock().map_err(|e| e.to_string())?;
        Ok(self
            .read(id, db)?
            .oplog_vv()
            .iter()
            .map(|(&id, &count)| (id, count))
            .collect())
    }
    fn export_snapshot(&self, id: &str, db: Option<&mut dyn DbSession>) -> Result<Vec<u8>, String> {
        let _lock = self.lock.lock().map_err(|e| e.to_string())?;
        let doc = self.read(id, db)?;
        if doc
            .export_pending_updates()
            .map_err(|e| e.to_string())?
            .is_some()
        {
            return Err("quest has pending dependency updates".into());
        }
        doc.export(ExportMode::Snapshot).map_err(|e| e.to_string())
    }
    fn import_updates(
        &self,
        id: &str,
        bytes: &[u8],
        read_current: bool,
        mut db: Option<&mut dyn DbSession>,
    ) -> Result<(), String> {
        let _lock = self.lock.lock().map_err(|e| e.to_string())?;
        if self.closed.load(std::sync::atomic::Ordering::Acquire) {
            return Err("quest source is closed".into());
        }
        let doc = if read_current {
            match &mut db {
                Some(db) => self.open(id, Some(&mut **db))?,
                None => self.open(id, None)?,
            }
            .unwrap_or_default()
        } else {
            LoroDoc::new()
        };
        let before = doc.oplog_vv();
        doc.import(bytes).map_err(|e| e.to_string())?;
        Self::read_contents(&doc, &Self::native_id(id, &mut db)?, "")?;
        if doc.is_shallow()
            || doc
                .export_pending_updates()
                .map_err(|e| e.to_string())?
                .is_some()
        {
            return Err("quest document contents are incomplete".into());
        }
        self.save(id, &doc, &before, db)
    }
    fn sync_updates(&self, id: &str, db: Option<&mut dyn DbSession>) -> Result<(), String> {
        let _lock = self.lock.lock().map_err(|error| error.to_string())?;
        if let Some(db) = db {
            if db.quest_snapshot(id)?.is_some() {
                return Ok(());
            }
        }
        LoroSpaceDocDataSource::sync_directory(&self.path(id)?.join("updates"))
    }
    fn list_history(
        &self,
        id: &str,
        space: &str,
        field: &str,
        db: Option<&mut dyn DbSession>,
    ) -> Result<Vec<Quest>, String> {
        let _lock = self.lock.lock().map_err(|e| e.to_string())?;
        let doc = self.read(id, db)?;
        let current = LoroSpaceDocDataSource::read_quest(&doc.get_map("quest"), space, id)?;
        let mut seen = std::collections::BTreeSet::from([LoroSpaceDocDataSource::field_value(
            &current, field,
        )?]);
        let mut points = Vec::new();
        for (&peer, &end) in doc.oplog_vv().iter() {
            let mut counter = 0;
            while counter < end {
                let change = doc
                    .try_get_change(ID::new(peer, counter))
                    .map_err(|e| e.to_string())?
                    .ok_or("quest history change is missing")?;
                counter = change.id.counter + change.len as i32;
                points.push((
                    change.lamport + change.len as u32 - 1,
                    ID::new(peer, counter - 1),
                ));
            }
        }
        points.sort_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| b.1.peer.cmp(&a.1.peer))
                .then_with(|| b.1.counter.cmp(&a.1.counter))
        });
        let mut values = Vec::new();
        for (_, point) in points {
            doc.checkout(&Frontiers::from_id(point))
                .map_err(|e| e.to_string())?;
            if let Ok(quest) = LoroSpaceDocDataSource::read_quest(&doc.get_map("quest"), space, id)
            {
                if seen.insert(LoroSpaceDocDataSource::field_value(&quest, field)?) {
                    values.push(quest);
                }
            }
            if values.len() == 10 {
                break;
            }
        }
        Ok(values)
    }
}
