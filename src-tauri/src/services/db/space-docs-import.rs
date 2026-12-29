//! Version 32 reads the historical SQL rows and writes full Loro snapshots.
//! Keep these writes fixed. They do not use the current storage adapter.
//! Version 33 reads those space files and writes quest documents.
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
#[cfg(unix)]
use std::fs::File;
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};

use diesel::connection::BoxableConnection;
use diesel::migration::{
    Migration, MigrationMetadata, MigrationName, MigrationSource, MigrationVersion,
};
use diesel::prelude::*;
use diesel::sql_types::{Bool, Text};
use diesel::sqlite::Sqlite;
use diesel_migrations::MigrationHarness;
use loro::{ExportMode, LoroDoc, LoroMap, LoroText, LoroValue};
use sha2::{Digest, Sha256};

#[cfg(test)]
thread_local! {
    pub(super) static REJECT_HISTORICAL_MIGRATIONS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

use super::{DbPool, WriteTransaction, MIGRATIONS};
use crate::models::{
    FocusHistoryEntry, NotificationSnooze, Quest, QuestOccurrence, Reminder, Space,
};
use crate::repositories::{LoroSpaceDocDataSource, SpaceDocDataSource};
use crate::schema::{
    focus_history, notification_snoozes, quest_occurrences, quest_recovery, quests, reminders,
    settings, spaces,
};
use crate::services::backup::Archive;

const QUEST_MOVE_SETTING: &str = "quest.moves";

pub struct Migrations {
    data_dir: PathBuf,
    reuse_space_docs: bool,
    through_space_docs: bool,
}

impl Migrations {
    pub fn new(db_path: &Path) -> Self {
        let parent = db_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        Self {
            data_dir: parent.into(),
            reuse_space_docs: false,
            through_space_docs: false,
        }
    }

    pub(super) fn reuse_space_docs(mut self) -> Self {
        self.reuse_space_docs = true;
        self
    }

    pub(super) fn through_space_docs(mut self) -> Self {
        self.through_space_docs = true;
        self
    }
}

impl MigrationSource<Sqlite> for Migrations {
    fn migrations(&self) -> diesel::migration::Result<Vec<Box<dyn Migration<Sqlite>>>> {
        let embedded = <_ as MigrationSource<Sqlite>>::migrations(&MIGRATIONS)?;
        let mut migrations: Vec<Box<dyn Migration<Sqlite>>> = embedded
            .into_iter()
            .filter(|migration| {
                !self.through_space_docs
                    || migration.name().version().to_string().as_str() <= "00000000000032"
            })
            .map(|migration| {
                if migration.name().version().to_string() == "00000000000028" {
                    Box::new(SqlMigration { migration }) as Box<dyn Migration<Sqlite>>
                } else {
                    migration
                }
            })
            .collect();
        migrations.push(Box::new(SpaceDocsImport {
            data_dir: self.data_dir.clone(),
            reuse_space_docs: self.reuse_space_docs,
        }));
        migrations.sort_by(|a, b| a.name().version().cmp(&b.name().version()));
        Ok(migrations)
    }
}

/// Migration 28 has SQL BEGIN/COMMIT statements. Startup now owns that
/// transaction, so this adapter removes only those two exact statements.
struct SqlMigration {
    migration: Box<dyn Migration<Sqlite>>,
}

impl Migration<Sqlite> for SqlMigration {
    fn run(&self, conn: &mut dyn BoxableConnection<Sqlite>) -> diesel::migration::Result<()> {
        #[cfg(test)]
        if REJECT_HISTORICAL_MIGRATIONS.get() {
            return Err("historical SQL migration 28 ran on a fresh database".into());
        }
        let sql = include_str!("../../../migrations/00000000000028_quest_occurrences/up.sql")
            .replace("\r\n", "\n")
            .replace("\nBEGIN;\n", "\n")
            .replace("\nCOMMIT;\n", "\n");
        conn.batch_execute(&sql).map_err(Into::into)
    }
    fn revert(&self, conn: &mut dyn BoxableConnection<Sqlite>) -> diesel::migration::Result<()> {
        self.migration.revert(conn)
    }
    fn metadata(&self) -> &dyn MigrationMetadata {
        self.migration.metadata()
    }
    fn name(&self) -> &dyn MigrationName {
        self.migration.name()
    }
}

pub struct SpaceDocsImport {
    data_dir: PathBuf,
    reuse_space_docs: bool,
}

impl fmt::Display for SpaceDocsImport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("00000000000032_space_docs_import")
    }
}

impl MigrationName for SpaceDocsImport {
    fn version(&self) -> MigrationVersion<'_> {
        MigrationVersion::from("00000000000032")
    }
}

impl MigrationMetadata for SpaceDocsImport {}

impl Migration<Sqlite> for SpaceDocsImport {
    fn run(&self, conn: &mut dyn BoxableConnection<Sqlite>) -> diesel::migration::Result<()> {
        #[cfg(test)]
        if REJECT_HISTORICAL_MIGRATIONS.get() {
            return Err("historical SQL import 32 ran on a fresh database".into());
        }
        if self.reuse_space_docs {
            return Ok(());
        }
        let conn = conn
            .downcast_mut::<SqliteConnection>()
            .ok_or("expected SQLite connection")?;
        self.import(conn).map_err(Into::into)
    }

    fn revert(&self, _conn: &mut dyn BoxableConnection<Sqlite>) -> diesel::migration::Result<()> {
        Ok(())
    }
    fn metadata(&self) -> &dyn MigrationMetadata {
        self
    }
    fn name(&self) -> &dyn MigrationName {
        self
    }
}

#[derive(Queryable, Selectable, serde::Serialize)]
#[diesel(table_name = spaces)]
struct SpaceRow {
    id: String,
    name: String,
    item_order: i64,
    created_at: String,
}

#[derive(Queryable, Selectable, serde::Serialize)]
#[diesel(table_name = quests)]
struct QuestRow {
    id: String,
    space_id: String,
    title: String,
    description: Option<String>,
    status: String,
    energy: i64,
    priority: i64,
    due: Option<String>,
    due_time: Option<String>,
    repeat_rule: Option<String>,
    completed_at: Option<String>,
    order_rank: String,
    focus_enter_count: i64,
    created_at: String,
    updated_at: String,
    is_checklist: bool,
    checklist_base: Option<String>,
}

#[derive(Queryable, Selectable, serde::Serialize)]
#[diesel(table_name = quest_occurrences)]
struct QuestOccurrenceRow {
    quest_id: String,
    period_key: String,
    status: Option<String>,
    closed_at: Option<String>,
    title: Option<String>,
    description: Option<String>,
    energy: Option<i64>,
    priority: Option<i64>,
    due_time: Option<String>,
    checklist_base: Option<String>,
    created_at: String,
    updated_at: String,
}

type SourceRows = (Vec<SpaceRow>, Vec<QuestRow>, Vec<QuestOccurrenceRow>);

impl SpaceDocsImport {
    fn source_rows(conn: &mut SqliteConnection) -> Result<SourceRows, String> {
        let spaces = spaces::table
            .order(spaces::id.asc())
            .select(SpaceRow::as_select())
            .load::<SpaceRow>(conn)
            .map_err(|e| e.to_string())?;
        let quests = quests::table
            .order(quests::id.asc())
            .select(QuestRow::as_select())
            .load::<QuestRow>(conn)
            .map_err(|e| e.to_string())?;
        let days = quest_occurrences::table
            .order((
                quest_occurrences::quest_id.asc(),
                quest_occurrences::period_key.asc(),
            ))
            .select(QuestOccurrenceRow::as_select())
            .load::<QuestOccurrenceRow>(conn)
            .map_err(|e| e.to_string())?;
        Ok((spaces, quests, days))
    }

    pub(super) fn source_hash(conn: &mut SqliteConnection) -> Result<String, String> {
        let bytes = serde_json::to_vec(&Self::source_rows(conn)?).map_err(|e| e.to_string())?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }

    fn record_path(db_path: &Path) -> PathBuf {
        db_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .join(".fini-migration-32.json")
    }

    pub(super) fn ownership_record(db_path: &Path) -> Result<Option<serde_json::Value>, String> {
        let path = Self::record_path(db_path);
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.to_string()),
        };
        if !metadata.file_type().is_file() {
            return Err("migration ownership record must be a regular file".into());
        }
        let record: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).map_err(|e| e.to_string())?)
                .map_err(|e| format!("invalid migration ownership record: {e}"))?;
        let identity = serde_json::to_value(db_path.canonicalize().map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
        let fresh_seed = record.get("fresh_seed");
        if let Some(seed) = fresh_seed {
            super::FreshSchema::from_seed(seed)?;
        }
        let valid = record
            .as_object()
            .is_some_and(|fields| fields.len() == 5 + usize::from(fresh_seed.is_some()))
            && record["migration"] == 32
            && record["db_path"] == identity
            && record["source_sha256"].as_str().is_some_and(|hash| {
                hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
            && record["files"].is_object()
            && record["directories"].is_array();
        if !valid {
            return Err("migration ownership record does not identify this database; space files are unchanged".into());
        }
        Ok(Some(record))
    }

    fn file_hashes(root: &Path) -> Result<(BTreeMap<String, String>, BTreeSet<String>), String> {
        let mut files = BTreeMap::new();
        let mut directories = BTreeSet::new();
        let mut pending = vec![root.to_path_buf()];
        while let Some(path) = pending.pop() {
            let metadata = fs::symlink_metadata(&path).map_err(|e| e.to_string())?;
            if metadata.file_type().is_symlink() {
                return Err("migration space files must not contain symlinks".into());
            }
            let relative = path
                .strip_prefix(root)
                .map_err(|e| e.to_string())?
                .components()
                .map(|part| {
                    part.as_os_str()
                        .to_str()
                        .ok_or("space file path is not UTF-8")
                })
                .collect::<Result<Vec<_>, _>>()?
                .join("/");
            if metadata.file_type().is_dir() {
                directories.insert(relative);
                for entry in fs::read_dir(&path).map_err(|e| e.to_string())? {
                    pending.push(entry.map_err(|e| e.to_string())?.path());
                }
            } else if metadata.file_type().is_file() && path != root {
                let mut file = fs::File::open(&path).map_err(|e| e.to_string())?;
                let mut hash = Sha256::new();
                let mut buffer = [0_u8; 8192];
                loop {
                    let count = file.read(&mut buffer).map_err(|e| e.to_string())?;
                    if count == 0 {
                        break;
                    }
                    hash.update(&buffer[..count]);
                }
                files.insert(relative, format!("{:x}", hash.finalize()));
            } else {
                return Err("space files must contain only regular files and directories".into());
            }
        }
        Ok((files, directories))
    }

    pub(super) fn compare_files(root: &Path, record: &serde_json::Value) -> Result<(), String> {
        let (files, directories) = Self::file_hashes(root)?;
        if record["files"] != serde_json::to_value(files).map_err(|e| e.to_string())?
            || record["directories"]
                != serde_json::to_value(directories).map_err(|e| e.to_string())?
        {
            return Err("migration space files differ from the ownership record; existing files are unchanged".into());
        }
        Ok(())
    }

    pub(super) fn create_record(
        db_path: &Path,
        root: &Path,
        source_hash: &str,
    ) -> Result<serde_json::Value, String> {
        let (files, directories) = Self::file_hashes(root)?;
        Ok(serde_json::json!({
            "migration": 32,
            "db_path": db_path.canonicalize().map_err(|e| e.to_string())?,
            "source_sha256": source_hash,
            "files": files,
            "directories": directories,
        }))
    }

    pub(super) fn write_record(
        db_path: &Path,
        record: &serde_json::Value,
        previous: Option<&serde_json::Value>,
    ) -> Result<(), String> {
        let path = Self::record_path(db_path);
        if Self::ownership_record(db_path)?.as_ref() != previous {
            return Err("migration ownership record changed; existing files are unchanged".into());
        }
        let parent = path.parent().ok_or("missing migration record parent")?;
        let mut file = tempfile::NamedTempFile::new_in(parent).map_err(|e| e.to_string())?;
        serde_json::to_writer(&mut file, record).map_err(|e| e.to_string())?;
        file.as_file().sync_all().map_err(|e| e.to_string())?;
        if previous.is_some() {
            file.persist(&path).map_err(|e| e.to_string())?;
        } else {
            file.persist_noclobber(&path).map_err(|e| e.to_string())?;
        }
        Self::sync_directory(parent)
    }

    pub(super) fn remove_record(db_path: &Path, record: &serde_json::Value) -> Result<(), String> {
        if Self::ownership_record(db_path)?.as_ref() != Some(record) {
            return Err("migration ownership record changed; existing files are unchanged".into());
        }
        let path = Self::record_path(db_path);
        fs::remove_file(&path).map_err(|e| e.to_string())?;
        Self::sync_directory(path.parent().ok_or("missing migration record parent")?)
    }

    fn import(&self, conn: &mut SqliteConnection) -> Result<(), String> {
        let (spaces, quests, days) = Self::source_rows(conn)?;
        let space_ids: BTreeSet<_> = spaces.iter().map(|row| &row.id).collect();
        let quest_ids: BTreeSet<_> = quests.iter().map(|row| &row.id).collect();
        if quests.iter().any(|row| !space_ids.contains(&row.space_id))
            || days.iter().any(|row| !quest_ids.contains(&row.quest_id))
        {
            return Err(
                "A quest or occurrence has no space. Fini did not write the space files.".into(),
            );
        }
        for space in &spaces {
            let mut parts = Path::new(&space.id).components();
            if space.id.is_empty()
                || space.id.contains('\\')
                || !matches!(parts.next(), Some(Component::Normal(_)))
                || parts.next().is_some()
            {
                return Err(format!("invalid historical space id: {:?}", space.id));
            }
        }
        let root = self.data_dir.join("spaces");
        // Never replace space docs from an earlier run or another database.
        fs::create_dir(&root).map_err(|e| {
            format!(
                "cannot create space folder {}; existing files are unchanged: {e}",
                root.display()
            )
        })?;
        Self::sync_directory(&self.data_dir)?;
        for space in &spaces {
            let doc = LoroDoc::new();
            let meta = doc.get_map("meta");
            meta.insert("name", space.name.as_str())
                .map_err(|e| e.to_string())?;
            meta.insert("created_at", space.created_at.as_str())
                .map_err(|e| e.to_string())?;
            for quest in quests.iter().filter(|q| q.space_id == space.id) {
                Self::write_quest(
                    &doc.get_map("quests")
                        .ensure_mergeable_map(&quest.id)
                        .map_err(|e| e.to_string())?,
                    quest,
                )?;
                for day in days.iter().filter(|d| d.quest_id == quest.id) {
                    Self::write_occurrence(
                        &doc.get_map("occurrences")
                            .ensure_mergeable_map(&format!("{}/{}", day.quest_id, day.period_key))
                            .map_err(|e| e.to_string())?,
                        day,
                    )?;
                }
            }
            doc.commit();
            let bytes = doc
                .export(ExportMode::Snapshot)
                .map_err(|e| e.to_string())?;
            let folder = root.join(&space.id);
            fs::create_dir_all(folder.join("updates")).map_err(|e| e.to_string())?;
            Self::sync_directory(&folder.join("updates"))?;
            Self::sync_directory(&root)?;
            Self::sync_directory(&folder)?;
            let mut file = tempfile::NamedTempFile::new_in(&folder).map_err(|e| e.to_string())?;
            file.write_all(&bytes).map_err(|e| e.to_string())?;
            file.as_file().sync_all().map_err(|e| e.to_string())?;
            file.persist(folder.join("snapshot.bin"))
                .map_err(|e| e.to_string())?;
            Self::sync_directory(&folder)?;
        }
        Self::sync_directory(&root)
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

    fn energy_name(value: i64) -> &'static str {
        match value {
            1 => "small",
            3 => "large",
            _ => "medium",
        }
    }
    fn priority_name(value: i64) -> &'static str {
        match value {
            1 => "low",
            3 => "high",
            _ => "medium",
        }
    }

    fn write_optional(map: &LoroMap, key: &str, value: Option<&str>) -> Result<(), String> {
        match value {
            Some(value) => map.insert(key, value),
            None => map.insert(key, LoroValue::Null),
        }
        .map_err(|e| e.to_string())
    }

    fn description(value: &str) -> String {
        let mut output = String::new();
        let mut rest = value;
        while let Some(start) = rest.find("<!--k=") {
            let Some(end) = rest[start..].find("-->") else {
                break;
            };
            let text = &rest[..start];
            output.push_str(text.strip_suffix(' ').unwrap_or(text));
            rest = &rest[start + end + 3..];
        }
        output.push_str(rest);
        output
    }

    fn write_description(map: &LoroMap, description: Option<&str>) -> Result<(), String> {
        match description {
            None => map
                .insert("description", LoroValue::Null)
                .map_err(|e| e.to_string()),
            Some(value) => {
                let text = map
                    .insert_container("description", LoroText::new())
                    .map_err(|e| e.to_string())?;
                text.update(&Self::description(value), Default::default())
                    .map_err(|e| e.to_string())
            }
        }
    }

    fn write_quest(map: &LoroMap, quest: &QuestRow) -> Result<(), String> {
        for (key, value) in [
            ("title", quest.title.as_str()),
            ("status", quest.status.as_str()),
            ("energy", Self::energy_name(quest.energy)),
            ("priority", Self::priority_name(quest.priority)),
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
            ("deleted_at", None),
        ] {
            Self::write_optional(map, key, value)?;
        }
        Self::write_description(map, quest.description.as_deref())
    }

    fn write_occurrence(map: &LoroMap, day: &QuestOccurrenceRow) -> Result<(), String> {
        for (key, value) in [
            ("status", day.status.as_deref()),
            ("closed_at", day.closed_at.as_deref()),
            ("title", day.title.as_deref()),
            ("energy", day.energy.map(Self::energy_name)),
            ("priority", day.priority.map(Self::priority_name)),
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
}

impl QuestRow {
    fn quest(self) -> Quest {
        let description = self.description.map(|s| SpaceDocsImport::description(&s));
        // These historical fields have no current stored equivalent.
        let _ = (
            self.focus_enter_count,
            self.is_checklist,
            self.checklist_base,
        );
        Quest {
            id: self.id,
            space_id: self.space_id,
            title: self.title,
            is_checklist: description.as_deref().is_some_and(|s| {
                s.lines().any(|line| {
                    line.trim_start().starts_with("- [ ] ")
                        || line.trim_start().starts_with("- [x] ")
                        || line.trim_start().starts_with("- [X] ")
                })
            }),
            description,
            status: self.status,
            energy: self.energy,
            priority: self.priority,
            due: self.due,
            due_time: self.due_time,
            repeat_rule: self.repeat_rule,
            completed_at: self.completed_at,
            order_rank: self.order_rank,
            focus_enter_count: 0,
            created_at: self.created_at,
            updated_at: self.updated_at,
            deleted_at: None,
            moved_to: None,
        }
    }
}

impl QuestOccurrenceRow {
    fn occurrence(self) -> QuestOccurrence {
        let _ = self.checklist_base;
        QuestOccurrence {
            quest_id: self.quest_id,
            period_key: self.period_key,
            status: self.status,
            closed_at: self.closed_at,
            title: self.title,
            description: self.description.map(|s| SpaceDocsImport::description(&s)),
            energy: self.energy,
            priority: self.priority,
            due_time: self.due_time,
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}

pub fn list_old_spaces(conn: &mut SqliteConnection) -> Result<Vec<Space>, String> {
    spaces::table
        .select(SpaceRow::as_select())
        .load::<SpaceRow>(conn)
        .map(|rows| {
            rows.into_iter()
                .map(|row| Space {
                    id: row.id,
                    name: row.name,
                    item_order: row.item_order,
                    created_at: row.created_at,
                })
                .collect()
        })
        .map_err(|e| e.to_string())
}

pub fn list_old_quests(conn: &mut SqliteConnection) -> Result<Vec<Quest>, String> {
    quests::table
        .select(QuestRow::as_select())
        .load::<QuestRow>(conn)
        .map(|rows| rows.into_iter().map(QuestRow::quest).collect())
        .map_err(|e| e.to_string())
}

pub fn list_old_occurrences(conn: &mut SqliteConnection) -> Result<Vec<QuestOccurrence>, String> {
    quest_occurrences::table
        .select(QuestOccurrenceRow::as_select())
        .load::<QuestOccurrenceRow>(conn)
        .map(|rows| {
            rows.into_iter()
                .map(QuestOccurrenceRow::occurrence)
                .collect()
        })
        .map_err(|e| e.to_string())
}

#[derive(Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct QuestDocsRecord {
    migration: u32,
    db_path: PathBuf,
    pub(super) folder: String,
    source_sha256: String,
    old_spaces_sha256: String,
    spaces_sha256: String,
    quests_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    copies_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    recovery_ids: BTreeSet<String>,
}

#[derive(serde::Serialize)]
struct QuestCopy {
    quest: Quest,
    #[serde(rename = "occurrences")]
    days: BTreeMap<String, QuestOccurrence>,
}

type QuestCopies = BTreeMap<String, Vec<QuestCopy>>;

impl QuestCopy {
    fn live(&self) -> bool {
        self.quest.deleted_at.is_none()
    }

    fn has_days(&self, other: &Self) -> bool {
        other
            .days
            .iter()
            .all(|(key, day)| self.days.get(key) == Some(day))
    }
}

#[derive(serde::Serialize)]
struct SavedQuestCopies<'a> {
    quest_id: &'a str,
    live_space_id: &'a str,
    deleted_space_ids: Vec<&'a str>,
}

struct CopySelection<'a> {
    selected: Vec<&'a QuestCopy>,
    saved: Vec<SavedQuestCopies<'a>>,
    recovery: BTreeSet<String>,
}

#[derive(serde::Serialize)]
struct RecoveredQuest<'a> {
    quest_id: &'a str,
    source_folder: String,
    spaces: Vec<&'a Space>,
    copies: &'a [QuestCopy],
    reminders: Vec<Reminder>,
    snoozes: Vec<NotificationSnooze>,
    focus_history: Vec<FocusHistoryEntry>,
}

pub(super) struct QuestDocsImport<'a> {
    db_path: &'a Path,
    data_dir: &'a Path,
}

impl<'a> QuestDocsImport<'a> {
    const VERSION: &'static str = "00000000000033";
    const FOLDER: &'static str = ".fini-migration-33-";
    const COPIES: &'static str = "quest-copies.json";

    pub(super) fn new(db_path: &'a Path) -> Self {
        let data_dir = db_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        Self { db_path, data_dir }
    }

    pub(super) fn make_sure_quest_files_are_absent(&self) -> Result<(), String> {
        if Self::folder_exists(&self.data_dir.join("quests"))? || self.read_record()?.is_some() {
            return Err("The quest folder or migration 33 record exists before migration 32. Fini did not change the files.".into());
        }
        Ok(())
    }

    pub(super) fn has_version_33_space_docs(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<bool, String> {
        let source = LoroSpaceDocDataSource::new(self.data_dir)?;
        let mut format = None;
        for row in list_old_spaces(conn)? {
            let doc = Self::read_doc(&self.data_dir.join("spaces").join(&row.id))?;
            let new = doc.get_map("meta").get("format").is_some();
            if format.replace(new).is_some_and(|old| old != new) {
                return Err(
                    "The space doc formats do not agree. Fini did not change the files.".into(),
                );
            }
            if new {
                source.space(&row.id)?;
            }
        }
        Ok(format == Some(true))
    }

    pub(super) fn write(&self, conn: &mut SqliteConnection) -> Result<(), String> {
        let record = conn.write_transaction(|conn| {
            super::ensure_database_schema_is_supported(conn)?;
            Self::check_earlier_build(conn)?;
            let pending = conn
                .pending_migrations(Migrations::new(self.db_path))
                .map_err(|error| error.to_string())?;
            let mut record = self.read_record()?;
            if pending.is_empty() {
                return Ok(record);
            }
            let before = DbPool::foreign_key_violations(conn)?;
            let imports_quests = pending
                .iter()
                .any(|item| item.name().version().to_string() == Self::VERSION);
            if imports_quests {
                let files = match record.take() {
                    Some(files) => files,
                    None => self.write_record(conn)?,
                };
                self.write_files(conn, &files)?;
                record = Some(files);
            }
            conn.run_migrations(&pending)
                .map_err(|error| error.to_string())?;
            if imports_quests {
                self.write_quest_spaces(conn)?;
                if let Some(record) = &record {
                    self.save_recovered_quests(conn, record)?;
                }
            }
            DbPool::compare_foreign_keys(conn, &before)?;
            Ok(record)
        })?;
        if let Some(record) = record {
            conn.write_transaction(|conn| {
                if !conn
                    .applied_migrations()
                    .map_err(|error| error.to_string())?
                    .iter()
                    .any(|version| version.to_string() == Self::VERSION)
                {
                    return Err("Migration 33 is not complete.".into());
                }
                match self.read_record()? {
                    None => Ok(()),
                    Some(current) if current == record => {
                        let folder = self.data_dir.join(&record.folder);
                        self.check_copies_file(conn, &record, &folder.join("old-spaces"), false)?;
                        fs::remove_file(self.record_path()).map_err(|error| error.to_string())?;
                        SpaceDocsImport::sync_directory(self.data_dir)
                    }
                    Some(_) => Err("The migration record changed.".into()),
                }
            })?;
            if record.copies_sha256.is_some() {
                let path = self.data_dir.join(&record.folder).join(Self::COPIES);
                log::warn!(
                    "Fini kept the deleted quest copies in the source files. See {}.",
                    path.display()
                );
            }
        }
        Ok(())
    }

    pub(super) fn has_quest_move_table(conn: &mut SqliteConnection) -> Result<bool, String> {
        diesel::select(diesel::dsl::sql::<Bool>(
            "EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'quest_moves')",
        ))
        .get_result(conn)
        .map_err(|error| error.to_string())
    }

    pub(super) fn check_earlier_build(conn: &mut SqliteConnection) -> Result<(), String> {
        let applied = conn
            .applied_migrations()
            .map_err(|error| error.to_string())?;
        let stamped = applied
            .iter()
            .any(|version| version.to_string() == Self::VERSION);
        let has_quest_spaces = diesel::select(diesel::dsl::sql::<Bool>(
            "EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'quest_spaces')",
        ))
        .get_result::<bool>(conn)
        .map_err(|error| error.to_string())?;
        let has_settings = diesel::select(diesel::dsl::sql::<Bool>(
            "EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'settings')",
        ))
        .get_result::<bool>(conn)
        .map_err(|error| error.to_string())?;
        let has_requests = has_settings
            && settings::table
                .find(QUEST_MOVE_SETTING)
                .select(settings::key)
                .first::<String>(conn)
                .optional()
                .map_err(|error| error.to_string())?
                .is_some();
        let has_snapshots = diesel::select(diesel::dsl::sql::<Bool>(
            "EXISTS (SELECT 1 FROM pragma_table_info('quest_spaces') WHERE name = 'native_snapshot' AND type = 'BLOB')
             AND EXISTS (SELECT 1 FROM pragma_table_info('spaces') WHERE name = 'native_snapshot' AND type = 'BLOB')",
        ))
        .get_result::<bool>(conn)
        .map_err(|error| error.to_string())?;
        let has_quest_number_check = diesel::select(diesel::dsl::sql::<Bool>(
            "EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'quest_spaces'
             AND instr(sql, 'CONSTRAINT migration_quest_number CHECK') > 0)",
        ))
        .get_result::<bool>(conn)
        .map_err(|error| error.to_string())?;
        let has_recovery = diesel::select(diesel::dsl::sql::<Bool>(
            "EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'quest_recovery')
             AND EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'trigger' AND name = 'quest_recovery_no_placement')
             AND EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'trigger' AND name = 'quest_recovery_no_placement_update')",
        ))
        .get_result::<bool>(conn)
        .map_err(|error| error.to_string())?;
        if stamped != has_quest_spaces
            || stamped != has_snapshots
            || stamped != has_quest_number_check
            || stamped != has_recovery
            || has_requests
            || Self::has_quest_move_table(conn)?
        {
            return Err(
                "Earlier migration 33 data does not agree. Fini did not change the data.".into(),
            );
        }
        Ok(())
    }

    fn write_quest_spaces(&self, conn: &mut SqliteConnection) -> Result<(), String> {
        let source = LoroSpaceDocDataSource::new(self.data_dir)?;
        for row in list_old_spaces(conn)? {
            let numbers = source.quest_numbers(&row.id)?;
            let quests = source.list_quests(&row.id)?;
            if quests.len() != numbers.len()
                || quests.iter().any(|quest| !numbers.contains_key(&quest.id))
            {
                return Err("The quests do not agree with the space.".into());
            }
            for quest_id in numbers.into_keys() {
                let number = LoroSpaceDocDataSource::migration_quest_number(&row.id, &quest_id);
                diesel::sql_query(
                    "INSERT INTO quest_spaces (quest_id, space_id, quest_number) VALUES (?, ?, ?)",
                )
                .bind::<Text, _>(quest_id)
                .bind::<Text, _>(&row.id)
                .bind::<Text, _>(number)
                .execute(conn)
                .map_err(|error| error.to_string())?;
            }
        }
        Ok(())
    }

    fn record_path(&self) -> PathBuf {
        self.data_dir.join(".fini-migration-33.json")
    }

    fn read_record(&self) -> Result<Option<QuestDocsRecord>, String> {
        let path = self.record_path();
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => return Err("The migration record is not a regular file.".into()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.to_string()),
        }
        let record: QuestDocsRecord =
            serde_json::from_slice(&fs::read(path).map_err(|error| error.to_string())?)
                .map_err(|error| error.to_string())?;
        if record.migration != 33
            || record.db_path
                != self
                    .db_path
                    .canonicalize()
                    .map_err(|error| error.to_string())?
            || !record
                .folder
                .strip_prefix(Self::FOLDER)
                .is_some_and(|name| {
                    !name.is_empty() && name.bytes().all(|byte| byte.is_ascii_alphanumeric())
                })
        {
            return Err("The migration record does not identify this database.".into());
        }
        Ok(Some(record))
    }

    fn folder_exists(path: &Path) -> Result<bool, String> {
        match fs::symlink_metadata(path) {
            Ok(metadata) if metadata.is_dir() => Ok(true),
            Ok(_) => Err(format!("Not a regular folder: {}", path.display())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error.to_string()),
        }
    }

    fn folder_hash(path: &Path) -> Result<String, String> {
        let files = SpaceDocsImport::file_hashes(path)?;
        let bytes = serde_json::to_vec(&files).map_err(|error| error.to_string())?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }

    pub(super) fn write_record(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<QuestDocsRecord, String> {
        let old_spaces = self.data_dir.join("spaces");
        if Self::folder_exists(&self.data_dir.join("quests"))? {
            return Err(
                "The quest folder exists without a migration record. Fini did not change it."
                    .into(),
            );
        }
        let old_spaces_sha256 = Self::folder_hash(&old_spaces)?;
        let source_sha256 = SpaceDocsImport::source_hash(conn)?;
        let folder = tempfile::Builder::new()
            .prefix(Self::FOLDER)
            .tempdir_in(self.data_dir)
            .map_err(|error| error.to_string())?;
        let (copies_sha256, recovery_ids) = Self::write_docs(conn, &old_spaces, folder.path())?;
        let record = QuestDocsRecord {
            migration: 33,
            db_path: self
                .db_path
                .canonicalize()
                .map_err(|error| error.to_string())?,
            folder: folder
                .path()
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or("Invalid migration folder name.")?
                .to_owned(),
            source_sha256,
            old_spaces_sha256,
            spaces_sha256: Self::folder_hash(&folder.path().join("spaces"))?,
            quests_sha256: Self::folder_hash(&folder.path().join("quests"))?,
            copies_sha256,
            recovery_ids,
        };
        if Self::folder_hash(&old_spaces)? != record.old_spaces_sha256 {
            return Err("The source space files changed. Fini did not change them.".into());
        }
        SpaceDocsImport::sync_directory(folder.path())?;
        let mut file =
            tempfile::NamedTempFile::new_in(self.data_dir).map_err(|error| error.to_string())?;
        serde_json::to_writer(&mut file, &record).map_err(|error| error.to_string())?;
        file.as_file()
            .sync_all()
            .map_err(|error| error.to_string())?;
        let _ = folder.keep();
        file.persist_noclobber(self.record_path())
            .map_err(|error| error.to_string())?;
        SpaceDocsImport::sync_directory(self.data_dir)?;
        Ok(record)
    }

    fn write_docs(
        conn: &mut SqliteConnection,
        old: &Path,
        next: &Path,
    ) -> Result<(Option<String>, BTreeSet<String>), String> {
        let (spaces, copies) = Self::read_docs(conn, old)?;
        let selection = Self::select_copies(&copies, Some(conn), BTreeSet::new())?;
        let source = LoroSpaceDocDataSource::new(next)?;
        fs::create_dir(next.join("spaces")).map_err(|error| error.to_string())?;
        fs::create_dir(next.join("quests")).map_err(|error| error.to_string())?;
        for space in spaces {
            source.create_space(&space)?;
        }
        for copy in selection.selected {
            source.create_quest(&copy.quest.space_id, &copy.quest)?;
            for day in copy.days.values() {
                source.write_occurrence(&copy.quest.space_id, day)?;
            }
        }
        SpaceDocsImport::sync_directory(&next.join("spaces"))?;
        SpaceDocsImport::sync_directory(&next.join("quests"))?;
        if selection.saved.is_empty() {
            return Ok((None, selection.recovery));
        }
        let bytes =
            serde_json::to_vec_pretty(&selection.saved).map_err(|error| error.to_string())?;
        Self::write_copies_file(next, &bytes)?;
        Ok((
            Some(format!("{:x}", Sha256::digest(bytes))),
            selection.recovery,
        ))
    }

    fn read_docs(
        conn: &mut SqliteConnection,
        old: &Path,
    ) -> Result<(Vec<Space>, QuestCopies), String> {
        let mut rows = list_old_spaces(conn)?;
        rows.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        let ids: BTreeSet<_> = rows.iter().map(|row| row.id.as_str()).collect();
        for entry in fs::read_dir(old).map_err(|error| error.to_string())? {
            let entry = entry.map_err(|error| error.to_string())?;
            if !entry
                .file_name()
                .to_str()
                .is_some_and(|name| ids.contains(name))
            {
                return Err("A space folder has no SQLite row. Fini did not change it.".into());
            }
        }
        let mut spaces = Vec::new();
        let mut copies = QuestCopies::new();
        for row in rows {
            let mut parts = Path::new(&row.id).components();
            if row.id.contains(['/', '\\', ':', '\0'])
                || !matches!(parts.next(), Some(Component::Normal(_)))
                || parts.next().is_some()
            {
                return Err("Invalid space ID in SQLite.".into());
            }
            let doc = Self::read_doc(&old.join(&row.id))?;
            let (space, quests, days) = Archive::read_space_doc(&row.id, &doc)?;
            let mut space_days = BTreeMap::<String, BTreeMap<String, QuestOccurrence>>::new();
            for day in days {
                space_days
                    .entry(day.quest_id.clone())
                    .or_default()
                    .insert(day.period_key.clone(), day);
            }
            for quest in quests {
                let days = space_days.remove(&quest.id).unwrap_or_default();
                copies
                    .entry(quest.id.clone())
                    .or_default()
                    .push(QuestCopy { quest, days });
            }
            if let Some(id) = space_days.keys().next() {
                return Err(format!(
                    "An occurrence for quest {id:?} has no quest in space {:?}. Fini did not change the source files.",
                    space.id
                ));
            }
            spaces.push(space);
        }
        Ok((spaces, copies))
    }

    fn select_copies<'b>(
        copies: &'b QuestCopies,
        mut conn: Option<&mut SqliteConnection>,
        mut recovery: BTreeSet<String>,
    ) -> Result<CopySelection<'b>, String> {
        let mut moves = BTreeMap::<&str, Vec<&str>>::new();
        for copy in copies.values().flatten() {
            if let Some(target) = copy.quest.moved_to.as_deref() {
                moves.entry(target).or_default().push(&copy.quest.id);
                moves.entry(&copy.quest.id).or_default().push(target);
            }
        }
        for (id, members) in copies {
            if members.len() == 1 || recovery.contains(id) {
                continue;
            }
            if moves.contains_key(id.as_str()) || Self::quest_copy(members).is_none() {
                recovery.insert(id.clone());
                continue;
            }
            if let Some(conn) = conn.as_deref_mut() {
                if diesel::select(diesel::dsl::exists(
                    reminders::table.filter(reminders::quest_id.eq(id)),
                ))
                .get_result::<bool>(conn)
                .map_err(|error| error.to_string())?
                {
                    recovery.insert(id.clone());
                }
            }
        }
        // Keep both ends of each old move out of live placement. A move
        // must not let normal reference repair give an alarm to another copy.
        let mut pending: Vec<_> = recovery.iter().cloned().collect();
        while let Some(id) = pending.pop() {
            for &other in moves.get(id.as_str()).into_iter().flatten() {
                if copies.contains_key(other) && recovery.insert(other.into()) {
                    pending.push(other.into());
                }
            }
        }
        let mut result = CopySelection {
            selected: Vec::new(),
            saved: Vec::new(),
            recovery,
        };
        for (id, members) in copies {
            if result.recovery.contains(id) {
                continue;
            }
            if members.len() == 1 {
                result.selected.push(&members[0]);
            } else {
                let copy = Self::quest_copy(members)
                    .ok_or("The quest copies do not agree with the recovery list.")?;
                result.selected.push(copy);
                result.saved.push(SavedQuestCopies {
                    quest_id: id,
                    live_space_id: &copy.quest.space_id,
                    deleted_space_ids: members
                        .iter()
                        .filter(|item| !item.live())
                        .map(|item| item.quest.space_id.as_str())
                        .collect(),
                });
            }
        }
        Ok(result)
    }

    fn write_copies_file(folder: &Path, bytes: &[u8]) -> Result<(), String> {
        let mut file =
            tempfile::NamedTempFile::new_in(folder).map_err(|error| error.to_string())?;
        file.write_all(bytes).map_err(|error| error.to_string())?;
        file.as_file()
            .sync_all()
            .map_err(|error| error.to_string())?;
        file.persist_noclobber(folder.join(Self::COPIES))
            .map_err(|error| error.to_string())?;
        SpaceDocsImport::sync_directory(folder)
    }

    fn check_copies_file(
        &self,
        conn: &mut SqliteConnection,
        record: &QuestDocsRecord,
        old: &Path,
        before_commit: bool,
    ) -> Result<(), String> {
        let Some(expected) = &record.copies_sha256 else {
            return Ok(());
        };
        let folder = self.data_dir.join(&record.folder);
        if !Self::folder_exists(&folder)? {
            return Err("The migration folder is missing.".into());
        }
        let path = folder.join(Self::COPIES);
        let missing = match fs::symlink_metadata(&path) {
            Ok(metadata)
                if metadata.is_file()
                    && &format!(
                        "{:x}",
                        Sha256::digest(fs::read(&path).map_err(|error| error.to_string())?)
                    ) == expected =>
            {
                false
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
            _ => {
                return Err(format!(
                    "The record of deleted quest copies changed: {}. Fini did not replace it.",
                    path.display()
                ));
            }
        };
        if !missing && !before_commit {
            return Ok(());
        }
        if Self::folder_hash(old)? != record.old_spaces_sha256 {
            return Err(format!(
                "The migration source files changed: {}",
                old.display()
            ));
        }
        let (_, copies) = Self::read_docs(conn, old)?;
        let selection = Self::select_copies(
            &copies,
            before_commit.then_some(conn),
            record.recovery_ids.clone(),
        )?;
        let bytes =
            serde_json::to_vec_pretty(&selection.saved).map_err(|error| error.to_string())?;
        if &format!("{:x}", Sha256::digest(&bytes)) != expected
            || Self::folder_hash(old)? != record.old_spaces_sha256
            || self.read_record()?.as_ref() != Some(record)
        {
            return Err(format!(
                "Fini cannot verify the record of deleted quest copies: {}",
                path.display()
            ));
        }
        if missing {
            Self::write_copies_file(&folder, &bytes)?;
        }
        Ok(())
    }

    fn quest_copy(copies: &[QuestCopy]) -> Option<&QuestCopy> {
        let mut live = copies.iter().filter(|copy| copy.live());
        let copy = live.next()?;
        (live.next().is_none() && copies.iter().all(|item| copy.has_days(item))).then_some(copy)
    }

    fn save_recovered_quests(
        &self,
        conn: &mut SqliteConnection,
        record: &QuestDocsRecord,
    ) -> Result<(), String> {
        if record.recovery_ids.is_empty() {
            return Ok(());
        }
        let source_folder = format!("{}/old-spaces", record.folder);
        let (spaces, copies) = Self::read_docs(conn, &self.data_dir.join(&source_folder))?;
        for id in &record.recovery_ids {
            let copies = copies
                .get(id)
                .ok_or("A quest copy is missing from the source files.")?;
            let reminder_rows = reminders::table.filter(reminders::quest_id.eq(id));
            let reminder_ids = reminder_rows.select(reminders::id);
            let snooze_rows = notification_snoozes::table
                .filter(notification_snoozes::reminder_id.eq_any(reminder_ids));
            let recovered = RecoveredQuest {
                quest_id: id,
                source_folder: source_folder.clone(),
                spaces: spaces
                    .iter()
                    .filter(|space| copies.iter().any(|copy| copy.quest.space_id == space.id))
                    .collect(),
                copies,
                reminders: reminder_rows
                    .order(reminders::id)
                    .select(Reminder::as_select())
                    .load(conn)
                    .map_err(|error| error.to_string())?,
                snoozes: snooze_rows
                    .order(notification_snoozes::reminder_id)
                    .select(NotificationSnooze::as_select())
                    .load(conn)
                    .map_err(|error| error.to_string())?,
                focus_history: focus_history::table
                    .filter(focus_history::quest_id.eq(id))
                    .order(focus_history::id)
                    .select(FocusHistoryEntry::as_select())
                    .load(conn)
                    .map_err(|error| error.to_string())?,
            };
            diesel::insert_into(quest_recovery::table)
                .values((
                    quest_recovery::quest_id.eq(id),
                    quest_recovery::data
                        .eq(serde_json::to_string(&recovered).map_err(|error| error.to_string())?),
                ))
                .execute(conn)
                .map_err(|error| error.to_string())?;
            diesel::delete(snooze_rows)
                .execute(conn)
                .map_err(|error| error.to_string())?;
            diesel::delete(reminder_rows)
                .execute(conn)
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    fn read_doc(folder: &Path) -> Result<LoroDoc, String> {
        let mut blobs = Vec::new();
        for entry in fs::read_dir(folder).map_err(|error| error.to_string())? {
            let entry = entry.map_err(|error| error.to_string())?;
            let kind = entry.file_type().map_err(|error| error.to_string())?;
            match entry.file_name().to_str() {
                Some("snapshot.bin") if kind.is_file() => {
                    blobs.push(fs::read(entry.path()).map_err(|error| error.to_string())?);
                }
                Some("updates") if kind.is_dir() => {
                    for update in fs::read_dir(entry.path()).map_err(|error| error.to_string())? {
                        let update = update.map_err(|error| error.to_string())?;
                        if !update
                            .file_type()
                            .map_err(|error| error.to_string())?
                            .is_file()
                            || update.path().extension().is_none_or(|name| name != "bin")
                        {
                            return Err("The space updates folder contains an unknown file.".into());
                        }
                        blobs.push(fs::read(update.path()).map_err(|error| error.to_string())?);
                    }
                }
                _ => return Err("The space folder contains an unknown file.".into()),
            }
        }
        let doc = LoroDoc::new();
        doc.import_batch(&blobs)
            .map_err(|error| error.to_string())?;
        match doc.get_value() {
            LoroValue::Map(maps) if maps.iter().all(|(name, value)| {
                matches!(name.as_str(), "meta" | "quests" | "occurrences")
                    && matches!(value, LoroValue::Container(id) if id.container_type() == loro::ContainerType::Map)
            }) => Ok(doc),
            _ => Err("The source document contains an unknown map.".into()),
        }
    }

    fn write_files(
        &self,
        conn: &mut SqliteConnection,
        record: &QuestDocsRecord,
    ) -> Result<(), String> {
        if self.read_record()?.as_ref() != Some(record)
            || SpaceDocsImport::source_hash(conn)? != record.source_sha256
        {
            return Err(
                "The migration record or source rows changed. Fini did not change the files."
                    .into(),
            );
        }
        let folder = self.data_dir.join(&record.folder);
        if !Self::folder_exists(&folder)? {
            return Err("The migration folder is missing.".into());
        }
        let old = folder.join("old-spaces");
        let spaces = self.data_dir.join("spaces");
        let quests = self.data_dir.join("quests");
        let next_spaces = folder.join("spaces");
        let next_quests = folder.join("quests");
        let old_moved = Self::folder_exists(&old)?;
        let spaces_exist = Self::folder_exists(&spaces)?;
        let quests_exist = Self::folder_exists(&quests)?;
        let folders_agree = matches!(
            (old_moved, spaces_exist, quests_exist),
            (false, true, false) | (true, false, _) | (true, true, true)
        );
        if !folders_agree
            || Self::folder_exists(&next_spaces)? == (old_moved && spaces_exist)
            || Self::folder_exists(&next_quests)? == quests_exist
        {
            return Err(
                "The migration folders do not agree with the record. Fini did not change them."
                    .into(),
            );
        }
        for (path, expected) in [
            (
                if old_moved { &old } else { &spaces },
                &record.old_spaces_sha256,
            ),
            (
                if old_moved && spaces_exist {
                    &spaces
                } else {
                    &next_spaces
                },
                &record.spaces_sha256,
            ),
            (
                if quests_exist { &quests } else { &next_quests },
                &record.quests_sha256,
            ),
        ] {
            if &Self::folder_hash(path)? != expected {
                return Err(format!("The migration files changed: {}", path.display()));
            }
        }
        let legacy = if old_moved { &old } else { &spaces };
        let (_, copies) = Self::read_docs(conn, legacy)?;
        if Self::select_copies(&copies, Some(conn), BTreeSet::new())?.recovery
            != record.recovery_ids
        {
            return Err(
                "The quests or reminders in the migration changed. Fini did not replace them."
                    .into(),
            );
        }
        self.check_copies_file(conn, record, legacy, true)?;
        if !old_moved {
            Self::move_folder(&spaces, &old)?;
        }
        if !quests_exist {
            Self::move_folder(&next_quests, &quests)?;
        }
        if !old_moved || !spaces_exist {
            Self::move_folder(&next_spaces, &spaces)?;
        }
        if Self::folder_hash(&old)? != record.old_spaces_sha256
            || Self::folder_hash(&spaces)? != record.spaces_sha256
            || Self::folder_hash(&quests)? != record.quests_sha256
            || self.read_record()?.as_ref() != Some(record)
        {
            return Err(
                "The migration files changed. Fini did not record migration 33 in SQLite.".into(),
            );
        }
        SpaceDocsImport::sync_directory(&folder)?;
        SpaceDocsImport::sync_directory(self.data_dir)
    }

    fn move_folder(source: &Path, destination: &Path) -> Result<(), String> {
        if Self::folder_exists(destination)? {
            return Err("A migration destination exists. Fini did not replace it.".into());
        }
        fs::rename(source, destination).map_err(|error| error.to_string())?;
        SpaceDocsImport::sync_directory(
            source.parent().ok_or("The source has no parent folder.")?,
        )?;
        SpaceDocsImport::sync_directory(
            destination
                .parent()
                .ok_or("The destination has no parent folder.")?,
        )
    }
}
