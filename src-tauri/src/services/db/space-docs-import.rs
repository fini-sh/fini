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
use crate::models::{Quest, QuestOccurrence, Space};
use crate::repositories::{LoroSpaceDocDataSource, ReminderRepository, SpaceDocDataSource};
use crate::schema::{quest_occurrences, quests, settings, spaces};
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
}

pub(crate) struct QuestDocsImport<'a> {
    db_path: &'a Path,
    data_dir: &'a Path,
}

#[derive(Default)]
struct QuestDocsPlan {
    spaces: Vec<Space>,
    quests: Vec<Quest>,
    marks: Vec<(String, QuestOccurrence)>,
    new_spaces: BTreeMap<String, Space>,
    old_ids: BTreeSet<String>,
    new_ids: BTreeSet<String>,
}

impl QuestDocsPlan {
    fn read(conn: &mut SqliteConnection, old: &Path) -> Result<Self, String> {
        let mut plan = Self::default();
        let rows = list_old_spaces(conn)?;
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
        for row in rows {
            if !LoroSpaceDocDataSource::is_id(&row.id) {
                return Err("Invalid space ID in SQLite.".into());
            }
            let doc = QuestDocsImport::read_doc(&old.join(&row.id))?;
            let (space, quests, days) = Archive::read_space_doc(&row.id, &doc)?;
            let ids: BTreeSet<_> = quests.iter().map(|quest| &quest.id).collect();
            if days.iter().any(|day| !ids.contains(&day.quest_id)) {
                return Err("An occurrence has no quest in its space.".into());
            }
            plan.marks
                .extend(days.into_iter().map(|day| (space.id.clone(), day)));
            plan.spaces.push(space);
            plan.quests.extend(quests);
        }
        plan.quests.sort_unstable_by(|left, right| {
            (&left.id, &left.space_id).cmp(&(&right.id, &right.space_id))
        });
        plan.separate_quests(conn)?;
        plan.quests = Archive::select_quests(&plan.quests, &plan.marks, true)?;
        Ok(plan)
    }

    fn separate_quests(&mut self, conn: &mut SqliteConnection) -> Result<(), String> {
        let mut groups = BTreeMap::<&str, Vec<&Quest>>::new();
        let mut targets = BTreeSet::new();
        for quest in &self.quests {
            groups.entry(&quest.id).or_default().push(quest);
            targets.extend(quest.moved_to.as_deref());
        }
        self.old_ids = groups
            .iter()
            .filter(|(id, group)| {
                group.len() == 2
                    && !targets.contains(**id)
                    && group
                        .iter()
                        .all(|quest| quest.deleted_at.is_none() && quest.moved_to.is_none())
            })
            .map(|(id, _)| (*id).to_owned())
            .collect();
        if self.old_ids.is_empty() {
            return Ok(());
        }
        // An interrupted restore does not identify which space can share either value.
        let mut space_ids: BTreeSet<_> = self.spaces.iter().map(|space| space.id.clone()).collect();
        let mut quest_ids: BTreeSet<_> = groups
            .keys()
            .chain(targets.iter())
            .map(|id| (*id).to_owned())
            .collect();
        use crate::schema::{focus_history, pair_space_mappings, reminders};
        space_ids.extend(
            pair_space_mappings::table
                .select(pair_space_mappings::space_id)
                .load::<String>(conn)
                .map_err(|error| error.to_string())?,
        );
        quest_ids.extend(
            quests::table
                .select(quests::id)
                .load::<String>(conn)
                .map_err(|error| error.to_string())?,
        );
        quest_ids.extend(
            reminders::table
                .select(reminders::quest_id)
                .load::<String>(conn)
                .map_err(|error| error.to_string())?,
        );
        quest_ids.extend(
            focus_history::table
                .select(focus_history::quest_id)
                .load::<String>(conn)
                .map_err(|error| error.to_string())?,
        );
        let mut replacements = BTreeMap::new();
        for quest in self
            .quests
            .iter_mut()
            .filter(|quest| self.old_ids.contains(&quest.id))
        {
            if !LoroSpaceDocDataSource::is_id(&quest.id) {
                return Err("Invalid quest ID in the source space.".into());
            }
            let space = if let Some(space) = self.new_spaces.get(&quest.space_id) {
                space
            } else {
                let original = self
                    .spaces
                    .iter()
                    .find(|space| space.id == quest.space_id)
                    .ok_or("The source space is missing.")?;
                let mut space = original.clone();
                space.name = format!("Quests from {} ({})", original.name, original.id);
                space.id = Self::new_id("space", &original.id, &quest.id, &mut space_ids);
                self.new_spaces.entry(original.id.clone()).or_insert(space)
            };
            let id = Self::new_id("quest", &quest.space_id, &quest.id, &mut quest_ids);
            self.new_ids.insert(id.clone());
            replacements.insert(
                (quest.space_id.clone(), quest.id.clone()),
                (space.id.clone(), id.clone()),
            );
            quest.space_id.clone_from(&space.id);
            quest.id = id;
        }
        for (space, mark) in &mut self.marks {
            if let Some((new_space, id)) = replacements.get(&(space.clone(), mark.quest_id.clone()))
            {
                space.clone_from(new_space);
                mark.quest_id.clone_from(id);
            }
        }
        Ok(())
    }

    fn new_id(kind: &str, space: &str, quest: &str, used: &mut BTreeSet<String>) -> String {
        for index in 0_u64.. {
            let bytes = Sha256::digest(format!(
                "fini/migration/33\0{kind}\0{space}\0{quest}\0{index}"
            ));
            let mut id = [0; 16];
            id.copy_from_slice(&bytes[..16]);
            let id = uuid::Builder::from_custom_bytes(id).into_uuid().to_string();
            if used.insert(id.clone()) {
                return id;
            }
        }
        unreachable!()
    }

    fn write_rows(&self, conn: &mut SqliteConnection) -> Result<(), String> {
        for space in self.new_spaces.values() {
            diesel::insert_into(spaces::table)
                .values((
                    spaces::id.eq(&space.id),
                    spaces::name.eq(&space.name),
                    spaces::item_order.eq(space.item_order),
                    spaces::created_at.eq(&space.created_at),
                ))
                .execute(conn)
                .map_err(|error| error.to_string())?;
        }
        for key in self
            .old_ids
            .iter()
            .map(|id| LoroSpaceDocDataSource::old_quest_key(id))
            .chain(
                self.new_ids
                    .iter()
                    .map(|id| ReminderRepository::due_reminder_key(id)),
            )
        {
            diesel::insert_into(settings::table)
                .values((settings::key.eq(key), settings::value.eq("1")))
                .execute(conn)
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }
}

impl<'a> QuestDocsImport<'a> {
    const VERSION: &'static str = "00000000000033";
    const FOLDER: &'static str = ".fini-migration-33-";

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
            if let Some(files) = record.as_ref().filter(|_| imports_quests) {
                let old = self.data_dir.join(&files.folder).join("old-spaces");
                let plan = QuestDocsPlan::read(conn, &old)?;
                plan.write_rows(conn)?;
                self.write_quest_spaces(conn, &plan)?;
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
                        fs::remove_file(self.record_path()).map_err(|error| error.to_string())?;
                        SpaceDocsImport::sync_directory(self.data_dir)
                    }
                    Some(_) => Err("The migration record changed.".into()),
                }
            })?;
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
        if stamped != has_quest_spaces
            || stamped != has_snapshots
            || stamped != has_quest_number_check
            || has_requests
            || Self::has_quest_move_table(conn)?
        {
            return Err(
                "Earlier migration 33 data does not agree. Fini did not change the data.".into(),
            );
        }
        Ok(())
    }

    fn write_quest_spaces(
        &self,
        conn: &mut SqliteConnection,
        plan: &QuestDocsPlan,
    ) -> Result<(), String> {
        let source = LoroSpaceDocDataSource::new(self.data_dir)?;
        let mut expected = BTreeMap::<&str, BTreeSet<&str>>::new();
        for quest in &plan.quests {
            expected
                .entry(&quest.space_id)
                .or_default()
                .insert(&quest.id);
        }
        for row in list_old_spaces(conn)? {
            let numbers = source.quest_numbers(&row.id)?;
            let quests = source.list_quests(&row.id)?;
            if quests.len() != numbers.len()
                || quests.iter().any(|quest| !numbers.contains_key(&quest.id))
                || numbers.keys().map(String::as_str).collect::<BTreeSet<_>>()
                    != expected.remove(row.id.as_str()).unwrap_or_default()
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
        if !expected.is_empty() {
            return Err("A quest has no space row.".into());
        }
        Ok(())
    }

    fn record_path(&self) -> PathBuf {
        self.data_dir.join(".fini-migration-33.json")
    }

    fn is_folder_name(name: &str) -> bool {
        name.strip_prefix(Self::FOLDER).is_some_and(|name| {
            !name.is_empty() && name.bytes().all(|byte| byte.is_ascii_alphanumeric())
        })
    }

    pub(crate) fn old_spaces(data_dir: &Path) -> Option<PathBuf> {
        let mut old_spaces = None;
        for entry in fs::read_dir(data_dir).ok()? {
            let entry = entry.ok()?;
            if !entry.file_name().to_str().is_some_and(Self::is_folder_name) {
                continue;
            }
            if !entry.file_type().ok()?.is_dir() {
                return None;
            }
            let folder = entry.path();
            let old = folder.join("old-spaces");
            if !Self::folder_exists(&old).ok()?
                || Self::folder_exists(&folder.join("spaces")).ok()?
                || Self::folder_exists(&folder.join("quests")).ok()?
            {
                continue;
            }
            if old_spaces.replace(old).is_some() {
                return None;
            }
        }
        old_spaces
    }

    pub(crate) fn old_copy_is_deleted<'b>(
        old_spaces: &Path,
        old_quests: &mut BTreeMap<&'b str, BTreeMap<String, Quest>>,
        space: &'b str,
        kept_space: &'b str,
        id: &str,
    ) -> bool {
        let old = old_quests
            .entry(space)
            .or_insert_with(|| Self::read_old_quests(old_spaces, space).unwrap_or_default());
        if !old.get(id).is_some_and(|quest| {
            quest.moved_to.is_none()
                && quest
                    .deleted_at
                    .as_deref()
                    .is_some_and(|date| crate::models::quest::parse_utc_timestamp(date).is_some())
        }) {
            return false;
        }
        let kept = old_quests
            .entry(kept_space)
            .or_insert_with(|| Self::read_old_quests(old_spaces, kept_space).unwrap_or_default());
        kept.get(id)
            .is_some_and(|quest| quest.deleted_at.is_none() && quest.moved_to.is_none())
    }

    fn read_old_quests(old_spaces: &Path, space: &str) -> Option<BTreeMap<String, Quest>> {
        if !LoroSpaceDocDataSource::is_id(space) {
            return None;
        }
        let folder = old_spaces.join(space);
        if !Self::folder_exists(&folder).ok()? {
            return None;
        }
        let doc = Self::read_doc(&folder).ok()?;
        let (_, quests, _) = Archive::read_space_doc(space, &doc).ok()?;
        Some(
            quests
                .into_iter()
                .map(|quest| (quest.id.clone(), quest))
                .collect(),
        )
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
            || !Self::is_folder_name(&record.folder)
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
        Self::write_docs(conn, &old_spaces, folder.path())?;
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

    fn write_docs(conn: &mut SqliteConnection, old: &Path, next: &Path) -> Result<(), String> {
        let plan = QuestDocsPlan::read(conn, old)?;
        let source = LoroSpaceDocDataSource::new(next)?;
        fs::create_dir(next.join("spaces")).map_err(|error| error.to_string())?;
        fs::create_dir(next.join("quests")).map_err(|error| error.to_string())?;
        for space in plan.spaces.iter().chain(plan.new_spaces.values()) {
            source.create_space(space)?;
        }
        // File publication keeps the old space documents, with all values and marks.
        let mut placements = BTreeMap::new();
        for quest in &plan.quests {
            source.create_quest(&quest.space_id, quest)?;
            placements.insert(&quest.id, &quest.space_id);
        }
        for (space, day) in plan.marks {
            if placements.get(&day.quest_id) == Some(&&space) {
                source.write_occurrence(&space, &day)?;
            }
        }
        SpaceDocsImport::sync_directory(&next.join("spaces"))?;
        SpaceDocsImport::sync_directory(&next.join("quests"))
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
