//! Tests that are about one migration in particular.
//!
//! Kept out of `db.service.rs`, which is the service for opening and using
//! the database and should not accumulate knowledge of which migrations
//! exist. This file is a test submodule of `db` in its folder.
//! A migration's test belongs beside the other migrations' tests, not
//! inside the code that happens to run them.
//!
//! Worth testing here: a migration that carries *logic* -- a backfill, a
//! transform, defaults derived from what was there before. Getting one of
//! those wrong is invisible until a real person upgrades, and their data
//! is not recoverable afterwards. A migration that only adds a column has
//! nothing of ours to check.

use diesel::migration::MigrationSource;
use diesel::prelude::*;
use diesel::sqlite::Sqlite;
use diesel_migrations::MigrationHarness;
use std::path::Path;

use crate::schema::channels;
use crate::services::db::{temp_db_path, MIGRATIONS};

use crate::repositories::{LoroSpaceDocDataSource, SpaceDocDataSource};
use crate::services::db::{space_docs_import::REJECT_HISTORICAL_MIGRATIONS, try_open_db_at_path};
use crate::services::db::{FreshSchema, SpaceDocsImport, WriteTransaction};
use diesel::connection::SimpleConnection;

#[derive(Debug, PartialEq, Eq, QueryableByName)]
struct SchemaObject {
    #[diesel(sql_type = diesel::sql_types::Text)]
    name: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    kind: String,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    sql: Option<String>,
}

impl SchemaObject {
    fn list(conn: &mut SqliteConnection) -> Vec<Self> {
        diesel::sql_query("SELECT name, type AS kind, sql FROM sqlite_master WHERE tbl_name != '__diesel_schema_migrations' ORDER BY name")
            .load(conn).unwrap()
    }
}

struct InterruptedStart {
    dir: tempfile::TempDir,
    record: serde_json::Value,
}

impl InterruptedStart {
    fn new(publish: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fini.db");
        let stage = tempfile::tempdir_in(dir.path()).unwrap();
        let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
        conn.applied_migrations().unwrap();
        let seed =
            FreshSchema::from_seed(&serde_json::json!({"created_at":"2025-01-02T03:04:05Z"}))
                .unwrap();
        let mut record = None;
        let result: Result<(), String> = conn.write_transaction(|conn| {
            seed.create_sql(conn)?;
            seed.create_docs(stage.path())?;
            let mut next = SpaceDocsImport::create_record(
                &path,
                &stage.path().join("spaces"),
                &seed.source_hash()?,
            )?;
            next["fresh_seed"] = serde_json::to_value(&seed).unwrap();
            SpaceDocsImport::write_record(&path, &next, None)?;
            record = Some(next);
            if publish {
                std::fs::rename(stage.path().join("spaces"), dir.path().join("spaces")).unwrap();
                SpaceDocsImport::sync_directory(dir.path())?;
            }
            Err("test interruption before SQL commit".into())
        });
        assert_eq!(result.unwrap_err(), "test interruption before SQL commit");
        assert!(conn.applied_migrations().unwrap().is_empty());
        Self {
            dir,
            record: record.unwrap(),
        }
    }

    fn path(&self) -> std::path::PathBuf {
        self.dir.path().join("fini.db")
    }
}

struct HistoricalMigrations;

impl HistoricalMigrations {
    fn reject() -> Self {
        REJECT_HISTORICAL_MIGRATIONS.set(true);
        Self
    }
}

impl Drop for HistoricalMigrations {
    fn drop(&mut self) {
        REJECT_HISTORICAL_MIGRATIONS.set(false);
    }
}

#[test]
fn fresh_database_skips_historical_sql_and_import() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fini.db");
    let _guard = HistoricalMigrations::reject();
    let mut conn = try_open_db_at_path(&path).expect("open without historical migrations");
    let applied: std::collections::BTreeSet<_> = conn
        .applied_migrations()
        .unwrap()
        .into_iter()
        .map(|version| version.to_string())
        .collect();
    assert_eq!(
        applied,
        crate::services::db::embedded_migration_versions().unwrap()
    );
}

#[test]
fn unversioned_database_with_a_table_is_rejected_before_migrations() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fini.db");
    let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    conn.batch_execute(
        "CREATE TABLE private_data (value TEXT); INSERT INTO private_data VALUES ('keep');",
    )
    .unwrap();
    drop(conn);
    let error = try_open_db_at_path(&path)
        .err()
        .expect("reject an unversioned database with data");
    assert!(error.contains("unversioned"), "{error}");
    assert!(!dir.path().join("spaces").exists());
    let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    assert_eq!(
        SchemaObject::list(&mut conn)
            .iter()
            .filter(|row| row.kind == "table")
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>(),
        ["private_data"]
    );
    let value: String = diesel::select(diesel::dsl::sql::<diesel::sql_types::Text>(
        "(SELECT value FROM private_data)",
    ))
    .get_result(&mut conn)
    .unwrap();
    assert_eq!(value, "keep");
}

#[test]
fn unversioned_application_objects_cannot_use_an_internal_name_prefix() {
    for sql in [
        "CREATE TABLE sqliteXprivate (value TEXT)",
        "CREATE VIEW private_view AS SELECT 'keep' AS value",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fini.db");
        let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
        conn.batch_execute(sql).unwrap();
        drop(conn);
        let error = try_open_db_at_path(&path)
            .err()
            .expect("reject application objects in an unversioned database");
        assert!(error.contains("unversioned"), "{error}");
        assert!(!dir.path().join("spaces").exists());
    }
}

#[test]
fn fresh_schema_matches_the_real_upgrade_with_constraints_and_indexes() {
    let upgrade = tempfile::tempdir().unwrap();
    let path = upgrade.path().join("fini.db");
    drop(open_prior_db(&path, "00000000000031"));
    let mut upgraded = try_open_db_at_path(&path).unwrap();
    let fresh = tempfile::tempdir().unwrap();
    let mut fresh = try_open_db_at_path(&fresh.path().join("fini.db")).unwrap();
    assert_eq!(
        SchemaObject::list(&mut fresh),
        SchemaObject::list(&mut upgraded)
    );
}

#[test]
fn fresh_defaults_are_complete_and_documents_match_sql_membership() {
    use crate::schema::{channel_kinds, quests, settings, spaces};
    let dir = tempfile::tempdir().unwrap();
    let mut conn = try_open_db_at_path(&dir.path().join("fini.db")).unwrap();
    let docs = LoroSpaceDocDataSource::new(dir.path()).unwrap();
    let mut rows = docs.list_spaces().unwrap();
    rows.sort_by(|a, b| a.id.cmp(&b.id));
    let membership: Vec<(String, String, i64, String)> = spaces::table
        .order(spaces::id)
        .select((
            spaces::id,
            spaces::name,
            spaces::item_order,
            spaces::created_at,
        ))
        .load(&mut conn)
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|space| (
                space.id.clone(),
                space.name.clone(),
                space.created_at.clone()
            ))
            .collect::<Vec<_>>(),
        membership
            .iter()
            .map(|row| (row.0.clone(), row.1.clone(), row.3.clone()))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        rows.iter()
            .map(|space| (space.id.as_str(), space.name.as_str()))
            .collect::<Vec<_>>(),
        [("1", "Personal"), ("2", "Family"), ("3", "Work")]
    );
    assert_eq!(
        membership.iter().map(|row| row.2).collect::<Vec<_>>(),
        [0, 1, 2]
    );
    assert_eq!(
        quests::table.count().get_result::<i64>(&mut conn).unwrap(),
        0
    );
    for space in rows {
        assert!(docs.list_quests(&space.id).unwrap().is_empty());
        assert!(docs.list_occurrences(&space.id).unwrap().is_empty());
        assert_eq!(space.created_at, membership[0].3);
    }
    let values: Vec<(String, String)> = settings::table.load(&mut conn).unwrap();
    assert_eq!(values, [("theme".into(), "system".into())]);
    let kinds: Vec<String> = channel_kinds::table
        .select(channel_kinds::code)
        .order(channel_kinds::code)
        .load(&mut conn)
        .unwrap();
    assert_eq!(kinds, ["bluetooth", "network"]);
    for object in SchemaObject::list(&mut conn).into_iter().filter(|row| {
        row.kind == "table"
            && !["spaces", "settings", "channel_kinds", "sqlite_sequence"]
                .contains(&row.name.as_str())
    }) {
        let count: i64 = diesel::select(diesel::dsl::sql::<diesel::sql_types::BigInt>(&format!(
            "(SELECT COUNT(*) FROM \"{}\")",
            object.name
        )))
        .get_result(&mut conn)
        .unwrap();
        assert_eq!(count, 0, "{} starts empty", object.name);
    }
}

#[test]
fn versioned_database_with_no_rows_still_uses_the_import() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fini.db");
    let mut conn = open_prior_db(&path, "00000000000031");
    conn.batch_execute("DELETE FROM spaces").unwrap();
    drop(conn);
    let _guard = HistoricalMigrations::reject();
    let error = try_open_db_at_path(&path).err().unwrap();
    assert!(error.contains("historical SQL import 32"), "{error}");
}

#[test]
fn record_before_publication_preserves_the_original_seed() {
    let fixture = InterruptedStart::new(false);
    let _guard = HistoricalMigrations::reject();
    let mut conn = try_open_db_at_path(&fixture.path()).unwrap();
    let timestamps: Vec<String> = crate::schema::spaces::table
        .select(crate::schema::spaces::created_at)
        .load(&mut conn)
        .unwrap();
    assert_eq!(timestamps, ["2025-01-02T03:04:05Z"; 3]);
    let docs = LoroSpaceDocDataSource::new(fixture.dir.path()).unwrap();
    assert!(docs
        .list_spaces()
        .unwrap()
        .iter()
        .all(|space| space.created_at == timestamps[0]));
    assert!(SpaceDocsImport::ownership_record(&fixture.path())
        .unwrap()
        .is_none());
}

#[test]
fn published_documents_before_sql_commit_keep_their_bytes() {
    let fixture = InterruptedStart::new(true);
    let _guard = HistoricalMigrations::reject();
    drop(try_open_db_at_path(&fixture.path()).unwrap());
    SpaceDocsImport::compare_files(&fixture.dir.path().join("spaces"), &fixture.record).unwrap();
    assert!(SpaceDocsImport::ownership_record(&fixture.path())
        .unwrap()
        .is_none());
    let docs = LoroSpaceDocDataSource::new(fixture.dir.path()).unwrap();
    assert!(docs
        .list_spaces()
        .unwrap()
        .iter()
        .all(|space| space.created_at == "2025-01-02T03:04:05Z"));
}

#[test]
fn ordinary_reopen_preserves_document_edits_and_local_settings() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fini.db");
    let mut conn = try_open_db_at_path(&path).unwrap();
    let docs = LoroSpaceDocDataSource::new(dir.path()).unwrap();
    let mut personal = docs
        .list_spaces()
        .unwrap()
        .into_iter()
        .find(|space| space.id == "1")
        .unwrap();
    personal.name = "Changed".into();
    docs.update_space(&personal).unwrap();
    conn.batch_execute("UPDATE settings SET value = 'dark' WHERE key = 'theme'")
        .unwrap();
    let record =
        SpaceDocsImport::create_record(&path, &dir.path().join("spaces"), "unused").unwrap();
    drop(conn);
    drop(docs);
    let _guard = HistoricalMigrations::reject();
    let mut conn = try_open_db_at_path(&path).unwrap();
    SpaceDocsImport::compare_files(&dir.path().join("spaces"), &record).unwrap();
    let docs = LoroSpaceDocDataSource::new(dir.path()).unwrap();
    assert_eq!(
        docs.list_spaces()
            .unwrap()
            .into_iter()
            .find(|space| space.id == "1")
            .unwrap()
            .name,
        "Changed"
    );
    assert_eq!(
        crate::schema::settings::table
            .find("theme")
            .select(crate::schema::settings::value)
            .first::<String>(&mut conn)
            .unwrap(),
        "dark"
    );
}

#[test]
fn concurrent_openers_share_one_fresh_install() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fini.db");
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let path = path.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                let _guard = HistoricalMigrations::reject();
                barrier.wait();
                let mut conn = try_open_db_at_path(&path).unwrap();
                conn.applied_migrations().unwrap().len()
            })
        })
        .collect();
    for thread in threads {
        assert_eq!(
            thread.join().unwrap(),
            crate::services::db::embedded_migration_versions()
                .unwrap()
                .len()
        );
    }
    assert_eq!(
        LoroSpaceDocDataSource::new(dir.path())
            .unwrap()
            .list_spaces()
            .unwrap()
            .len(),
        3
    );
    assert!(SpaceDocsImport::ownership_record(&path).unwrap().is_none());
}

#[test]
fn changed_or_unowned_output_is_rejected_without_writes() {
    let fixture = InterruptedStart::new(true);
    let snapshot = fixture.dir.path().join("spaces/1/snapshot.bin");
    std::fs::write(&snapshot, b"changed").unwrap();
    assert!(try_open_db_at_path(&fixture.path()).is_err());
    assert_eq!(std::fs::read(&snapshot).unwrap(), b"changed");
    assert_eq!(
        SpaceDocsImport::ownership_record(&fixture.path()).unwrap(),
        Some(fixture.record.clone())
    );
    SpaceDocsImport::remove_record(&fixture.path(), &fixture.record).unwrap();
    let error = try_open_db_at_path(&fixture.path()).err().unwrap();
    assert!(error.contains("without an ownership record"), "{error}");
    assert_eq!(std::fs::read(snapshot).unwrap(), b"changed");
}

#[cfg(unix)]
#[test]
fn symlinked_output_is_rejected_without_writes() {
    let fixture = InterruptedStart::new(true);
    let snapshot = fixture.dir.path().join("spaces/1/snapshot.bin");
    let outside = fixture.dir.path().join("outside.bin");
    std::fs::rename(&snapshot, &outside).unwrap();
    std::os::unix::fs::symlink(&outside, &snapshot).unwrap();
    let bytes = std::fs::read(&outside).unwrap();
    let error = try_open_db_at_path(&fixture.path()).err().unwrap();
    assert!(error.contains("symlink"), "{error}");
    assert_eq!(std::fs::read(outside).unwrap(), bytes);
    assert!(std::fs::symlink_metadata(snapshot)
        .unwrap()
        .file_type()
        .is_symlink());
}

#[test]
fn invalid_fresh_seed_values_are_rejected() {
    for seed in [
        serde_json::Value::Null,
        serde_json::json!({}),
        serde_json::json!({"created_at":"not a date"}),
        serde_json::json!({"created_at":"2025-01-02T03:04:05+00:00"}),
        serde_json::json!({"created_at":"2025-01-02T03:04:05Z", "extra":true}),
    ] {
        let fixture = InterruptedStart::new(true);
        let mut record = fixture.record.clone();
        record["fresh_seed"] = seed;
        let record_path = fixture.dir.path().join(".fini-migration-32.json");
        std::fs::write(&record_path, serde_json::to_vec(&record).unwrap()).unwrap();
        assert!(try_open_db_at_path(&fixture.path()).is_err());
        SpaceDocsImport::compare_files(&fixture.dir.path().join("spaces"), &fixture.record)
            .unwrap();
        assert_eq!(
            std::fs::read(record_path).unwrap(),
            serde_json::to_vec(&record).unwrap()
        );
    }
}

#[test]
fn changed_seed_source_is_rejected_without_changing_published_documents() {
    let fixture = InterruptedStart::new(true);
    let mut record = fixture.record.clone();
    record["fresh_seed"]["created_at"] = serde_json::json!("2025-02-02T03:04:05Z");
    SpaceDocsImport::write_record(&fixture.path(), &record, Some(&fixture.record)).unwrap();
    let error = try_open_db_at_path(&fixture.path()).err().unwrap();
    assert!(error.contains("source rows differ"), "{error}");
    SpaceDocsImport::compare_files(&fixture.dir.path().join("spaces"), &fixture.record).unwrap();
}

#[test]
fn old_five_field_record_keeps_an_empty_database_on_the_historical_path() {
    for publish in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fini.db");
        let stage = tempfile::tempdir_in(dir.path()).unwrap();
        let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
        let mut record = None;
        let result: Result<(), String> = conn.write_transaction(|conn| {
            conn.run_pending_migrations(crate::services::db::Migrations::new(
                &stage.path().join("fini.db"),
            ))
            .map_err(|error| error.to_string())?;
            let next = SpaceDocsImport::create_record(
                &path,
                &stage.path().join("spaces"),
                &SpaceDocsImport::source_hash(conn)?,
            )?;
            assert_eq!(next.as_object().unwrap().len(), 5);
            SpaceDocsImport::write_record(&path, &next, None)?;
            if publish {
                std::fs::rename(stage.path().join("spaces"), dir.path().join("spaces")).unwrap();
            }
            record = Some(next);
            Err("test interruption before the old fresh SQL commit".into())
        });
        assert_eq!(
            result.unwrap_err(),
            "test interruption before the old fresh SQL commit"
        );
        assert!(conn.applied_migrations().unwrap().is_empty());
        super::set_pragmas(&mut conn).unwrap();
        drop(conn);
        drop(stage);
        let bytes = std::fs::read(&path).unwrap();
        let record_path = dir.path().join(".fini-migration-32.json");
        let record_bytes = std::fs::read(&record_path).unwrap();
        let _guard = HistoricalMigrations::reject();
        let error = try_open_db_at_path(&path).err().unwrap();
        assert!(error.contains("historical SQL migration 28"), "{error}");
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(std::fs::read(record_path).unwrap(), record_bytes);
        let record = record.unwrap();
        if publish {
            SpaceDocsImport::compare_files(&dir.path().join("spaces"), &record).unwrap();
        } else {
            assert!(!dir.path().join("spaces").exists());
        }
        assert_eq!(
            SpaceDocsImport::ownership_record(&path).unwrap(),
            Some(record)
        );
    }
}

#[test]
fn old_five_field_records_still_recover_the_sql_import() {
    for publish in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fini.db");
        let stage = tempfile::tempdir_in(dir.path()).unwrap();
        let mut conn = open_prior_db(&path, "00000000000031");
        conn.batch_execute("UPDATE spaces SET name = 'Existing' WHERE id = '1';
            INSERT INTO quests (id, space_id, title, description, created_at, updated_at) VALUES ('old-quest', '1', 'Keep quest', 'Keep description', '2025-01-02T03:04:05Z', '2025-01-02T03:04:05Z');
            INSERT INTO quest_occurrences (quest_id, period_key, status, closed_at) VALUES ('old-quest', '2025-01-03', 'completed', '2025-01-03T03:04:05Z');
            INSERT INTO reminders (id, quest_id, type, mm_offset) VALUES ('old-reminder', 'old-quest', 'relative', 10);
            INSERT INTO focus_history (id, quest_id, space_id, trigger) VALUES ('old-focus', 'old-quest', '1', 'manual');").unwrap();
        let mut record = None;
        let result: Result<(), String> = conn.write_transaction(|conn| {
            conn.run_pending_migrations(crate::services::db::Migrations::new(
                &stage.path().join("fini.db"),
            ))
            .unwrap();
            let next = SpaceDocsImport::create_record(
                &path,
                &stage.path().join("spaces"),
                &SpaceDocsImport::source_hash(conn)?,
            )?;
            assert_eq!(next.as_object().unwrap().len(), 5);
            SpaceDocsImport::write_record(&path, &next, None)?;
            record = Some(next);
            if publish {
                std::fs::rename(stage.path().join("spaces"), dir.path().join("spaces")).unwrap();
            }
            Err("test interruption".into())
        });
        assert!(result.is_err());
        drop(conn);
        drop(stage);
        let mut conn = try_open_db_at_path(&path).unwrap();
        if publish {
            let old = std::fs::read_dir(dir.path())
                .unwrap()
                .map(|entry| entry.unwrap().path().join("old-spaces"))
                .find(|folder| folder.is_dir())
                .unwrap();
            SpaceDocsImport::compare_files(&old, &record.unwrap()).unwrap();
        }
        let docs = LoroSpaceDocDataSource::new(dir.path()).unwrap();
        assert_eq!(
            docs.list_spaces()
                .unwrap()
                .into_iter()
                .find(|space| space.id == "1")
                .unwrap()
                .name,
            "Existing"
        );
        let quests = docs.list_quests("1").unwrap();
        assert_eq!(quests.len(), 1);
        assert_eq!(quests[0].id, "old-quest");
        assert_eq!(quests[0].title, "Keep quest");
        assert_eq!(quests[0].description.as_deref(), Some("Keep description"));
        let marks = docs.list_occurrences("1").unwrap();
        assert_eq!(marks.len(), 1);
        assert_eq!(marks[0].period_key, "2025-01-03");
        assert_eq!(marks[0].status.as_deref(), Some("completed"));
        assert_eq!(
            crate::schema::reminders::table
                .select(crate::schema::reminders::quest_id)
                .first::<String>(&mut conn)
                .unwrap(),
            "old-quest"
        );
        assert_eq!(
            crate::schema::focus_history::table
                .select(crate::schema::focus_history::quest_id)
                .first::<String>(&mut conn)
                .unwrap(),
            "old-quest"
        );
        assert!(SpaceDocsImport::ownership_record(&path).unwrap().is_none());
    }
}

#[test]
fn quest_documents_keep_updates_after_an_interruption() {
    use super::space_docs_import::QuestDocsImport;
    use loro::{ExportMode, LoroDoc};
    for step in [0, 1, 2, 3, 4] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fini.db");
        let mut conn = open_prior_db(&path, "00000000000031");
        conn.batch_execute("INSERT INTO quests (id, space_id, title) VALUES ('quest', '1', 'First title');
            INSERT INTO quest_occurrences (quest_id, period_key, status) VALUES ('quest', '2025-01-03', 'completed');
            INSERT INTO reminders (id, quest_id, type, mm_offset) VALUES ('reminder', 'quest', 'relative', 10);
            INSERT INTO notification_snoozes (reminder_id, fire_at_utc, created_at) VALUES ('reminder', '2030-01-01T00:05:00Z', '2030-01-01T00:00:00Z');").unwrap();
        conn.run_pending_migrations(super::Migrations::new(&path).through_space_docs())
            .unwrap();
        let live_spaces = dir.path().join("spaces");
        let live_quests = dir.path().join("quests");
        let snapshot = std::fs::read(live_spaces.join("1/snapshot.bin")).unwrap();
        let doc = LoroDoc::new();
        doc.import(&snapshot).unwrap();
        let before = doc.oplog_vv();
        doc.get_map("meta")
            .insert("name", "New space name")
            .unwrap();
        let quest = doc.get_map("quests").ensure_mergeable_map("quest").unwrap();
        quest.insert("title", "New quest title").unwrap();
        quest.insert("deleted_at", "2025-01-04T00:00:00Z").unwrap();
        let update = doc.export(ExportMode::updates(&before)).unwrap();
        std::fs::write(live_spaces.join("1/updates/123-0.bin"), &update).unwrap();
        let mut folder = None;
        if step > 0 {
            let import = QuestDocsImport::new(&path);
            let record = conn
                .write_transaction(|conn| import.write_record(conn))
                .unwrap();
            let files = dir.path().join(&record.folder);
            if step >= 2 {
                std::fs::rename(&live_spaces, files.join("old-spaces")).unwrap();
            }
            if step >= 3 {
                std::fs::rename(files.join("quests"), &live_quests).unwrap();
            }
            if step >= 4 {
                std::fs::rename(files.join("spaces"), &live_spaces).unwrap();
            }
            folder = Some(files);
        }
        drop(conn);
        let mut conn = try_open_db_at_path(&path).unwrap();
        let docs = LoroSpaceDocDataSource::new(dir.path()).unwrap();
        assert_eq!(docs.space("1").unwrap().name, "New space name");
        let quests = docs.list_quests("1").unwrap();
        assert_eq!(quests.len(), 1);
        assert_eq!(quests[0].id, "quest");
        assert_eq!(quests[0].title, "New quest title");
        assert_eq!(
            quests[0].deleted_at.as_deref(),
            Some("2025-01-04T00:00:00Z")
        );
        let marks = docs.list_occurrences("1").unwrap();
        assert_eq!(marks.len(), 1);
        assert_eq!(marks[0].quest_id, "quest");
        assert_eq!(marks[0].period_key, "2025-01-03");
        assert_eq!(marks[0].status.as_deref(), Some("completed"));
        assert_eq!(
            crate::schema::reminders::table
                .select(crate::schema::reminders::quest_id)
                .first::<String>(&mut conn)
                .unwrap(),
            "quest"
        );
        assert_eq!(
            crate::schema::notification_snoozes::table
                .select(crate::schema::notification_snoozes::reminder_id)
                .first::<String>(&mut conn)
                .unwrap(),
            "reminder"
        );
        assert!(!dir.path().join(".fini-migration-33.json").exists());
        if let Some(folder) = folder {
            assert_eq!(
                std::fs::read(folder.join("old-spaces/1/snapshot.bin")).unwrap(),
                snapshot
            );
            assert_eq!(
                std::fs::read(folder.join("old-spaces/1/updates/123-0.bin")).unwrap(),
                update
            );
        }
    }
}

#[test]
fn migration_33_keeps_shared_quest_edits() {
    use crate::models::ChannelKind;
    use crate::repositories::space_doc_data_source::SpacePeer;
    use crate::repositories::{DbDataSource, DieselDbDataSource, QuestRepository};
    use crate::services::db::DbPool;
    use loro::{ExportMode, LoroDoc};
    use std::sync::Arc;

    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let profiles = dirs.each_ref().map(|dir| {
        let path = dir.path().join("fini.db");
        let mut conn = open_prior_db(&path, "00000000000031");
        conn.batch_execute(
            "INSERT INTO quests (id, space_id, title) VALUES ('shared', '1', 'First title');
             INSERT INTO quests (id, space_id, title) VALUES ('unknown', '2', 'Old quest');
             INSERT INTO paired_devices (peer_device_id, display_name, paired_at, endpoint_id)
                VALUES ('peer', 'Peer', '2025-01-01T00:00:00Z', 'peer-key');
             INSERT INTO pair_space_mappings (peer_device_id, space_id, enabled_at, last_synced_at)
                VALUES ('peer', '1', '2025-01-01T00:00:00Z', '2025-01-01T00:00:00Z');
             INSERT INTO channels (device_id, channel_kind, enabled, configured_at)
                VALUES ('peer', 'network', 1, '2025-01-01T00:00:00Z');",
        )
        .unwrap();
        conn.run_pending_migrations(super::Migrations::new(&path).through_space_docs())
            .unwrap();
        let file = dir.path().join("spaces/2/snapshot.bin");
        let doc = LoroDoc::new();
        doc.import(&std::fs::read(&file).unwrap()).unwrap();
        doc.get_map("quests")
            .ensure_mergeable_map("unknown")
            .unwrap()
            .insert("deleted_at", "2000-01-01T00:00:00Z")
            .unwrap();
        std::fs::write(file, doc.export(ExportMode::Snapshot).unwrap()).unwrap();
        drop(conn);
        path
    });
    std::fs::copy(
        dirs[0].path().join("spaces/1/snapshot.bin"),
        dirs[1].path().join("spaces/1/snapshot.bin"),
    )
    .unwrap();
    let [(db_a, a), (db_b, b)] = profiles.each_ref().map(|path| {
        let db: Arc<dyn DbDataSource> =
            Arc::new(DieselDbDataSource::new(DbPool::open_for_test(path)));
        let docs = Arc::new(LoroSpaceDocDataSource::new(path.parent().unwrap()).unwrap());
        docs.set_local_data(db.clone());
        (db, docs)
    });
    let a_rows = db_a.read(|db| db.quest_spaces(Some("1"))).unwrap();
    let b_rows = db_b.read(|db| db.quest_spaces(Some("1"))).unwrap();
    assert_eq!(a_rows.len(), 1);
    assert_eq!(a_rows, b_rows);
    assert!(!a_rows[0].3);
    for (db, docs) in [(&db_a, &a), (&db_b, &b)] {
        let quests = QuestRepository::new(docs.clone(), db.clone());
        let old = quests.find_stored("unknown").unwrap().unwrap();
        assert!(old.deleted_at.is_some());
        assert!(quests.purge().unwrap().is_empty());
        assert_eq!(quests.find_stored("unknown").unwrap(), Some(old));
    }

    let peer = SpacePeer {
        device_id: "peer",
        key: "peer-key",
        kind: ChannelKind::Network,
        local_key: "local-key",
    };
    let exchange = |from: &LoroSpaceDocDataSource, to: &LoroSpaceDocDataSource| {
        let vector = to.version_vector("1").unwrap();
        let (version, bytes) = from.export_peer_updates("1", &vector).unwrap();
        assert!(!bytes.is_empty());
        assert!(from
            .record_space_device(
                "1",
                &version,
                peer.device_id,
                peer.key,
                peer.kind,
                peer.local_key,
            )
            .unwrap());
        to.import_peer_updates("1", &bytes, &peer).unwrap().unwrap();
    };
    let mut quest = a.get_quest("shared").unwrap().unwrap();
    quest.title = "New title".into();
    a.update_quest("1", &quest).unwrap();
    exchange(&a, &b);
    let mut quest = b.get_quest("shared").unwrap().unwrap();
    assert_eq!(quest.title, "New title");
    quest.description = Some("A note".into());
    b.update_quest("1", &quest).unwrap();
    exchange(&b, &a);
    assert_eq!(a.get_quest("shared").unwrap(), Some(quest));
    assert!(b
        .compare_peer_vector("1", &a.version_vector("1").unwrap())
        .unwrap()
        .unwrap());
    assert_eq!(db_a.read(|db| db.quest_spaces(Some("1"))).unwrap(), a_rows);
    assert_eq!(db_b.read(|db| db.quest_spaces(Some("1"))).unwrap(), a_rows);
}

#[test]
fn migration_33_keeps_recovery_out_of_peer_data() {
    use crate::models::ChannelKind;
    use crate::repositories::space_doc_data_source::SpacePeer;
    use crate::repositories::{DbDataSource, DieselDbDataSource};
    use std::sync::Arc;

    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let [sender, receiver] = dirs.each_ref().map(|dir| {
        let path = dir.path().join("fini.db");
        let mut conn = open_prior_db(&path, "00000000000031");
        conn.batch_execute(
            "INSERT INTO quests (id, space_id, title) VALUES ('duplicate', '1', 'Do not share');
             INSERT INTO paired_devices (peer_device_id, display_name, paired_at, endpoint_id)
                VALUES ('peer', 'Peer', '2025-01-01T00:00:00Z', 'peer-key');
             INSERT INTO pair_space_mappings (peer_device_id, space_id, enabled_at, last_synced_at)
                VALUES ('peer', '1', '2025-01-01T00:00:00Z', '2025-01-01T00:00:00Z');
             INSERT INTO channels (device_id, channel_kind, enabled, configured_at)
                VALUES ('peer', 'network', 1, '2025-01-01T00:00:00Z');",
        )
        .unwrap();
        conn.run_pending_migrations(super::Migrations::new(&path).through_space_docs())
            .unwrap();
        path
    });
    let mut conn = SqliteConnection::establish(sender.to_str().unwrap()).unwrap();
    conn.batch_execute("INSERT INTO settings (key, value) VALUES ('quest.removed.1/duplicate', 'v32/1/duplicate');").unwrap();
    drop(conn);
    std::fs::copy(
        dirs[0].path().join("spaces/1/snapshot.bin"),
        dirs[0].path().join("spaces/2/snapshot.bin"),
    )
    .unwrap();
    let [(pool, a), (_, b)] = [sender, receiver].map(|path| {
        let pool = super::DbPool::open_for_test(&path);
        let db: Arc<dyn DbDataSource> = Arc::new(DieselDbDataSource::new(pool.clone()));
        let docs = LoroSpaceDocDataSource::new(path.parent().unwrap()).unwrap();
        docs.set_local_data(db);
        (pool, docs)
    });
    let recovered = pool.list_quest_recovery().unwrap();
    assert_eq!(recovered.len(), 1);
    let peer = SpacePeer {
        device_id: "peer",
        key: "peer-key",
        kind: ChannelKind::Network,
        local_key: "local-key",
    };
    let mut unrelated = b.get_quest("duplicate").unwrap().unwrap();
    unrelated.id = "unrelated".into();
    unrelated.title = "Shared quest without duplicate copies".into();
    b.create_quest("1", &unrelated).unwrap();
    let (_, bytes) = b.export_peer_updates("1", &[]).unwrap();
    a.import_peer_updates("1", &bytes, &peer).unwrap().unwrap();
    assert_eq!(a.get_quest("duplicate").unwrap(), None);
    assert_eq!(a.get_quest("unrelated").unwrap(), Some(unrelated));
    assert_eq!(pool.list_quest_recovery().unwrap(), recovered);
    let (vector, bytes) = a.export_peer_updates("1", &[]).unwrap();
    for data in [vector, bytes] {
        let data: serde_json::Value = serde_json::from_slice(&data).unwrap();
        let quests = data[3].as_array().unwrap();
        assert_eq!(quests.len(), 1);
        assert_eq!(quests[0][0], "unrelated");
        assert_eq!(data[4], serde_json::json!([]));
    }
    assert!(pool.connection().batch_execute("INSERT INTO quest_spaces (quest_id, space_id, quest_number) VALUES ('duplicate', '1', 'v32/1/duplicate');").is_err());
}

#[test]
fn read_selected_space_status() {
    use crate::models::{ListQuestsInput, QuestFilter, UpdateSpaceInput};
    use crate::repositories::{
        DbDataSource, DieselDbDataSource, QuestRepository, SpaceLoadState, SpaceRepository,
    };
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let pool = super::DbPool::open_for_test(&dir.path().join("fini.db"));
    let db: Arc<dyn DbDataSource> = Arc::new(DieselDbDataSource::new(pool));
    let docs = Arc::new(LoroSpaceDocDataSource::new(dir.path()).unwrap());
    let spaces = SpaceRepository::new(docs, db.clone());
    spaces
        .update(
            "1",
            UpdateSpaceInput {
                name: Some("Home".into()),
                item_order: None,
            },
        )
        .unwrap();

    let docs = Arc::new(LoroSpaceDocDataSource::new(dir.path()).unwrap());
    let quests = QuestRepository::new(docs.clone(), db);
    assert!(matches!(
        docs.space_status("1").unwrap().state,
        SpaceLoadState::Unloaded
    ));
    let input = ListQuestsInput {
        filter: QuestFilter {
            space_ids: vec!["1".into()],
            ..QuestFilter::default()
        },
        ..ListQuestsInput::default()
    };
    assert!(quests.list(input).unwrap().is_empty());
    let status = docs.space_status("1").unwrap();
    assert!(matches!(status.state, SpaceLoadState::Ready));
    assert_eq!(status.name.as_deref(), Some("Home"));
    assert!(matches!(
        docs.space_status("3").unwrap().state,
        SpaceLoadState::Unloaded
    ));
}

#[test]
fn read_space_status_after_rollback() {
    use crate::models::CreateSpaceInput;
    use crate::repositories::{DbDataSource, DieselDbDataSource, LocalWrite, SpaceRepository};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let pool = super::DbPool::open_for_test(&dir.path().join("fini.db"));
    let db: Arc<dyn DbDataSource> = Arc::new(DieselDbDataSource::new(pool));
    let docs = Arc::new(LoroSpaceDocDataSource::new(dir.path()).unwrap());
    let spaces = SpaceRepository::new(docs.clone(), db.clone());
    let space = spaces
        .create(CreateSpaceInput {
            name: "Home".into(),
            item_order: 4,
        })
        .unwrap();
    let id = &space.id;
    assert_eq!(docs.space_status(id).unwrap().name.as_deref(), Some("Home"));

    let result: Result<(), _> = db.write_transaction(|db| {
        docs.update_space_in(id, "Office", db)?;
        assert_eq!(docs.space_in(id, db)?.name, "Office");
        assert_eq!(docs.space_status(id)?.name.as_deref(), Some("Home"));
        db.write(LocalWrite::DeleteSpace(id.clone()))?;
        assert!(docs.space_in(id, db).is_err());
        assert_eq!(docs.space_status(id)?.name.as_deref(), Some("Home"));
        Err("Cancel the space changes".into())
    });
    assert_eq!(result.unwrap_err(), "Cancel the space changes");
    assert_eq!(docs.space_status(id).unwrap().name.as_deref(), Some("Home"));
    assert_eq!(spaces.get(id).unwrap().name, "Home");
    assert!(spaces.delete(id).unwrap().is_empty());
    assert!(spaces.status().unwrap().iter().all(|row| &row.id != id));
}

#[test]
fn read_space_status_after_old_session() {
    use crate::models::UpdateSpaceInput;
    use crate::repositories::{DbDataSource, DieselDbDataSource, SpaceRepository};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let pool = super::DbPool::open(&dir.path().join("fini.db")).unwrap();
    let db: Arc<dyn DbDataSource> = Arc::new(DieselDbDataSource::new(pool));
    let docs = Arc::new(LoroSpaceDocDataSource::new(dir.path()).unwrap());
    let spaces = SpaceRepository::new(docs.clone(), db.clone());
    db.read(|old| {
        assert_eq!(docs.space_in("1", old)?.name, "Personal");
        spaces.update(
            "1",
            UpdateSpaceInput {
                name: Some("Home".into()),
                item_order: None,
            },
        )?;
        assert_eq!(docs.space_status("1")?.name.as_deref(), Some("Home"));
        assert_eq!(docs.space_in("1", old)?.name, "Personal");
        Ok(())
    })
    .unwrap();
    assert_eq!(
        docs.space_status("1").unwrap().name.as_deref(),
        Some("Home")
    );
}

#[test]
fn retry_space_status_after_invalid_snapshot() {
    use crate::models::UpdateSpaceInput;
    use crate::repositories::{
        DbDataSource, DieselDbDataSource, LocalWrite, SpaceLoadState, SpaceRepository,
    };
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let pool = super::DbPool::open_for_test(&dir.path().join("fini.db"));
    let db: Arc<dyn DbDataSource> = Arc::new(DieselDbDataSource::new(pool));
    let docs = Arc::new(LoroSpaceDocDataSource::new(dir.path()).unwrap());
    let spaces = SpaceRepository::new(docs.clone(), db.clone());
    let space = spaces
        .update(
            "1",
            UpdateSpaceInput {
                name: Some("Home".into()),
                item_order: None,
            },
        )
        .unwrap();
    let bytes = db.read(|db| db.space_snapshot("1")).unwrap().unwrap();
    let wrong = std::fs::read(dir.path().join("spaces/2/snapshot.bin")).unwrap();
    db.write_transaction(|db| db.write(LocalWrite::SpaceSnapshot(space.clone(), wrong)))
        .unwrap();

    let error = "space document format or id does not match";
    assert!(spaces.list_quests("1").unwrap_err().contains(error));
    let status = docs.space_status("1").unwrap();
    assert!(matches!(status.state, SpaceLoadState::Failed));
    assert!(status.name.is_none());
    assert!(status.error.unwrap().contains(error));
    assert!(spaces.start("1").unwrap_err().contains(error));
    assert!(matches!(
        docs.space_status("2").unwrap().state,
        SpaceLoadState::Unloaded
    ));

    db.write_transaction(|db| db.write(LocalWrite::SpaceSnapshot(space, bytes)))
        .unwrap();
    std::fs::remove_file(dir.path().join("spaces/1/snapshot.bin")).unwrap();
    spaces.start("1").unwrap();
    assert_eq!(
        docs.space_status("1").unwrap().name.as_deref(),
        Some("Home")
    );
    docs.close();
    let status = docs.space_status("1").unwrap();
    assert!(matches!(status.state, SpaceLoadState::Failed));
    assert_eq!(status.error.as_deref(), Some("space source is closed"));
    assert!(spaces.start("1").is_err());
}

#[test]
fn read_space_status_during_snapshot_read() {
    use crate::repositories::{
        DbDataSource, DbSession, DieselDbDataSource, SpaceLoadState, SpaceRepository,
    };
    use std::sync::{mpsc, Arc, Mutex};
    use std::time::Duration;

    struct DbWithReadWait {
        db: DieselDbDataSource,
        wait: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    }

    impl DbDataSource for DbWithReadWait {
        fn read_session(
            &self,
            work: &mut dyn FnMut(&mut dyn DbSession) -> Result<(), String>,
        ) -> Result<(), String> {
            let mut wait = self.wait.lock().unwrap().take();
            self.db.read_session(&mut |db| {
                if let Some((entered, release)) = wait.take() {
                    assert!(db.space_snapshot("1")?.is_none());
                    entered.send(()).unwrap();
                    release.recv_timeout(Duration::from_secs(10)).unwrap();
                }
                work(db)
            })
        }

        fn write_session(
            &self,
            work: &mut dyn FnMut(&mut dyn DbSession) -> Result<(), String>,
        ) -> Result<(), String> {
            self.db.write_session(work)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let (entered, read) = mpsc::channel();
    let (release, done) = mpsc::channel();
    let pool = super::DbPool::open(&dir.path().join("fini.db")).unwrap();
    let db = Arc::new(DbWithReadWait {
        db: DieselDbDataSource::new(pool),
        wait: Mutex::new(Some((entered, done))),
    });
    let docs = Arc::new(LoroSpaceDocDataSource::new(dir.path()).unwrap());
    let spaces = SpaceRepository::new(docs.clone(), db);
    let load = std::thread::spawn({
        let docs = docs.clone();
        move || docs.start_space("1")
    });
    read.recv_timeout(Duration::from_secs(5)).unwrap();
    let (send, receive) = mpsc::channel();
    let catalog = std::thread::spawn(move || send.send(spaces.status()).unwrap());
    let status = receive.recv_timeout(Duration::from_secs(5));
    release.send(()).unwrap();
    load.join().unwrap().unwrap();
    catalog.join().unwrap();
    let status = status.unwrap().unwrap();
    assert!(status
        .iter()
        .any(|row| row.id == "1" && matches!(row.state, SpaceLoadState::Loading)));
    assert!(status
        .iter()
        .any(|row| row.id == "3" && matches!(row.state, SpaceLoadState::Unloaded)));
    assert_eq!(
        docs.space_status("1").unwrap().name.as_deref(),
        Some("Personal")
    );
}

#[test]
fn read_peer_quest_after_local_space_deletion() {
    use crate::models::{ChannelKind, Space};
    use crate::repositories::space_doc_data_source::{QuestDevice, SpacePeer};
    use crate::repositories::{
        DbDataSource, DeviceRepository, DieselDbDataSource, LocalWrite, SpaceRepository,
    };
    use crate::services::db::DbPool;

    for read_file in [false, true] {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let [(source_db, source, source_spaces), (target_db, target, target_spaces)] =
            dirs.each_ref().map(|dir| {
                let db: std::sync::Arc<dyn DbDataSource> = std::sync::Arc::new(
                    DieselDbDataSource::new(DbPool::open_for_test(&dir.path().join("fini.db"))),
                );
                let docs = std::sync::Arc::new(LoroSpaceDocDataSource::new(dir.path()).unwrap());
                let spaces = SpaceRepository::new(docs.clone(), db.clone());
                (db, docs, spaces)
            });
        let space = Space {
            id: "peer-space".into(),
            name: "Peer space".into(),
            item_order: 4,
            created_at: "2026-01-01T00:00:00Z".into(),
        };
        source_spaces.create_space(&space).unwrap();
        target_spaces.create_space(&space).unwrap();
        let input: crate::models::CreateQuestInput = serde_json::from_value(
            serde_json::json!({"title": "Peer title", "space_id": space.id}),
        )
        .unwrap();
        let quests = crate::repositories::QuestRepository::new(source.clone(), source_db);
        let quest = quests.create(input).unwrap();
        let peer = SpacePeer {
            device_id: "peer",
            key: "peer-key",
            kind: ChannelKind::Network,
            local_key: "local-key",
        };
        let target_path = dirs[1].path();
        let mut conn =
            SqliteConnection::establish(target_path.join("fini.db").to_str().unwrap()).unwrap();
        conn.batch_execute(
            "INSERT INTO paired_devices (peer_device_id, display_name, paired_at, endpoint_id)
                VALUES ('peer', 'Peer', '2026-01-01T00:00:00Z', 'peer-key');
             INSERT INTO channels (device_id, channel_kind, enabled, configured_at)
                VALUES ('peer', 'network', 1, '2026-01-01T00:00:00Z');",
        )
        .unwrap();
        let mappings = crate::repositories::SpaceMappingRepository::new(target_db.clone());
        mappings
            .start(peer.device_id, std::slice::from_ref(&space.id))
            .unwrap();
        let bytes = source.export_updates(&space.id, &[]).unwrap();
        target
            .import_peer_updates(&space.id, &bytes, &peer)
            .unwrap()
            .unwrap();
        let rows = target_db
            .read(|db| db.quest_spaces(Some(&space.id)))
            .unwrap();
        let [(_, _, number, _)] = rows.as_slice() else {
            panic!("The peer must have one quest in the space.");
        };
        assert!(target
            .accept_quest_device(
                &QuestDevice {
                    device_id: peer.device_id.into(),
                    quest_id: quest.id.clone(),
                    space_id: space.id.clone(),
                    quest_number: number.clone(),
                },
                &peer
            )
            .unwrap());
        let mut edited = quest.clone();
        edited.title = "Local title".into();
        target.update_quest(&space.id, &edited).unwrap();
        let target_before = target.version_vector(&space.id).unwrap();
        let snapshot = target_db
            .read(|db| db.quest_snapshot(&quest.id))
            .unwrap()
            .unwrap();
        let path = target_path
            .join("quests")
            .join(&quest.id)
            .join("updates/old.bin");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &snapshot).unwrap();
        if read_file {
            diesel::update(crate::schema::quest_spaces::table.find(&quest.id))
                .set(crate::schema::quest_spaces::native_snapshot.eq::<Option<Vec<u8>>>(None))
                .execute(&mut conn)
                .unwrap();
        }
        target
            .import_peer_updates(&space.id, &bytes, &peer)
            .unwrap()
            .unwrap();
        assert_eq!(target.get_quest(&quest.id).unwrap(), Some(edited.clone()));
        assert_eq!(target.version_vector(&space.id).unwrap(), target_before);
        let other = crate::repositories::QuestRepository::new(target.clone(), target_db.clone());
        let other = other
            .create(
                serde_json::from_value(
                    serde_json::json!({"title": "Other quest", "space_id": "1"}),
                )
                .unwrap(),
            )
            .unwrap();
        let other_before = target.version_vector("1").unwrap();

        conn.batch_execute(
            "CREATE TABLE keep_space (id TEXT REFERENCES spaces(id) DEFERRABLE INITIALLY DEFERRED);
             INSERT INTO keep_space VALUES ('peer-space');",
        )
        .unwrap();
        let error = target_spaces.delete(&space.id).unwrap_err();
        assert!(error.contains("FOREIGN KEY"), "{error}");
        assert_eq!(target.get_quest(&quest.id).unwrap(), Some(edited));
        assert_eq!(target.version_vector(&space.id).unwrap(), target_before);
        assert_eq!(std::fs::read(&path).unwrap(), snapshot);
        conn.batch_execute("DROP TABLE keep_space;").unwrap();

        assert_eq!(target_spaces.delete(&space.id).unwrap().len(), 1);
        assert!(target.get_quest(&quest.id).unwrap().is_none());
        target_spaces.create_space(&space).unwrap();
        assert!(target
            .import_peer_updates(&space.id, &bytes, &peer)
            .unwrap()
            .is_err());
        mappings
            .start(peer.device_id, std::slice::from_ref(&space.id))
            .unwrap();

        let target_before = target.version_vector(&space.id).unwrap();
        let devices = DeviceRepository::new(target_db.clone());
        let changed_peer = SpacePeer {
            key: "other-key",
            ..peer
        };
        devices
            .update(peer.device_id, "Peer", Some(changed_peer.key))
            .unwrap();
        assert_eq!(
            target
                .import_peer_updates(&space.id, &bytes, &changed_peer)
                .unwrap()
                .unwrap_err(),
            "The peer cannot add this quest again."
        );
        devices
            .update(peer.device_id, "Peer", Some(peer.key))
            .unwrap();

        let mut changed: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        changed[3][0][1] = serde_json::Value::String(uuid::Uuid::new_v4().to_string());
        let changed = serde_json::to_vec(&changed).unwrap();
        assert_eq!(
            target
                .import_peer_updates(&space.id, &changed, &peer)
                .unwrap()
                .unwrap_err(),
            "The peer cannot add this quest again."
        );

        let removed = format!("quest.removed.{}", quest.id);
        target_db
            .write_transaction(|db| db.write(LocalWrite::Setting(removed.clone(), "1".into())))
            .unwrap();
        target
            .import_peer_updates(&space.id, &bytes, &peer)
            .unwrap()
            .unwrap();
        assert!(target.get_quest(&quest.id).unwrap().is_none());
        diesel::delete(crate::schema::settings::table.find(&removed))
            .execute(&mut conn)
            .unwrap();
        conn.batch_execute(
            "CREATE TABLE keep_space (id TEXT REFERENCES spaces(id) DEFERRABLE INITIALLY DEFERRED);
             CREATE TRIGGER keep_quest AFTER INSERT ON quest_spaces WHEN NEW.space_id = 'peer-space'
             BEGIN INSERT INTO keep_space VALUES (NEW.quest_id); END;",
        )
        .unwrap();
        let error = target
            .import_peer_updates(&space.id, &bytes, &peer)
            .unwrap_err();
        assert!(error.contains("FOREIGN KEY"), "{error}");
        assert!(target.get_quest(&quest.id).unwrap().is_none());
        assert_eq!(target.version_vector(&space.id).unwrap(), target_before);
        assert_eq!(std::fs::read(&path).unwrap(), snapshot);
        conn.batch_execute("DROP TRIGGER keep_quest; DROP TABLE keep_space;")
            .unwrap();

        if read_file {
            std::fs::write(&path, b"Invalid quest document").unwrap();
        }
        target
            .import_peer_updates(&space.id, &bytes, &peer)
            .unwrap()
            .unwrap();
        assert_eq!(target.get_quest(&quest.id).unwrap(), Some(quest));
        assert_eq!(
            target.version_vector(&space.id).unwrap(),
            source.version_vector(&space.id).unwrap()
        );
        assert_eq!(target.get_quest(&other.id).unwrap(), Some(other));
        assert_eq!(target.version_vector("1").unwrap(), other_before);
    }
}

#[test]
fn migration_33_keeps_changed_source_and_output_files() {
    use super::space_docs_import::QuestDocsImport;
    for change in [
        "source rows",
        "source files",
        "output files",
        "quest folder",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fini.db");
        let mut conn = open_prior_db(&path, "00000000000031");
        conn.run_pending_migrations(super::Migrations::new(&path).through_space_docs())
            .unwrap();
        let record_path = dir.path().join(".fini-migration-33.json");
        let snapshot = dir.path().join("spaces/1/snapshot.bin");
        let original = std::fs::read(&snapshot).unwrap();
        let changed = if change == "quest folder" {
            let quests = dir.path().join("quests");
            std::fs::create_dir(&quests).unwrap();
            Some(quests.join("existing"))
        } else {
            let import = QuestDocsImport::new(&path);
            let record = conn
                .write_transaction(|conn| import.write_record(conn))
                .unwrap();
            let folder = dir.path().join(record.folder);
            match change {
                "source rows" => {
                    conn.batch_execute("UPDATE spaces SET name = 'Changed' WHERE id = '1';")
                        .unwrap();
                    None
                }
                "source files" => Some(dir.path().join("spaces/1/updates/changed.bin")),
                _ => Some(folder.join("spaces/1/updates/changed.bin")),
            }
        };
        if let Some(file) = &changed {
            std::fs::write(file, b"keep this file").unwrap();
        }
        let record_bytes = std::fs::read(&record_path).ok();
        drop(conn);
        let error = try_open_db_at_path(&path).err().unwrap();
        assert!(
            error.contains("changed") || error.contains("exists without a migration record"),
            "{error}"
        );
        assert_eq!(std::fs::read(&record_path).ok(), record_bytes);
        assert_eq!(std::fs::read(snapshot).unwrap(), original);
        if let Some(file) = changed {
            assert_eq!(std::fs::read(file).unwrap(), b"keep this file");
        }
        let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
        assert_eq!(
            conn.applied_migrations()
                .unwrap()
                .into_iter()
                .max()
                .unwrap()
                .to_string(),
            "00000000000032"
        );
    }
}

#[test]
fn migration_33_does_not_replace_two_copies_with_one_quest() {
    for case in ["same", "different", "deleted", "moved"] {
        check_recovered_copies(case);
    }
}

fn check_recovered_copies(case: &str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fini.db");
    let mut conn = open_prior_db(&path, "00000000000031");
    conn.batch_execute(
        "INSERT INTO quests (id, space_id, title) VALUES ('quest', '1', 'First title');
         INSERT INTO quest_occurrences (quest_id, period_key, status)
            VALUES ('quest', '2026-01-01', 'completed');",
    )
    .unwrap();
    conn.run_pending_migrations(super::Migrations::new(&path).through_space_docs())
        .unwrap();
    drop(conn);
    let first = dir.path().join("spaces/1/snapshot.bin");
    let second = dir.path().join("spaces/2/snapshot.bin");
    let first_bytes = std::fs::read(&first).unwrap();
    let doc = loro::LoroDoc::new();
    doc.import(&first_bytes).unwrap();
    doc.get_map("meta").insert("name", "Family").unwrap();
    let quest = doc.get_map("quests").ensure_mergeable_map("quest").unwrap();
    let day = doc
        .get_map("occurrences")
        .ensure_mergeable_map("quest/2026-01-01")
        .unwrap();
    if case != "same" {
        quest.insert("title", "Other title").unwrap();
        day.insert("title", "Other occurrence").unwrap();
    }
    if matches!(case, "deleted" | "moved") {
        quest.insert("deleted_at", "2026-01-01T00:00:00Z").unwrap();
    }
    if case == "moved" {
        quest.insert("moved_to", "other-id").unwrap();
    }
    let second_bytes = doc.export(loro::ExportMode::Snapshot).unwrap();
    std::fs::write(&second, &second_bytes).unwrap();
    let pool = super::DbPool::open_for_test(&path);
    let recovered = pool.list_quest_recovery().unwrap();
    assert_eq!(recovered.len(), 1);
    let record = &recovered[0];
    let copy = &record["copies"];
    assert_eq!(copy.as_array().unwrap().len(), 2);
    assert_eq!(copy[0]["quest"]["space_id"], "1");
    assert_eq!(copy[1]["quest"]["space_id"], "2");
    assert_eq!(copy[0]["quest"]["title"], "First title");
    assert_eq!(
        copy[1]["quest"]["title"],
        if case == "same" {
            "First title"
        } else {
            "Other title"
        }
    );
    assert_eq!(copy[0]["occurrences"]["2026-01-01"]["status"], "completed");
    assert_eq!(
        copy[1]["occurrences"]["2026-01-01"]["title"],
        if case == "same" {
            serde_json::Value::Null
        } else {
            serde_json::json!("Other occurrence")
        }
    );
    let old = dir.path().join(record["source_folder"].as_str().unwrap());
    assert_eq!(
        std::fs::read(old.join("1/snapshot.bin")).unwrap(),
        first_bytes
    );
    assert_eq!(
        std::fs::read(old.join("2/snapshot.bin")).unwrap(),
        second_bytes
    );
    assert_eq!(
        crate::schema::quest_spaces::table
            .count()
            .get_result::<i64>(&mut pool.connection())
            .unwrap(),
        0
    );
    assert!(!dir.path().join(".fini-migration-33.json").exists());
    drop(pool);
    assert_eq!(
        super::DbPool::open_for_test(&path)
            .list_quest_recovery()
            .unwrap(),
        recovered
    );
}

#[test]
fn migration_33_does_not_select_a_duplicate_move_destination() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fini.db");
    let mut conn = open_prior_db(&path, "00000000000031");
    conn.batch_execute(
        "INSERT INTO quests (id, space_id, title) VALUES
            ('quest', '1', 'Live quest'), ('old-quest', '2', 'Moved quest');",
    )
    .unwrap();
    conn.run_pending_migrations(super::Migrations::new(&path).through_space_docs())
        .unwrap();
    drop(conn);
    let first = dir.path().join("spaces/1/snapshot.bin");
    let second = dir.path().join("spaces/2/snapshot.bin");
    let first_bytes = std::fs::read(&first).unwrap();

    let doc = loro::LoroDoc::new();
    doc.import(&std::fs::read(&second).unwrap()).unwrap();
    let quests = doc.get_map("quests");
    let first_doc = loro::LoroDoc::new();
    first_doc.import(&first_bytes).unwrap();
    let original = first_doc
        .get_map("quests")
        .ensure_mergeable_map("quest")
        .unwrap();
    let copy = quests.ensure_mergeable_map("quest").unwrap();
    for key in [
        "title",
        "status",
        "energy",
        "priority",
        "order_rank",
        "created_at",
        "updated_at",
    ] {
        match original.get(key).unwrap() {
            loro::ValueOrContainer::Value(value) => copy.insert(key, value).unwrap(),
            loro::ValueOrContainer::Container(loro::Container::Text(text)) => {
                copy.insert(key, text.to_string()).unwrap();
            }
            _ => panic!("Expected a quest value for {key}."),
        }
    }
    for id in ["quest", "old-quest"] {
        quests
            .ensure_mergeable_map(id)
            .unwrap()
            .insert("deleted_at", "2026-01-01T00:00:00Z")
            .unwrap();
    }
    quests
        .ensure_mergeable_map("old-quest")
        .unwrap()
        .insert("moved_to", "quest")
        .unwrap();
    let second_bytes = doc.export(loro::ExportMode::Snapshot).unwrap();
    std::fs::write(&second, &second_bytes).unwrap();
    let pool = super::DbPool::open_for_test(&path);
    let rows = pool.list_quest_recovery().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["quest_id"], "old-quest");
    assert_eq!(rows[0]["copies"][0]["quest"]["moved_to"], "quest");
    assert_eq!(rows[1]["quest_id"], "quest");
    assert_eq!(rows[1]["copies"].as_array().unwrap().len(), 2);
    let old = dir.path().join(rows[1]["source_folder"].as_str().unwrap());
    assert_eq!(
        std::fs::read(old.join("1/snapshot.bin")).unwrap(),
        first_bytes
    );
    assert_eq!(
        std::fs::read(old.join("2/snapshot.bin")).unwrap(),
        second_bytes
    );
    assert_eq!(
        crate::schema::quest_spaces::table
            .count()
            .get_result::<i64>(&mut pool.connection())
            .unwrap(),
        0
    );
    assert!(!dir.path().join(".fini-migration-33.json").exists());
}

#[test]
fn migration_33_keeps_the_live_quest_and_the_deleted_copy() {
    check_deleted_quest_copy(false);
}

#[test]
fn migration_33_does_not_select_a_copy_with_a_reminder() {
    check_deleted_quest_copy(true);
}

#[test]
fn recovery_stops_only_old_alarms_once() {
    use crate::services::notification::stop_recovered_alarms_with;
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("fini.db");
    let pool = super::DbPool::open_for_test(&path);
    pool.connection().batch_execute(
        "INSERT INTO reminders (id, quest_id, type, mm_offset, scheduled_notification_id)
          VALUES ('live', 'other', 'relative', 10, '123');
         INSERT INTO quest_recovery (quest_id, data) VALUES ('duplicate',
          '{\"reminders\":[{\"id\":\"old\",\"quest_id\":\"duplicate\",\"kind\":\"relative\",\"mm_offset\":10,\"due_at_utc\":null,\"created_at\":\"2026-01-01\",\"scheduled_notification_id\":\"123\"}]}');",
    ).unwrap();
    let mut requested = Vec::new();
    let error = stop_recovered_alarms_with(&pool, |ids| {
        requested.push(ids);
        Err("Alarm service did not stop the alarm.".into())
    })
    .unwrap_err();
    assert_eq!(error, "Alarm service did not stop the alarm.");
    drop(pool);
    let pool = super::DbPool::open_for_test(&path);
    stop_recovered_alarms_with(&pool, |ids| {
        requested.push(ids);
        Ok(())
    })
    .unwrap();
    stop_recovered_alarms_with(&pool, |_| {
        panic!("Fini must not stop the same alarm again.")
    })
    .unwrap();
    assert_eq!(requested.len(), 2);
    assert_eq!(requested[0], requested[1]);
    assert_eq!(requested[0].len(), 1);
    assert!(!requested[0].contains(&123));
}

fn check_deleted_quest_copy(with_reminder: bool) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fini.db");
    let mut conn = open_prior_db(&path, "00000000000031");
    conn.batch_execute(
        "INSERT INTO quests (id, space_id, title) VALUES ('quest', '1', 'Live quest');",
    )
    .unwrap();
    conn.run_pending_migrations(super::Migrations::new(&path).through_space_docs())
        .unwrap();
    conn.batch_execute(
        "INSERT INTO focus_history (id, quest_id, space_id, trigger)
            VALUES ('history', 'quest', '2', 'manual');",
    )
    .unwrap();
    if with_reminder {
        conn.batch_execute(
            "INSERT INTO reminders (id, quest_id, type, mm_offset)
                VALUES ('reminder', 'quest', 'relative', 10);",
        )
        .unwrap();
    }
    drop(conn);
    let first = dir.path().join("spaces/1/snapshot.bin");
    let second = dir.path().join("spaces/2/snapshot.bin");
    let first_bytes = std::fs::read(first).unwrap();
    let doc = loro::LoroDoc::new();
    doc.import(&first_bytes).unwrap();
    doc.get_map("meta").insert("name", "Family").unwrap();
    let copy = doc.get_map("quests").ensure_mergeable_map("quest").unwrap();
    copy.insert("title", "Deleted quest").unwrap();
    copy.insert("deleted_at", "2026-01-01T00:00:00Z").unwrap();
    let second_bytes = doc.export(loro::ExportMode::Snapshot).unwrap();
    std::fs::write(second, &second_bytes).unwrap();
    let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    if with_reminder {
        conn.batch_execute("INSERT INTO notification_snoozes VALUES ('reminder', '2027-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
            CREATE TRIGGER stop_reminder_delete BEFORE DELETE ON reminders BEGIN SELECT RAISE(ABORT, 'Stop reminder delete'); END;").unwrap();
        drop(conn);
        let error = try_open_db_at_path(&path)
            .err()
            .expect("Stop the migration before commit.");
        assert!(error.contains("Stop reminder delete"), "{error}");
        let record_path = dir.path().join(".fini-migration-33.json");
        let record_bytes = std::fs::read(&record_path).unwrap();
        let stage: serde_json::Value = serde_json::from_slice(&record_bytes).unwrap();
        let source = dir
            .path()
            .join(stage["folder"].as_str().unwrap())
            .join("old-spaces");
        assert_eq!(
            std::fs::read(source.join("1/snapshot.bin")).unwrap(),
            first_bytes
        );
        assert_eq!(
            std::fs::read(source.join("2/snapshot.bin")).unwrap(),
            second_bytes
        );
        let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
        assert_eq!(
            conn.applied_migrations()
                .unwrap()
                .into_iter()
                .max()
                .unwrap()
                .to_string(),
            "00000000000032"
        );
        assert!(!SchemaObject::list(&mut conn)
            .iter()
            .any(|row| row.name == "quest_recovery"));
        assert_eq!(
            crate::schema::reminders::table
                .count()
                .get_result::<i64>(&mut conn)
                .unwrap(),
            1
        );
        assert_eq!(
            crate::schema::notification_snoozes::table
                .count()
                .get_result::<i64>(&mut conn)
                .unwrap(),
            1
        );
        conn.batch_execute("DROP TRIGGER stop_reminder_delete;")
            .unwrap();
        drop(conn);
        let pool = super::DbPool::open_for_test(&path);
        let rows = pool.list_quest_recovery().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["copies"].as_array().unwrap().len(), 2);
        assert_eq!(rows[0]["reminders"][0]["id"], "reminder");
        assert_eq!(rows[0]["reminders"][0]["quest_id"], "quest");
        assert_eq!(rows[0]["snoozes"][0]["reminder_id"], "reminder");
        assert_eq!(rows[0]["focus_history"][0]["space_id"], "2");
        let mut conn = pool.connection();
        assert_eq!(
            crate::schema::quest_spaces::table
                .count()
                .get_result::<i64>(&mut conn)
                .unwrap(),
            0
        );
        assert_eq!(
            crate::schema::reminders::table
                .count()
                .get_result::<i64>(&mut conn)
                .unwrap(),
            0
        );
        assert_eq!(
            crate::schema::notification_snoozes::table
                .count()
                .get_result::<i64>(&mut conn)
                .unwrap(),
            0
        );
        assert_eq!(
            crate::schema::focus_history::table
                .count()
                .get_result::<i64>(&mut conn)
                .unwrap(),
            1
        );
        assert!(!record_path.exists());
        drop(conn);
        drop(pool);
        // Check the durable outcome if startup stops before removing its record.
        std::fs::write(&record_path, record_bytes).unwrap();
        assert_eq!(
            super::DbPool::open_for_test(&path)
                .list_quest_recovery()
                .unwrap(),
            rows
        );
        assert!(!record_path.exists());
        return;
    }
    let import = super::space_docs_import::QuestDocsImport::new(&path);
    let record = conn
        .write_transaction(|conn| import.write_record(conn))
        .unwrap();
    drop(conn);
    let folder = dir.path().join(record.folder);
    let spaces = dir.path().join("spaces");
    let old = folder.join("old-spaces");
    std::fs::rename(&spaces, &old).unwrap();
    let record_path = dir.path().join(".fini-migration-33.json");
    let record_bytes = std::fs::read(&record_path).unwrap();
    let copies_path = folder.join("quest-copies.json");
    let copies = std::fs::read(&copies_path).unwrap();
    std::fs::write(&copies_path, b"[]").unwrap();
    let error = try_open_db_at_path(&path).err().unwrap();
    assert!(
        error.contains("The record of deleted quest copies changed"),
        "{error}"
    );
    assert!(!spaces.exists());
    assert!(!dir.path().join("quests").exists());
    assert_eq!(std::fs::read(&copies_path).unwrap(), b"[]");
    std::fs::remove_file(&copies_path).unwrap();
    let old_first = old.join("1/snapshot.bin");
    std::fs::write(&old_first, b"changed").unwrap();
    let error = try_open_db_at_path(&path).err().unwrap();
    assert!(error.contains("The migration files changed"), "{error}");
    assert!(!copies_path.exists());
    assert_eq!(std::fs::read(&record_path).unwrap(), record_bytes);
    std::fs::write(&old_first, &first_bytes).unwrap();
    let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    conn.batch_execute(
        "INSERT INTO reminders (id, quest_id, type, mm_offset)
            VALUES ('later-reminder', 'quest', 'relative', 10);",
    )
    .unwrap();
    let error = try_open_db_at_path(&path).err().unwrap();
    assert!(
        error.contains("quests or reminders in the migration changed"),
        "{error}"
    );
    assert!(!copies_path.exists());
    assert_eq!(std::fs::read(&record_path).unwrap(), record_bytes);
    conn.batch_execute("DELETE FROM reminders WHERE id = 'later-reminder';")
        .unwrap();
    drop(conn);
    for attempt in 0..3 {
        if attempt == 1 {
            // The committed database may reopen before removal of its migration record.
            assert_eq!(std::fs::read(&copies_path).unwrap(), copies);
            std::fs::write(&record_path, &record_bytes).unwrap();
            std::fs::remove_file(&copies_path).unwrap();
        }
        let mut conn = try_open_db_at_path(&path).unwrap();
        let placement = crate::schema::quest_spaces::table
            .select(crate::schema::quest_spaces::space_id)
            .load::<String>(&mut conn)
            .unwrap();
        assert_eq!(placement, ["1"]);
        assert_eq!(
            crate::schema::focus_history::table
                .select(crate::schema::focus_history::space_id)
                .load::<String>(&mut conn)
                .unwrap(),
            ["2"]
        );
    }
    let archives: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.join("old-spaces").is_dir())
        .collect();
    let [folder] = archives.as_slice() else {
        panic!("Expected one folder with the source files.");
    };
    assert_eq!(
        std::fs::read(folder.join("old-spaces/1/snapshot.bin")).unwrap(),
        first_bytes
    );
    assert_eq!(
        std::fs::read(folder.join("old-spaces/2/snapshot.bin")).unwrap(),
        second_bytes
    );
    assert_eq!(std::fs::read(&copies_path).unwrap(), copies);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&copies).unwrap(),
        serde_json::json!([
            {"quest_id": "quest", "live_space_id": "1", "deleted_space_ids": ["2"]}
        ])
    );
    assert!(!record_path.exists());
}

#[cfg(feature = "cli-plane")]
#[test]
fn read_only_open_keeps_the_fresh_files_and_rejects_pending_upgrades() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fini.db");
    drop(try_open_db_at_path(&path).unwrap());
    let record =
        SpaceDocsImport::create_record(&path, &dir.path().join("spaces"), "unused").unwrap();
    drop(crate::services::db::DbPool::open_read_only(&path).unwrap());
    SpaceDocsImport::compare_files(&dir.path().join("spaces"), &record).unwrap();
    let prior = tempfile::tempdir().unwrap();
    let path = prior.path().join("fini.db");
    drop(open_prior_db(&path, "00000000000031"));
    let error = crate::services::db::DbPool::open_read_only(&path)
        .err()
        .unwrap();
    assert!(error.contains("needs startup migrations"), "{error}");
    assert!(!prior.path().join("spaces").exists());
}

struct LaterMigration;

impl std::fmt::Display for LaterMigration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("00000000000033_test_later_migration")
    }
}

impl diesel::migration::MigrationName for LaterMigration {
    fn version(&self) -> diesel::migration::MigrationVersion<'_> {
        diesel::migration::MigrationVersion::from("00000000000033")
    }
}

impl diesel::migration::MigrationMetadata for LaterMigration {}

impl diesel::migration::Migration<Sqlite> for LaterMigration {
    fn run(
        &self,
        conn: &mut dyn diesel::connection::BoxableConnection<Sqlite>,
    ) -> diesel::migration::Result<()> {
        conn.batch_execute("INSERT INTO settings (key, value) VALUES ('later-migration', 'ran')")
            .map_err(Into::into)
    }
    fn revert(
        &self,
        _conn: &mut dyn diesel::connection::BoxableConnection<Sqlite>,
    ) -> diesel::migration::Result<()> {
        Ok(())
    }
    fn metadata(&self) -> &dyn diesel::migration::MigrationMetadata {
        self
    }
    fn name(&self) -> &dyn diesel::migration::MigrationName {
        self
    }
}

impl MigrationSource<Sqlite> for LaterMigration {
    fn migrations(
        &self,
    ) -> diesel::migration::Result<Vec<Box<dyn diesel::migration::Migration<Sqlite>>>> {
        Ok(vec![Box::new(Self)])
    }
}

#[test]
fn baseline_marks_only_covered_versions_and_leaves_later_migrations_pending() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fini.db");
    let mut conn = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
    conn.applied_migrations().unwrap();
    conn.write_transaction(|conn| FreshSchema::new(None)?.create_sql(conn))
        .unwrap();
    let applied = conn.applied_migrations().unwrap();
    assert_eq!(
        applied.len(),
        crate::services::db::embedded_migration_versions()
            .unwrap()
            .into_iter()
            .filter(|version| version.as_str() <= FreshSchema::VERSION)
            .count()
    );
    assert!(applied
        .iter()
        .all(|version| version.to_string().as_str() <= FreshSchema::VERSION));
    assert_eq!(conn.pending_migrations(LaterMigration).unwrap().len(), 1);
    conn.run_pending_migrations(LaterMigration).unwrap();
    assert_eq!(
        crate::schema::settings::table
            .find("later-migration")
            .select(crate::schema::settings::value)
            .first::<String>(&mut conn)
            .unwrap(),
        "ran"
    );
    assert!(conn.pending_migrations(LaterMigration).unwrap().is_empty());
}

/// Open a real prior-version SQL database (docs/db.md, Migration tests).
/// The SQL subset ends before the separate version 32 space-doc import.
/// Each test selects its old schema directly, without a startup rollback.
pub(super) fn open_prior_db(path: &Path, version: &str) -> SqliteConnection {
    let mut conn = SqliteConnection::establish(path.to_str().expect("UTF-8 test path"))
        .expect("open the prior-version database");
    let mut migrations =
        <_ as MigrationSource<Sqlite>>::migrations(&MIGRATIONS).expect("read the SQL migrations");
    migrations.retain(|migration| migration.name().version().to_string().as_str() <= version);
    migrations.sort_by(|a, b| a.name().version().cmp(&b.name().version()));
    assert_eq!(
        migrations
            .last()
            .expect("a prior migration")
            .name()
            .version()
            .to_string(),
        version,
        "the requested prior schema exists"
    );
    assert!(
        conn.applied_migrations()
            .expect("initialize the migration table")
            .is_empty(),
        "the prior-version database starts empty"
    );
    conn.run_migrations(&migrations)
        .expect("create the prior-version schema");
    super::set_pragmas(&mut conn).expect("set test connection pragmas");
    conn
}

/// Migration 25 (ADR-0008 D14) turns every unlinked channel back into an
/// absent one and keeps every other channel exactly as it was.
///
/// The damage to guard against is the reverse: deleting a working channel
/// takes it away from a pair in the field on first launch.
#[test]
fn hard_unlink_migration_drops_only_unlinked_channels() {
    let db_path = temp_db_path("hard-unlink-drops-only-unlinked");
    let mut conn = open_prior_db(&db_path, "00000000000024");

    diesel::sql_query(
        "INSERT INTO paired_devices (peer_device_id, display_name, paired_at, pair_state)
         VALUES ('upgraded-pair', 'Phone', '2026-01-01T00:00:00Z', 'paired')",
    )
    .execute(&mut conn)
    .expect("seed a pair");
    diesel::sql_query(
        "INSERT INTO channels (device_id, channel_kind, enabled, is_primary, address, configured_at, unlinked_at)
         VALUES ('upgraded-pair', 'network', 1, 1, NULL, '2026-01-01T00:00:00Z', NULL),
                ('upgraded-pair', 'bluetooth', 0, 0, NULL, '2026-01-01T00:00:00Z', '2026-02-01T00:00:00Z')",
    )
    .execute(&mut conn)
    .expect("seed a linked and an unlinked channel");

    conn.run_pending_migrations(MIGRATIONS)
        .expect("upgrade a database that had a tombstoned channel");

    let rows: Vec<(String, bool, bool)> = channels::table
        .select((
            channels::channel_kind,
            channels::enabled,
            channels::is_primary,
        ))
        .load(&mut conn)
        .expect("load the upgraded channels");
    assert_eq!(
        rows,
        vec![("network".to_string(), true, true)],
        "the linked channel survives untouched, its primary choice included; the unlinked one is gone"
    );

    let _ = std::fs::remove_file(db_path);
}

/// Migration 26 (ADR-0008 D14): frames kept for a peer go with the pairing.
/// Without the cascade, a pair unpaired and paired again would receive the
/// old pairing's unlinks and sync ends.
#[test]
fn kept_peer_frames_go_with_the_pairing() {
    let db_path = temp_db_path("control-outbox-cascade");
    let mut conn = open_prior_db(&db_path, "00000000000025");
    diesel::sql_query(
        "INSERT INTO paired_devices (peer_device_id, display_name, paired_at, pair_state)
         VALUES ('upgraded-pair', 'Phone', '2026-01-01T00:00:00Z', 'paired')",
    )
    .execute(&mut conn)
    .expect("seed a pair");
    conn.run_pending_migrations(MIGRATIONS)
        .expect("upgrade to the control outbox");

    diesel::sql_query(
        "INSERT INTO peer_control_outbox (peer_device_id, frame_type, subject, frame, created_at)
         VALUES ('upgraded-pair', 'channel_unlinked', 'bluetooth', '{}', '2026-01-01T00:00:00Z')",
    )
    .execute(&mut conn)
    .expect("keep a frame for the pair");
    diesel::sql_query("DELETE FROM paired_devices WHERE peer_device_id = 'upgraded-pair'")
        .execute(&mut conn)
        .expect("unpair");

    let left: i64 = crate::schema::peer_control_outbox::table
        .count()
        .get_result(&mut conn)
        .expect("count kept frames");
    assert_eq!(left, 0, "unpairing drops what was kept for the pair");

    let _ = std::fs::remove_file(db_path);
}

/// Migration 27 (ADR-0009 D8): a pair made before keys existed keeps its
/// row, with no key pinned, so it is recognised and paired again rather than
/// trusted with whatever key connects first.
#[test]
fn a_pair_from_before_keys_upgrades_with_no_key_pinned() {
    let db_path = temp_db_path("endpoint-id-upgrade");
    let mut conn = open_prior_db(&db_path, "00000000000026");
    diesel::sql_query(
        "INSERT INTO paired_devices (peer_device_id, display_name, paired_at, pair_state)
         VALUES ('upgraded-pair', 'Phone', '2026-01-01T00:00:00Z', 'paired')",
    )
    .execute(&mut conn)
    .expect("seed a pair");
    conn.run_pending_migrations(MIGRATIONS)
        .expect("upgrade to pinned keys");

    let pinned: Option<String> = crate::schema::paired_devices::table
        .find("upgraded-pair")
        .select(crate::schema::paired_devices::endpoint_id)
        .first(&mut conn)
        .expect("the pair survives the upgrade");
    assert_eq!(pinned, None);

    let _ = std::fs::remove_file(db_path);
}

/// Migration 29: only the reminder that a quest's date made (the first
/// reminder of a quest with a due date) becomes relative. An absolute
/// reminder made with its own time keeps it.
#[test]
fn reminder_moment_migration_keeps_reminders_made_with_their_own_time() {
    let db_path = temp_db_path("reminder-moment-keeps-own-time");
    let mut conn = open_prior_db(&db_path, "00000000000028");

    diesel::sql_query(
        "INSERT INTO quests (id, space_id, title, status, energy, priority, due, due_time, order_rank,
                             focus_enter_count, created_at, updated_at, is_checklist)
         VALUES ('dated', '1', 'Dated', 'active', 2, 2, '2026-03-01', '09:00', 1, 0, 't', 't', 0),
                ('undated', '1', 'Undated', 'active', 2, 2, NULL, NULL, 2, 0, 't', 't', 0)",
    )
    .execute(&mut conn)
    .expect("seed two quests");
    diesel::sql_query(
        "INSERT INTO reminders (id, quest_id, type, mm_offset, due_at_utc, created_at)
         VALUES ('from-date', 'dated', 'absolute', NULL, '2026-03-01T09:00:00Z', 't'),
                ('own-time', 'dated', 'absolute', NULL, '2026-03-05T18:00:00Z', 't'),
                ('undated-own', 'undated', 'absolute', NULL, '2026-04-01T08:00:00Z', 't')",
    )
    .execute(&mut conn)
    .expect("seed reminders");

    conn.run_pending_migrations(MIGRATIONS)
        .expect("upgrade through migration 29");

    use crate::schema::reminders;
    let mut rows: Vec<(String, String, Option<i64>, Option<String>)> = reminders::table
        .select((
            reminders::id,
            reminders::kind,
            reminders::mm_offset,
            reminders::due_at_utc,
        ))
        .load(&mut conn)
        .expect("load the upgraded reminders");
    rows.sort();
    assert_eq!(
        rows,
        vec![
            (
                "from-date".to_string(),
                "relative".to_string(),
                Some(0),
                None
            ),
            (
                "own-time".to_string(),
                "absolute".to_string(),
                None,
                Some("2026-03-05T18:00:00Z".to_string())
            ),
            (
                "undated-own".to_string(),
                "absolute".to_string(),
                None,
                Some("2026-04-01T08:00:00Z".to_string())
            ),
        ]
    );

    let _ = std::fs::remove_file(db_path);
}

/// Migration 30: each decimal `order_rank` becomes the rank key that
/// `Rank::from_legacy` gives, so the order stays and two devices give the
/// same key to the same value. The quest events in the outbox get the same
/// key. The down migration gives decimals in the same order.
#[test]
fn rank_key_migration_keeps_the_order_and_converts_the_outbox() {
    use crate::models::Rank;
    use crate::schema::{quests, sync_outbox};

    let db_path = temp_db_path("rank-key-keeps-order");
    let mut conn = open_prior_db(&db_path, "00000000000029");

    let values = [
        ("low", -150.0),
        ("first", -100.0),
        ("third", -33.333_333),
        ("tie-a", 0.0),
        ("tie-b", 0.0),
        ("half", 12.5),
        ("high", 150.0),
    ];
    for (id, value) in values {
        diesel::sql_query(format!(
            "INSERT INTO quests (id, space_id, title, status, energy, priority, order_rank,
                                 focus_enter_count, created_at, updated_at, is_checklist)
             VALUES ('{id}', '1', '{id}', 'active', 2, 2, {value:?}, 0, 't', 't', 0)"
        ))
        .execute(&mut conn)
        .expect("seed a quest with a decimal rank");
    }
    diesel::sql_query(
        r#"INSERT INTO sync_outbox (event_id, correlation_id, origin_device_id, entity_type,
                                    entity_id, space_id, op_type, payload, updated_at, created_at)
           VALUES ('quest-event', 'c', 'd', 'quest', 'half', '1', 'upsert',
                   '{"id":"half","order_rank":12.5}', 't', 't'),
                  ('delete-event', 'c', 'd', 'quest', 'gone', '1', 'delete', NULL, 't', 't'),
                  ('space-event', 'c', 'd', 'space', '1', '1', 'upsert',
                   '{"id":"1","order_rank":3}', 't', 't')"#,
    )
    .execute(&mut conn)
    .expect("seed outbox events");

    let rank_migration = <_ as MigrationSource<Sqlite>>::migrations(&MIGRATIONS)
        .expect("read the SQL migrations")
        .into_iter()
        .find(|migration| migration.name().version().to_string() == "00000000000030")
        .expect("migration 30 exists");
    conn.run_migration(rank_migration.as_ref())
        .expect("upgrade through migration 30");

    for (id, value) in values {
        let key: String = quests::table
            .find(id)
            .select(quests::order_rank)
            .first(&mut conn)
            .expect("load the rank key");
        assert_eq!(key, Rank::from_legacy(value), "the key of {id}");
    }
    let mut ordered: Vec<(String, String)> = quests::table
        .select((quests::order_rank, quests::id))
        .load(&mut conn)
        .expect("load the keys");
    ordered.sort();
    let ids: Vec<&str> = ordered.iter().map(|(_, id)| id.as_str()).collect();
    assert_eq!(
        ids,
        ["first", "low", "third", "tie-a", "tie-b", "half", "high"]
    );

    let payload = |conn: &mut SqliteConnection, event_id: &str| -> Option<String> {
        sync_outbox::table
            .find(event_id)
            .select(sync_outbox::payload)
            .first(conn)
            .expect("load an outbox payload")
    };
    let quest_payload: serde_json::Value =
        serde_json::from_str(&payload(&mut conn, "quest-event").expect("a payload"))
            .expect("the payload is JSON");
    assert_eq!(quest_payload["order_rank"], Rank::from_legacy(12.5));
    assert_eq!(payload(&mut conn, "delete-event"), None);
    assert_eq!(
        payload(&mut conn, "space-event").as_deref(),
        Some(r#"{"id":"1","order_rank":3}"#),
        "only quest events change"
    );

    conn.revert_last_migration(MIGRATIONS)
        .expect("revert migration 30");
    let mut numbers: Vec<(f64, String)> = diesel::sql_query(
        "SELECT order_rank AS value, id FROM quests WHERE typeof(order_rank) = 'real'",
    )
    .load::<RankNumberRow>(&mut conn)
    .expect("load the decimal ranks")
    .into_iter()
    .map(|row| (row.value, row.id))
    .collect();
    numbers.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let ids: Vec<&str> = numbers.iter().map(|(_, id)| id.as_str()).collect();
    assert_eq!(
        ids,
        ["first", "low", "third", "tie-a", "tie-b", "half", "high"]
    );
    assert_eq!(numbers[3].0, numbers[4].0, "equal keys give equal numbers");

    let _ = std::fs::remove_file(db_path);
}

/// A quest of migration 30's down migration, with its decimal rank.
#[derive(QueryableByName)]
struct RankNumberRow {
    #[diesel(sql_type = diesel::sql_types::Double)]
    value: f64,
    #[diesel(sql_type = diesel::sql_types::Text)]
    id: String,
}
