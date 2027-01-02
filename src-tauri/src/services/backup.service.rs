use crate::models::*;

#[cfg(feature = "ui-plane")]
use crate::commands::ReadyState as State;
use crate::repositories::{
    DbSession, LocalWrite, LoroSpaceDocDataSource, QuestRepository, SpaceDocDataSource,
    SpaceRepository,
};
use crate::schema::{focus_history, notification_snoozes, quests, reminders, spaces};
use crate::services::db::space_docs_import::{
    list_old_occurrences, list_old_quests, list_old_spaces,
};
use crate::services::db::utc_now;
#[cfg(feature = "ui-plane")]
use crate::services::{
    event_bus_service::EventBus, reminder::ReminderService, space_sync_service::SpaceSyncService,
};
use diesel::connection::SimpleConnection;
use diesel::prelude::*;
use diesel::sql_types::{Double, Text};
use diesel::sqlite::SqliteConnection;
use loro::{Container, LoroDoc, LoroMap, LoroValue, ValueOrContainer};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
#[cfg(feature = "ui-plane")]
use std::sync::Arc;
#[cfg(feature = "ui-plane")]
use tauri::AppHandle;
#[cfg(feature = "ui-plane")]
use tauri_plugin_fs::{FilePath, FsExt};
use uuid::Uuid;
use zip::write::SimpleFileOptions;

const MANIFEST_NAME: &str = "manifest.json";
const BACKUP_DB_NAME: &str = "fini-backup.sqlite";
const SNAPSHOT_NAME: &str = "snapshot.bin";
const BACKUP_FORMAT: &str = "fini-backup";
const BACKUP_VERSION: u32 = 6;
const BUILTIN_SPACE_IDS: [&str; 3] = ["1", "2", "3"];

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct BackupManifest {
    pub format: String,
    pub version: u32,
    pub app_version: String,
    pub exported_at: String,
    pub domains: Vec<String>,
    pub spaces: Vec<ManifestSpace>,
    pub counts: ManifestCounts,
}
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ManifestSpace {
    pub id: String,
    pub name: String,
}
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ManifestCounts {
    pub spaces: usize,
    pub quests: usize,
    pub quest_occurrences: usize,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct BackupExportResult {
    pub path: String,
    pub manifest: BackupManifest,
}
#[cfg(any(feature = "cli-plane", test))]
#[derive(Debug, Serialize, Deserialize)]
pub struct BackupArchiveInspection {
    pub valid: bool,
    pub manifest: BackupManifest,
    pub contents: BackupArchiveContents,
}
#[cfg(any(feature = "cli-plane", test))]
#[derive(Debug, Serialize, Deserialize)]
pub struct BackupArchiveContents {
    pub spaces: Vec<ManifestSpace>,
    pub counts: ManifestCounts,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct BackupImportPreflight {
    pub manifest: BackupManifest,
    pub required_space_mappings: Vec<BackupSpaceMappingRequest>,
    pub conflicts: Vec<BackupConflict>,
}
#[cfg(any(feature = "cli-plane", test))]
#[derive(Debug, Serialize)]
pub struct BackupImportDryRunPlan {
    pub dry_run: bool,
    pub ready_to_apply: bool,
    pub no_apply_or_recovery_action_occurred: bool,
    pub manifest: BackupManifest,
    pub required_space_mappings: Vec<BackupSpaceMappingRequest>,
    pub conflicts: Vec<BackupConflict>,
}
#[cfg(any(feature = "cli-plane", test))]
impl BackupImportDryRunPlan {
    pub fn from_preflight(preflight: BackupImportPreflight) -> Self {
        Self {
            dry_run: true,
            ready_to_apply: preflight.required_space_mappings.is_empty()
                && preflight.conflicts.is_empty(),
            no_apply_or_recovery_action_occurred: true,
            manifest: preflight.manifest,
            required_space_mappings: preflight.required_space_mappings,
            conflicts: preflight.conflicts,
        }
    }
}
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct BackupSpaceMappingRequest {
    pub backup_space_id: String,
    pub backup_space_name: String,
}
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct BackupConflict {
    pub entity_type: String,
    pub id: String,
    pub title: String,
    pub local_summary: String,
    pub backup_summary: String,
    pub local: serde_json::Value,
    pub backup: serde_json::Value,
}
#[derive(Debug, Deserialize, Clone)]
pub struct BackupSpaceMappingInput {
    pub backup_space_id: String,
    pub mode: String,
    pub local_space_id: Option<String>,
}
#[derive(Debug, Deserialize, Clone)]
pub struct BackupConflictResolutionInput {
    pub entity_type: String,
    pub id: String,
    pub resolution: String,
}
#[cfg(feature = "ui-plane")]
#[derive(Debug, Deserialize)]
pub struct BackupImportInput {
    pub path: String,
    pub mappings: Vec<BackupSpaceMappingInput>,
    pub resolutions: Vec<BackupConflictResolutionInput>,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct BackupImportResult {
    pub imported: bool,
    pub spaces: usize,
    pub quests: usize,
    pub quest_occurrences: usize,
}

#[cfg(feature = "ui-plane")]
#[tauri::command(async)]
pub fn backup_export(
    app: AppHandle,
    spaces: State<Arc<SpaceRepository>>,
    path: String,
    space_ids: Vec<String>,
) -> Result<BackupExportResult, String> {
    match path
        .parse::<FilePath>()
        .map_err(|error| error.to_string())?
    {
        FilePath::Path(path) => export_backup(&spaces, &path, &space_ids),
        FilePath::Url(url) => {
            let temp = ArchiveFolder::new("export-uri")?;
            let path = temp.0.join("backup.zip");
            let result = export_backup(&spaces, &path, &space_ids)?;
            let mut options = tauri_plugin_fs::OpenOptions::new();
            options.write(true).create(true).truncate(true);
            let mut output = app
                .fs()
                .open(FilePath::Url(url.clone()), options)
                .map_err(|error| error.to_string())?;
            std::io::copy(
                &mut File::open(path).map_err(|error| error.to_string())?,
                &mut output,
            )
            .map_err(|error| error.to_string())?;
            Ok(BackupExportResult {
                path: url.to_string(),
                manifest: result.manifest,
            })
        }
    }
}
#[cfg(feature = "ui-plane")]
#[tauri::command(async)]
pub fn backup_compare_import(
    app: AppHandle,
    spaces: State<Arc<SpaceRepository>>,
    quests: State<Arc<QuestRepository>>,
    path: String,
    mappings: Vec<BackupSpaceMappingInput>,
) -> Result<BackupImportPreflight, String> {
    let (path, _folder) = open_archive_path(&app, &path)?;
    compare_import(&spaces, &quests, &path, &mappings)
}
#[cfg(feature = "ui-plane")]
#[tauri::command(async)]
pub fn backup_import(
    app: AppHandle,
    spaces: State<Arc<SpaceRepository>>,
    quests: State<Arc<QuestRepository>>,
    space_sync: State<Arc<SpaceSyncService>>,
    bus: State<Arc<EventBus>>,
    notifications: State<Arc<ReminderService>>,
    input: BackupImportInput,
) -> Result<BackupImportResult, String> {
    let (path, _folder) = open_archive_path(&app, &input.path)?;
    let before = spaces
        .list()?
        .into_iter()
        .map(|space| space.id)
        .collect::<HashSet<_>>();
    let result = space_sync.import_local(|| {
        notifications.import_notifications(&bus, || {
            import_backup_data(&spaces, &quests, &path, &input.mappings, &input.resolutions)
        })
    });
    let after = spaces
        .list()?
        .into_iter()
        .map(|space| space.id)
        .collect::<HashSet<_>>();
    // SpaceSync already publishes a full read when space membership changes.
    if result.is_ok() && before == after {
        bus.publish(Event::SpaceDataChanged);
    }
    result
}
#[cfg(feature = "ui-plane")]
fn open_archive_path(
    app: &AppHandle,
    path: &str,
) -> Result<(PathBuf, Option<ArchiveFolder>), String> {
    match path
        .parse::<FilePath>()
        .map_err(|error| error.to_string())?
    {
        FilePath::Path(path) => Ok((path, None)),
        FilePath::Url(url) => {
            let folder = ArchiveFolder::new("import-uri")?;
            let path = folder.0.join("backup.zip");
            let mut options = tauri_plugin_fs::OpenOptions::new();
            options.read(true);
            let mut input = app
                .fs()
                .open(FilePath::Url(url), options)
                .map_err(|error| error.to_string())?;
            std::io::copy(
                &mut input,
                &mut File::create(&path).map_err(|error| error.to_string())?,
            )
            .map_err(|error| error.to_string())?;
            Ok((path, Some(folder)))
        }
    }
}

pub fn export_backup(
    repository: &SpaceRepository,
    output_path: &Path,
    ids: &[String],
) -> Result<BackupExportResult, String> {
    if ids.is_empty() {
        return Err("select at least one space to export".to_string());
    }
    let selected = ids.iter().collect::<HashSet<_>>();
    let (
        selected_spaces,
        snapshots,
        quest_count,
        mark_count,
        local_reminders,
        local_focus,
        local_snoozes,
    ) = repository.local_data().read(|db| {
        let mut selected_spaces = db
            .list_spaces()?
            .into_iter()
            .filter(|space| selected.contains(&space.id))
            .collect::<Vec<_>>();
        if selected_spaces.len() != selected.len() {
            return Err("one or more selected spaces were not found".to_string());
        }
        let mut snapshots = BTreeMap::new();
        let mut quest_ids = HashSet::new();
        let mut mark_count = 0;
        for space in &mut selected_spaces {
            let bytes = repository.export_backup_snapshot(&space.id, db)?;
            let (captured, quests, marks) =
                LoroSpaceDocDataSource::import_backup_snapshot(&space.id, &bytes)?;
            space.name = captured.name;
            space.created_at = captured.created_at;
            mark_count += marks.len();
            for quest in quests {
                if !quest_ids.insert(quest.id) {
                    return Err("The backup has the same quest in two spaces.".into());
                }
            }
            snapshots.insert(space.id.clone(), bytes);
        }
        let reminders = db
            .list_reminders()?
            .into_iter()
            .filter(|row| quest_ids.contains(&row.quest_id))
            .collect::<Vec<_>>();
        let reminder_ids = reminders
            .iter()
            .map(|row| row.id.clone())
            .collect::<HashSet<_>>();
        Ok((
            selected_spaces,
            snapshots,
            quest_ids.len(),
            mark_count,
            reminders,
            db.list_focus_history()?
                .into_iter()
                .filter(|row| quest_ids.contains(&row.quest_id) && selected.contains(&row.space_id))
                .collect::<Vec<_>>(),
            db.list_snoozes()?
                .into_iter()
                .filter(|row| reminder_ids.contains(&row.reminder_id))
                .collect::<Vec<_>>(),
        ))
    })?;
    let manifest = BackupManifest {
        format: BACKUP_FORMAT.to_string(),
        version: BACKUP_VERSION,
        app_version: env!("CARGO_PKG_VERSION").to_string(),
        exported_at: utc_now(),
        domains: vec![
            "spaces".to_string(),
            "quests".to_string(),
            "quest_occurrences".to_string(),
            "reminders".to_string(),
            "focus_history".to_string(),
            "notification_snoozes".to_string(),
        ],
        spaces: selected_spaces
            .iter()
            .map(|space| ManifestSpace {
                id: space.id.clone(),
                name: space.name.clone(),
            })
            .collect(),
        counts: ManifestCounts {
            spaces: selected_spaces.len(),
            quests: quest_count,
            quest_occurrences: mark_count,
        },
    };
    let folder = ArchiveFolder::new("export")?;
    let db_path = folder.0.join(BACKUP_DB_NAME);
    let mut conn =
        SqliteConnection::establish(path_str(&db_path)?).map_err(|error| error.to_string())?;
    create_backup_schema(&mut conn)?;
    conn.transaction::<_, diesel::result::Error, _>(|conn| {
        for row in &selected_spaces {
            diesel::insert_into(spaces::table)
                .values((
                    spaces::id.eq(&row.id),
                    spaces::name.eq(&row.name),
                    spaces::item_order.eq(row.item_order),
                    spaces::created_at.eq(&row.created_at),
                ))
                .execute(conn)?;
        }
        for row in &local_reminders {
            diesel::insert_into(reminders::table)
                .values((
                    reminders::id.eq(&row.id),
                    reminders::quest_id.eq(&row.quest_id),
                    reminders::kind.eq(&row.kind),
                    reminders::mm_offset.eq(row.mm_offset),
                    reminders::due_at_utc.eq(&row.due_at_utc),
                    reminders::created_at.eq(&row.created_at),
                    reminders::scheduled_notification_id.eq::<Option<String>>(None),
                ))
                .execute(conn)?;
        }
        for row in &local_focus {
            diesel::insert_into(focus_history::table)
                .values((
                    focus_history::id.eq(&row.id),
                    focus_history::quest_id.eq(&row.quest_id),
                    focus_history::space_id.eq(&row.space_id),
                    focus_history::trigger.eq(&row.trigger),
                    focus_history::created_at.eq(&row.created_at),
                ))
                .execute(conn)?;
        }
        for row in &local_snoozes {
            diesel::insert_into(notification_snoozes::table)
                .values((
                    notification_snoozes::reminder_id.eq(&row.reminder_id),
                    notification_snoozes::fire_at_utc.eq(&row.fire_at_utc),
                    notification_snoozes::created_at.eq(&row.created_at),
                ))
                .execute(conn)?;
        }
        Ok(())
    })
    .map_err(|error| error.to_string())?;
    drop(conn);
    export_zip(output_path, &manifest, &db_path, &snapshots)?;
    Ok(BackupExportResult {
        path: output_path.to_string_lossy().to_string(),
        manifest,
    })
}

pub fn compare_import(
    spaces: &SpaceRepository,
    quests: &QuestRepository,
    path: &Path,
    mappings: &[BackupSpaceMappingInput],
) -> Result<BackupImportPreflight, String> {
    let archive = open_zip(path)?;
    let selected = Archive::select_quests(&archive.quests, &archive.marks, false)?;
    let (required, conflicts) = spaces.local_data().read(|db_session| {
        let local = spaces.list_in(db_session)?;
        let map = space_map(&local, &archive.spaces, mappings)?;
        let required = archive
            .spaces
            .iter()
            .filter(|space| !map.contains_key(&space.id))
            .map(|space| BackupSpaceMappingRequest {
                backup_space_id: space.id.clone(),
                backup_space_name: space.name.clone(),
            })
            .collect();
        let conflicts = list_conflicts(quests, &archive, &selected, &map, db_session)?;
        Ok((required, conflicts))
    })?;
    Ok(BackupImportPreflight {
        manifest: archive.manifest,
        required_space_mappings: required,
        conflicts,
    })
}

/// Archive inspection uses isolated docs and never opens a live Fini database.
#[cfg(any(feature = "cli-plane", test))]
pub fn open_backup(path: &Path) -> Result<BackupArchiveInspection, String> {
    let archive = open_zip(path)?;
    Ok(BackupArchiveInspection {
        valid: true,
        manifest: archive.manifest.clone(),
        contents: BackupArchiveContents {
            spaces: archive
                .spaces
                .iter()
                .map(|space| ManifestSpace {
                    id: space.id.clone(),
                    name: space.name.clone(),
                })
                .collect(),
            counts: ManifestCounts {
                spaces: archive.spaces.len(),
                quests: archive.quests.len(),
                quest_occurrences: archive.marks.len(),
            },
        },
    })
}

#[cfg(any(feature = "cli-plane", test))]
pub fn import_backup(
    spaces: &SpaceRepository,
    quests: &QuestRepository,
    path: &Path,
    mappings: &[BackupSpaceMappingInput],
    resolutions: &[BackupConflictResolutionInput],
) -> Result<BackupImportResult, String> {
    import_backup_data(spaces, quests, path, mappings, resolutions).map(|(result, _, _)| result)
}

pub(crate) fn import_backup_data(
    spaces: &SpaceRepository,
    quests: &QuestRepository,
    path: &Path,
    mappings: &[BackupSpaceMappingInput],
    resolutions: &[BackupConflictResolutionInput],
) -> Result<(BackupImportResult, Vec<String>, Vec<NotificationSnooze>), String> {
    let archive = open_zip(path)?;
    let selected = Archive::select_quests(&archive.quests, &archive.marks, false)?;
    // Use one `DbSession` for the two repositories and all import writes.
    spaces.local_data().write_transaction(|db_session| {
        restore_backup(
            spaces,
            quests,
            &archive,
            &selected,
            mappings,
            resolutions,
            db_session,
        )
    })
}

fn restore_backup(
    spaces: &SpaceRepository,
    quests: &QuestRepository,
    archive: &Archive,
    selected: &[Quest],
    mappings: &[BackupSpaceMappingInput],
    resolutions: &[BackupConflictResolutionInput],
    db_session: &mut dyn DbSession,
) -> Result<(BackupImportResult, Vec<String>, Vec<NotificationSnooze>), String> {
    let local_spaces = spaces.list_in(db_session)?;
    let map = space_map(&local_spaces, &archive.spaces, mappings)?;
    if archive
        .spaces
        .iter()
        .any(|space| !map.contains_key(&space.id))
    {
        return Err("resolve all backup space mappings before import".to_string());
    }
    let conflicts = list_conflicts(quests, archive, selected, &map, db_session)?;
    let mut choices = HashMap::new();
    for choice in resolutions {
        if !matches!(choice.resolution.as_str(), "local" | "backup") {
            return Err("invalid backup conflict resolution".to_string());
        }
        if choices
            .insert(
                (choice.entity_type.as_str(), choice.id.as_str()),
                choice.resolution.as_str(),
            )
            .is_some()
        {
            return Err("duplicate backup conflict resolution".to_string());
        }
    }
    for conflict in &conflicts {
        if !choices.contains_key(&(conflict.entity_type.as_str(), conflict.id.as_str())) {
            return Err("resolve every backup conflict before import".to_string());
        }
    }
    let keep_local = |kind: &str, id: &str| {
        choices
            .get(&(kind, id))
            .is_some_and(|choice| *choice == "local")
    };
    let mut skipped_quest_marks = HashSet::new();
    for source in selected {
        let Some(local) = quests.find_local_quest(&source.id, db_session)? else {
            continue;
        };
        if keep_local("quest", &source.id) {
            if local.moved_to.is_some() || local.space_id != map[&source.space_id] {
                skipped_quest_marks.insert(source.id.as_str());
            }
        } else if local.moved_to.is_some() && source.moved_to.is_none() {
            return Err(format!(
                "cannot restore moved quest {} from a backup; keep the local quest to skip it",
                source.id
            ));
        } else if local.space_id != map[&source.space_id] {
            return Err("The backup cannot move a quest to a different space.".into());
        }
    }
    for source in &archive.spaces {
        let target = &map[&source.id];
        if !local_spaces.iter().any(|space| &space.id == target) {
            let mut space = source.clone();
            space.id = target.clone();
            spaces.create_space_in(&space, db_session)?;
        }
    }
    let mut imported_ids = HashSet::new();
    for source in selected {
        if keep_local("quest", &source.id) {
            continue;
        }
        let mut quest = source.clone();
        quest.space_id = map[&quest.space_id].clone();
        quests.import_quest_in(&quest, db_session)?;
        if quest.moved_to.is_none() {
            imported_ids.insert(quest.id);
        }
    }
    let mut imported_marks = 0;
    for (space_id, mark) in &archive.marks {
        let Some(source) = selected
            .iter()
            .find(|quest| quest.id == mark.quest_id && &quest.space_id == space_id)
        else {
            continue;
        };
        if skipped_quest_marks.contains(mark.quest_id.as_str())
            || (source.moved_to.is_some() && keep_local("quest", &mark.quest_id))
            || keep_local("quest_occurrence", &mark.sync_id())
        {
            continue;
        }
        quests.import_occurrence_mark(&map[space_id], mark, db_session)?;
        if source.moved_to.is_none() {
            imported_marks += 1;
        }
    }
    let reminder_ids = archive
        .local_reminders
        .iter()
        .filter(|row| imported_ids.contains(&row.quest_id))
        .map(|row| row.id.as_str())
        .collect::<HashSet<_>>();
    let snoozes = archive
        .local_snoozes
        .iter()
        .filter(|row| reminder_ids.contains(row.reminder_id.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    let mut reminder_quest_ids = archive
        .local_reminders
        .iter()
        .filter(|row| imported_ids.contains(&row.quest_id))
        .map(|row| row.quest_id.clone())
        .collect::<Vec<_>>();
    reminder_quest_ids.sort();
    reminder_quest_ids.dedup();
    let current_reminders = db_session.list_reminders()?;
    for source in &archive.local_reminders {
        if !imported_ids.contains(&source.quest_id) {
            continue;
        }
        let mut row = source.clone();
        row.scheduled_notification_id = current_reminders
            .iter()
            .find(|current| current.id == row.id)
            .and_then(|current| current.scheduled_notification_id.clone());
        db_session.write(LocalWrite::Reminder(row))?;
    }
    for source in &archive.local_focus {
        if !imported_ids.contains(&source.quest_id) {
            continue;
        }
        let mut row = source.clone();
        if let Some(space) = map.get(&row.space_id) {
            row.space_id = space.clone();
        }
        db_session.write(LocalWrite::FocusHistory(row))?;
    }
    for row in &snoozes {
        db_session.write(LocalWrite::Snooze(row.clone()))?;
    }
    Ok((
        BackupImportResult {
            imported: true,
            spaces: archive.spaces.len(),
            quests: imported_ids.len(),
            quest_occurrences: imported_marks,
        },
        reminder_quest_ids,
        snoozes,
    ))
}

#[cfg(any(feature = "cli-plane", test))]
pub fn import_cli(
    spaces: &SpaceRepository,
    quests: &QuestRepository,
    path: &Path,
    force: bool,
) -> Result<BackupImportResult, String> {
    let preflight = compare_import(spaces, quests, path, &[])?;
    let mappings = preflight
        .required_space_mappings
        .iter()
        .map(|space| BackupSpaceMappingInput {
            backup_space_id: space.backup_space_id.clone(),
            mode: "create_new".to_string(),
            local_space_id: None,
        })
        .collect::<Vec<_>>();
    let preflight = compare_import(spaces, quests, path, &mappings)?;
    if !force && !preflight.conflicts.is_empty() {
        return Err(format!(
            "backup import has {} conflict(s); rerun with --force to use backup versions",
            preflight.conflicts.len()
        ));
    }
    let resolutions = preflight
        .conflicts
        .iter()
        .map(|conflict| BackupConflictResolutionInput {
            entity_type: conflict.entity_type.clone(),
            id: conflict.id.clone(),
            resolution: "backup".to_string(),
        })
        .collect::<Vec<_>>();
    import_backup(spaces, quests, path, &mappings, &resolutions)
}

struct ArchiveFolder(PathBuf);
impl ArchiveFolder {
    fn new(label: &str) -> Result<Self, String> {
        let path = std::env::temp_dir().join(format!("fini-backup-{label}-{}", Uuid::new_v4()));
        fs::create_dir_all(&path).map_err(|error| error.to_string())?;
        Ok(Self(path))
    }
}
impl Drop for ArchiveFolder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
pub(super) struct Archive {
    _folder: ArchiveFolder,
    manifest: BackupManifest,
    spaces: Vec<Space>,
    quests: Vec<Quest>,
    marks: Vec<(String, QuestOccurrence)>,
    local_reminders: Vec<Reminder>,
    local_focus: Vec<FocusHistoryEntry>,
    local_snoozes: Vec<NotificationSnooze>,
}
impl Archive {
    fn import_space_snapshot(
        space_id: &str,
        bytes: &[u8],
    ) -> Result<(Space, Vec<Quest>, Vec<QuestOccurrence>), String> {
        let doc = LoroDoc::new();
        doc.import(bytes).map_err(|error| error.to_string())?;
        Self::read_space_doc(space_id, &doc)
    }

    pub(super) fn read_space_doc(
        space_id: &str,
        doc: &LoroDoc,
    ) -> Result<(Space, Vec<Quest>, Vec<QuestOccurrence>), String> {
        if doc.is_shallow()
            || doc
                .export_pending_updates()
                .map_err(|error| error.to_string())?
                .is_some()
        {
            return Err("archive snapshot is incomplete".into());
        }
        let meta = doc.get_map("meta");
        if meta.get("format").is_some() {
            return Err("unsupported backup format or version".into());
        }
        let space = Space {
            id: space_id.into(),
            name: Self::text(&meta, "name")?,
            item_order: 0,
            created_at: Self::text(&meta, "created_at")?,
        };
        let mut quests = Vec::new();
        doc.get_map("quests").for_each(|id, value| {
            quests.push(Self::map(value).and_then(|map| Self::quest(&map, space_id, id)));
        });
        let mut marks = Vec::new();
        doc.get_map("occurrences").for_each(|id, value| {
            marks.push(Self::map(value).and_then(|map| Self::occurrence(&map, id)));
        });
        Ok((
            space,
            quests.into_iter().collect::<Result<_, _>>()?,
            marks.into_iter().collect::<Result<_, _>>()?,
        ))
    }

    fn map(value: ValueOrContainer) -> Result<LoroMap, String> {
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

    fn text(map: &LoroMap, key: &str) -> Result<String, String> {
        Self::optional_text(map, key)?.ok_or_else(|| format!("missing text: {key}"))
    }

    fn quest(map: &LoroMap, space_id: &str, id: &str) -> Result<Quest, String> {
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
            space_id: space_id.into(),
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

    fn occurrence(map: &LoroMap, key: &str) -> Result<QuestOccurrence, String> {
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
                .map(|value| parse_energy_name(&value).ok_or("invalid occurrence energy"))
                .transpose()?,
            priority: Self::optional_text(map, "priority")?
                .map(|value| parse_priority_name(&value).ok_or("invalid occurrence priority"))
                .transpose()?,
            due_time: Self::optional_text(map, "due_time")?,
            created_at: Self::text(map, "created_at")?,
            updated_at: Self::text(map, "updated_at")?,
        })
    }

    pub(super) fn select_quests(
        quests: &[Quest],
        marks: &[(String, QuestOccurrence)],
        keep_old_spaces: bool,
    ) -> Result<Vec<Quest>, String> {
        let mut copies = BTreeMap::<&str, Vec<&Quest>>::new();
        for quest in quests {
            copies.entry(&quest.id).or_default().push(quest);
        }
        let move_targets: HashSet<_> = quests
            .iter()
            .filter_map(|q| q.moved_to.as_deref())
            .collect();
        let mut occurrences = BTreeMap::<(&str, &str), BTreeMap<_, _>>::new();
        if !keep_old_spaces {
            for (space, mark) in marks {
                if copies
                    .get(mark.quest_id.as_str())
                    .is_some_and(|group| group.len() > 1)
                {
                    occurrences
                        .entry((&mark.quest_id, space))
                        .or_default()
                        .insert(&mark.period_key, mark);
                }
            }
        }
        let mut selected = Vec::with_capacity(copies.len());
        for (id, group) in copies {
            if let [quest] = group.as_slice() {
                selected.push((*quest).clone());
                continue;
            }
            let error = |reason| {
                format!("More than one space contains quest {id}. {reason} Fini did not change the source files.")
            };
            if move_targets.contains(id) || group.iter().any(|q| q.moved_to.is_some()) {
                return Err(error("A quest move uses this ID."));
            }
            let mut live = group.iter().copied().filter(|q| q.deleted_at.is_none());
            let quest = live
                .next()
                .ok_or_else(|| error("No space has a live quest with this ID."))?;
            if live.next().is_some() {
                return Err(error("The data does not identify one current space."));
            }
            let marks = occurrences.get(&(id, &quest.space_id));
            for old in group.into_iter().filter(|old| old.deleted_at.is_some()) {
                if old
                    .deleted_at
                    .as_deref()
                    .and_then(crate::models::quest::parse_utc_timestamp)
                    .is_none()
                {
                    return Err(error("The deletion time is not valid."));
                }
                if keep_old_spaces {
                    continue;
                }
                let mut previous = old.clone();
                previous.space_id.clone_from(&quest.space_id);
                previous.deleted_at = None;
                if previous != *quest || occurrences.get(&(id, &old.space_id)) != marks {
                    return Err(error("The quest values or occurrence marks do not agree."));
                }
            }
            selected.push(quest.clone());
        }
        Ok(selected)
    }
}

fn open_zip(path: &Path) -> Result<Archive, String> {
    let file = File::open(path).map_err(|error| error.to_string())?;
    let mut zip = zip::ZipArchive::new(file).map_err(|error| error.to_string())?;
    let mut names = HashSet::new();
    for index in 0..zip.len() {
        let file = zip.by_index(index).map_err(|error| error.to_string())?;
        if file.is_dir()
            || file.enclosed_name().is_none()
            || file.name().contains('\\')
            || file
                .unix_mode()
                .is_some_and(|mode| mode & 0o170000 == 0o120000)
            || !names.insert(file.name().to_string())
        {
            return Err("backup has an unsafe or duplicate entry".to_string());
        }
    }
    let manifest: BackupManifest = {
        let mut file = zip
            .by_name(MANIFEST_NAME)
            .map_err(|error| error.to_string())?;
        let mut text = String::new();
        file.read_to_string(&mut text)
            .map_err(|error| error.to_string())?;
        serde_json::from_str(&text).map_err(|error| format!("invalid manifest.json: {error}"))?
    };
    validate_manifest(&manifest)?;
    let mut expected = HashSet::from([MANIFEST_NAME.to_string(), BACKUP_DB_NAME.to_string()]);
    if matches!(manifest.version, 4 | 5 | BACKUP_VERSION) {
        for space in &manifest.spaces {
            expected.insert(format!("spaces/{}/{SNAPSHOT_NAME}", space.id));
        }
    }
    if names != expected {
        return Err("backup has missing or undeclared entries".to_string());
    }
    let folder = ArchiveFolder::new("import")?;
    let db_path = folder.0.join(BACKUP_DB_NAME);
    {
        let mut input = zip
            .by_name(BACKUP_DB_NAME)
            .map_err(|error| error.to_string())?;
        let mut output = File::create(&db_path).map_err(|error| error.to_string())?;
        std::io::copy(&mut input, &mut output).map_err(|error| error.to_string())?;
    }
    let mut conn =
        SqliteConnection::establish(path_str(&db_path)?).map_err(|error| error.to_string())?;
    let mut archive = Archive {
        _folder: folder,
        manifest,
        spaces: Vec::new(),
        quests: Vec::new(),
        marks: Vec::new(),
        local_reminders: Vec::new(),
        local_focus: Vec::new(),
        local_snoozes: Vec::new(),
    };
    if archive.manifest.version == 3 {
        migrate_backup_schema(&mut conn)?;
        archive.spaces = list_old_spaces(&mut conn)?;
        archive.quests = list_old_quests(&mut conn)?;
        for mark in list_old_occurrences(&mut conn)? {
            let space = archive
                .quests
                .iter()
                .find(|quest| quest.id == mark.quest_id)
                .ok_or("archive occurrence has no quest")?
                .space_id
                .clone();
            archive.marks.push((space, mark));
        }
    } else {
        let decoder = (archive.manifest.version == 5)
            .then(|| LoroSpaceDocDataSource::new(&archive._folder.0))
            .transpose()?;
        let rows = spaces::table
            .select(Space::as_select())
            .load::<Space>(&mut conn)
            .map_err(|error| error.to_string())?;
        for declared in &archive.manifest.spaces {
            let mut file = zip
                .by_name(&format!("spaces/{}/{SNAPSHOT_NAME}", declared.id))
                .map_err(|error| error.to_string())?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)
                .map_err(|error| error.to_string())?;
            let (mut space, quests, marks) = match (archive.manifest.version, &decoder) {
                (BACKUP_VERSION, _) => {
                    LoroSpaceDocDataSource::import_backup_snapshot(&declared.id, &bytes)
                }
                (_, Some(decoder)) => decoder.import_snapshot(&declared.id, &bytes),
                _ => Archive::import_space_snapshot(&declared.id, &bytes),
            }?;
            let row = rows
                .iter()
                .find(|row| row.id == declared.id)
                .ok_or("archive local space row is missing")?;
            if space.name != declared.name {
                return Err("archive space name does not match manifest".to_string());
            }
            if row.name != space.name || row.created_at != space.created_at {
                return Err("archive local space row does not match snapshot".into());
            }
            let quest_ids = quests.iter().map(|quest| &quest.id).collect::<HashSet<_>>();
            let mut mark_ids = HashSet::new();
            if marks.iter().any(|mark| {
                !quest_ids.contains(&mark.quest_id)
                    || !mark_ids.insert((&mark.quest_id, &mark.period_key))
            }) {
                return Err(
                    "archive has an occurrence without a quest or a duplicate occurrence".into(),
                );
            }
            space.item_order = row.item_order;
            archive.spaces.push(space);
            archive.quests.extend(quests);
            archive
                .marks
                .extend(marks.into_iter().map(|mark| (declared.id.clone(), mark)));
        }
        if rows.len() != archive.spaces.len() {
            return Err("archive has undeclared local space rows".to_string());
        }
        archive.local_reminders = reminders::table
            .select(Reminder::as_select())
            .load(&mut conn)
            .map_err(|error| error.to_string())?;
        archive.local_focus = focus_history::table
            .select(FocusHistoryEntry::as_select())
            .load(&mut conn)
            .map_err(|error| error.to_string())?;
        archive.local_snoozes = notification_snoozes::table
            .select(NotificationSnooze::as_select())
            .load(&mut conn)
            .map_err(|error| error.to_string())?;
    }
    let ids = archive
        .spaces
        .iter()
        .map(|space| space.id.as_str())
        .collect::<HashSet<_>>();
    if ids
        != archive
            .manifest
            .spaces
            .iter()
            .map(|space| space.id.as_str())
            .collect::<HashSet<_>>()
        || archive.spaces.len() != archive.manifest.counts.spaces
        || archive.quests.len() != archive.manifest.counts.quests
        || archive.marks.len() != archive.manifest.counts.quest_occurrences
    {
        return Err("archive contents do not match manifest counts or spaces".to_string());
    }
    let quest_ids = archive
        .quests
        .iter()
        .map(|quest| quest.id.as_str())
        .collect::<HashSet<_>>();
    if archive.manifest.version == BACKUP_VERSION && quest_ids.len() != archive.quests.len() {
        return Err("The backup has the same quest in two spaces.".into());
    }
    if archive
        .local_reminders
        .iter()
        .any(|row| !quest_ids.contains(row.quest_id.as_str()))
        || archive
            .local_focus
            .iter()
            .any(|row| !quest_ids.contains(row.quest_id.as_str()))
    {
        return Err("archive local row has no quest".to_string());
    }
    let reminder_ids = archive
        .local_reminders
        .iter()
        .map(|row| row.id.as_str())
        .collect::<HashSet<_>>();
    if archive
        .local_snoozes
        .iter()
        .any(|row| !reminder_ids.contains(row.reminder_id.as_str()))
    {
        return Err("archive snooze has no reminder".to_string());
    }
    Ok(archive)
}

fn validate_manifest(manifest: &BackupManifest) -> Result<(), String> {
    if manifest.format != BACKUP_FORMAT || !matches!(manifest.version, 3 | 4 | 5 | BACKUP_VERSION) {
        return Err("unsupported backup format or version".to_string());
    }
    let mut ids = HashSet::new();
    for space in &manifest.spaces {
        let mut parts = Path::new(&space.id).components();
        if space.id.contains(['/', '\\', '\0'])
            || !matches!(parts.next(), Some(Component::Normal(_)))
            || parts.next().is_some()
            || !ids.insert(&space.id)
        {
            return Err("invalid or duplicate manifest space id".to_string());
        }
    }
    Ok(())
}
fn export_zip(
    path: &Path,
    manifest: &BackupManifest,
    db_path: &Path,
    snapshots: &BTreeMap<String, Vec<u8>>,
) -> Result<(), String> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    }
    let temporary = path.with_extension(format!("{}.tmp", Uuid::new_v4()));
    let result = (|| {
        let mut zip =
            zip::ZipWriter::new(File::create(&temporary).map_err(|error| error.to_string())?);
        let options =
            SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
        zip.start_file(MANIFEST_NAME, options)
            .map_err(|error| error.to_string())?;
        zip.write_all(&serde_json::to_vec_pretty(manifest).map_err(|error| error.to_string())?)
            .map_err(|error| error.to_string())?;
        zip.start_file(BACKUP_DB_NAME, options)
            .map_err(|error| error.to_string())?;
        std::io::copy(
            &mut File::open(db_path).map_err(|error| error.to_string())?,
            &mut zip,
        )
        .map_err(|error| error.to_string())?;
        for (id, bytes) in snapshots {
            zip.start_file(format!("spaces/{id}/{SNAPSHOT_NAME}"), options)
                .map_err(|error| error.to_string())?;
            zip.write_all(bytes).map_err(|error| error.to_string())?;
        }
        zip.finish()
            .map_err(|error| error.to_string())?
            .sync_all()
            .map_err(|error| error.to_string())?;
        fs::rename(&temporary, path).map_err(|error| error.to_string())?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result
}

fn space_map(
    local: &[Space],
    backup: &[Space],
    mappings: &[BackupSpaceMappingInput],
) -> Result<HashMap<String, String>, String> {
    let mut choices = HashMap::new();
    for mapping in mappings {
        if choices
            .insert(mapping.backup_space_id.as_str(), mapping)
            .is_some()
        {
            return Err("duplicate backup space mapping".to_string());
        }
    }
    let mut result = HashMap::new();
    for space in backup {
        if BUILTIN_SPACE_IDS.contains(&space.id.as_str())
            || local.iter().any(|row| row.id == space.id)
        {
            result.insert(space.id.clone(), space.id.clone());
            continue;
        }
        let Some(mapping) = choices.get(space.id.as_str()) else {
            continue;
        };
        let destination = match mapping.mode.as_str() {
            "create_new" => space.id.clone(),
            "use_existing" => {
                let id = mapping
                    .local_space_id
                    .as_deref()
                    .ok_or("existing local space id is required")?;
                if !local.iter().any(|space| space.id == id) {
                    return Err("selected local space does not exist".to_string());
                }
                id.to_string()
            }
            _ => return Err("invalid backup space mapping mode".to_string()),
        };
        result.insert(space.id.clone(), destination);
    }
    Ok(result)
}
fn list_conflicts(
    quests: &QuestRepository,
    archive: &Archive,
    selected: &[Quest],
    map: &HashMap<String, String>,
    db_session: &mut dyn DbSession,
) -> Result<Vec<BackupConflict>, String> {
    let mut result = Vec::new();
    for source in selected {
        let Some(destination) = map.get(&source.space_id) else {
            continue;
        };
        let mut backup = source.clone();
        backup.space_id = destination.clone();
        if let Some(local) = quests.find_local_quest(&backup.id, db_session)? {
            if local != backup {
                result.push(BackupConflict {
                    entity_type: "quest".to_string(),
                    id: backup.id.clone(),
                    title: backup.title.clone(),
                    local_summary: match &local.moved_to {
                        Some(id) => format!("{} (moved to {})", local.title, id),
                        None => format!("{} ({})", local.title, local.status),
                    },
                    backup_summary: format!("{} ({})", backup.title, backup.status),
                    local: serde_json::to_value(local).map_err(|error| error.to_string())?,
                    backup: serde_json::to_value(backup).map_err(|error| error.to_string())?,
                });
            }
        } else if LoroSpaceDocDataSource::quest_id_is_unavailable(db_session, &backup.id)? {
            return Err("Fini already has this quest.".into());
        }
    }
    for (space, backup) in &archive.marks {
        let Some(source) = selected
            .iter()
            .find(|quest| quest.id == backup.quest_id && &quest.space_id == space)
        else {
            continue;
        };
        let Some(destination) = map.get(space) else {
            continue;
        };
        let local = quests.find_local_occurrence_mark(
            destination,
            &backup.quest_id,
            &backup.period_key,
            source.moved_to.is_some(),
            db_session,
        )?;
        if let Some(local) = local {
            if local != *backup {
                result.push(BackupConflict {
                    entity_type: "quest_occurrence".to_string(),
                    id: backup.sync_id(),
                    title: backup.period_key.clone(),
                    local_summary: local.status.clone().unwrap_or_else(|| "open".to_string()),
                    backup_summary: backup.status.clone().unwrap_or_else(|| "open".to_string()),
                    local: serde_json::to_value(local).map_err(|error| error.to_string())?,
                    backup: serde_json::to_value(backup).map_err(|error| error.to_string())?,
                });
            }
        }
    }
    Ok(result)
}

fn create_backup_schema(conn: &mut SqliteConnection) -> Result<(), String> {
    conn.batch_execute("CREATE TABLE spaces (id TEXT PRIMARY KEY NOT NULL, name TEXT NOT NULL, item_order INTEGER NOT NULL, created_at TEXT NOT NULL);
        CREATE TABLE reminders (id TEXT PRIMARY KEY NOT NULL, quest_id TEXT NOT NULL, type TEXT NOT NULL CHECK(type IN ('relative','absolute')), mm_offset INTEGER, due_at_utc TEXT, created_at TEXT NOT NULL, scheduled_notification_id TEXT);
        CREATE TABLE focus_history (id TEXT PRIMARY KEY NOT NULL, quest_id TEXT NOT NULL, space_id TEXT NOT NULL, trigger TEXT NOT NULL CHECK(trigger IN ('manual','reminder','restore','system')), created_at TEXT NOT NULL);
        CREATE TABLE notification_snoozes (reminder_id TEXT PRIMARY KEY NOT NULL, fire_at_utc TEXT NOT NULL, created_at TEXT NOT NULL);")
        .map_err(|error| error.to_string())
}
#[derive(QueryableByName)]
struct ColumnNameRow {
    #[diesel(sql_type = Text)]
    name: String,
}
#[derive(QueryableByName)]
struct LegacyRankRow {
    #[diesel(sql_type = Text)]
    id: String,
    #[diesel(sql_type = Double)]
    order_rank: f64,
}
/// Normalize only the extracted historical archive. Never run the live migration source here.
fn migrate_backup_schema(conn: &mut SqliteConnection) -> Result<(), String> {
    for (table, column, definition) in [
        ("quests", "is_checklist", "BOOLEAN NOT NULL DEFAULT 0"),
        ("quests", "checklist_base", "TEXT"),
        ("quest_occurrences", "checklist_base", "TEXT"),
    ] {
        let columns = diesel::sql_query(format!("SELECT name FROM pragma_table_info('{table}')"))
            .load::<ColumnNameRow>(conn)
            .map_err(|error| error.to_string())?;
        if columns.is_empty() {
            return Err(format!("backup database is missing required table {table}"));
        }
        if !columns.iter().any(|row| row.name == column) {
            conn.batch_execute(&format!(
                "ALTER TABLE {table} ADD COLUMN {column} {definition}"
            ))
            .map_err(|error| error.to_string())?;
        }
    }
    let rows = diesel::sql_query("SELECT id, CAST(order_rank AS REAL) AS order_rank FROM quests WHERE typeof(order_rank) IN ('real', 'integer')").load::<LegacyRankRow>(conn).map_err(|error| error.to_string())?;
    for row in rows {
        diesel::update(quests::table.find(row.id))
            .set(quests::order_rank.eq(Rank::from_legacy(row.order_rank)))
            .execute(conn)
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}
fn path_str(path: &Path) -> Result<&str, String> {
    path.to_str()
        .ok_or_else(|| "path must be valid UTF-8".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repositories::{DbDataSource, DbSession, DieselDbDataSource};
    use crate::services::db::DbPool;
    use std::sync::{Arc, Mutex};

    #[test]
    fn keep_local_imports_occurrences_only_in_the_same_space() {
        let folder = ArchiveFolder::new("keep-local-test").unwrap();
        let repositories = |name: &str| {
            let root = folder.0.join(name);
            fs::create_dir(&root).unwrap();
            let docs = Arc::new(LoroSpaceDocDataSource::new(&root).unwrap());
            let db = Arc::new(DieselDbDataSource::new(DbPool::open_for_test(
                &root.join("fini.db"),
            )));
            (
                SpaceRepository::new(docs.clone(), db.clone()),
                QuestRepository::new(docs, db),
            )
        };
        let (spaces, quests) = repositories("backup");
        let quest = quests
            .create(serde_json::from_str(r#"{"space_id":"1","title":"Backup quest"}"#).unwrap())
            .unwrap();
        let date = "2026-01-03T00:00:00Z";
        let mut mark = QuestOccurrence::new(&quest.id, "2026-01-03", date);
        mark.status = Some(OCCURRENCE_COMPLETED.into());
        mark.closed_at = Some(date.into());
        quests.update_occurrence(&mark).unwrap();
        let path = folder.0.join("backup.zip");
        export_backup(&spaces, &path, std::slice::from_ref(&quest.space_id)).unwrap();
        assert_eq!(
            open_zip(&path).unwrap().marks,
            vec![(quest.space_id.clone(), mark.clone())]
        );

        for (space_id, count) in [("2", 0), ("1", 1)] {
            let (spaces, quests) = repositories(space_id);
            let local = Quest {
                space_id: space_id.into(),
                title: "Local quest".into(),
                ..quest.clone()
            };
            quests.import_quest(&local).unwrap();
            let preflight = compare_import(&spaces, &quests, &path, &[]).unwrap();
            assert_eq!(preflight.conflicts.len(), 1);
            assert_eq!(preflight.conflicts[0].entity_type, "quest");
            assert_eq!(preflight.conflicts[0].id, local.id);
            let result = import_backup(
                &spaces,
                &quests,
                &path,
                &[],
                &[BackupConflictResolutionInput {
                    entity_type: "quest".into(),
                    id: local.id.clone(),
                    resolution: "local".into(),
                }],
            )
            .unwrap();
            assert_eq!(quests.get(&local.id).unwrap(), local);
            assert_eq!((result.quests, result.quest_occurrences), (0, count));
            let expected = if count == 0 { None } else { Some(mark.clone()) };
            assert_eq!(
                quests.find_occurrence(&local.id, &mark.period_key).unwrap(),
                expected
            );
            if count == 0 {
                let local_mark = QuestOccurrence {
                    status: Some(OCCURRENCE_ABANDONED.into()),
                    ..mark.clone()
                };
                quests.update_occurrence(&local_mark).unwrap();
                let preflight = compare_import(&spaces, &quests, &path, &[]).unwrap();
                assert_eq!(preflight.conflicts.len(), 1);
                assert_eq!(preflight.conflicts[0].entity_type, "quest");
            }
        }
    }

    #[test]
    fn backup_rejects_unavailable_quest_id() {
        let source = ArchiveFolder::new("unavailable-id-source-test").unwrap();
        let target = ArchiveFolder::new("unavailable-id-target-test").unwrap();
        let repositories = |folder: &ArchiveFolder| {
            let docs = Arc::new(LoroSpaceDocDataSource::new(&folder.0).unwrap());
            let db = Arc::new(DieselDbDataSource::new(DbPool::open_for_test(
                &folder.0.join("fini.db"),
            )));
            (
                SpaceRepository::new(docs.clone(), db.clone()),
                QuestRepository::new(docs, db),
            )
        };
        let (source_spaces, source_quests) = repositories(&source);
        let quest = source_quests
            .create(serde_json::from_str(r#"{"space_id":"1","title":"Backup quest"}"#).unwrap())
            .unwrap();
        let path = source.0.join("backup.zip");
        export_backup(&source_spaces, &path, &["1".into()]).unwrap();
        let bytes = fs::read(&path).unwrap();

        let (spaces, quests) = repositories(&target);
        let local = quests
            .create(serde_json::from_str(r#"{"space_id":"1","title":"Local quest"}"#).unwrap())
            .unwrap();
        let key = LoroSpaceDocDataSource::old_quest_key(&quest.id);
        assert!(compare_import(&spaces, &quests, &path, &[])
            .unwrap()
            .conflicts
            .is_empty());
        spaces
            .local_data()
            .write_transaction(|db| db.write(LocalWrite::Setting(key.clone(), "1".into())))
            .unwrap();

        let result = compare_import(&spaces, &quests, &path, &[]);
        let error = "Fini already has this quest.";
        assert_eq!(
            import_backup(&spaces, &quests, &path, &[], &[]).unwrap_err(),
            error
        );
        assert_eq!(
            import_cli(&spaces, &quests, &path, true).unwrap_err(),
            error
        );
        assert_eq!(quests.get(&local.id).unwrap(), local);
        assert!(quests.find_stored_record(&quest.id).unwrap().is_none());
        assert_eq!(
            spaces
                .local_data()
                .read(|db| db.find_setting(&key))
                .unwrap(),
            Some("1".into())
        );
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(result.err().as_deref(), Some(error));
    }

    #[test]
    fn import_v4_keeps_one_live_quest_and_its_focus_history() {
        let folder = ArchiveFolder::new("v4-import-test").unwrap();
        let db_path = folder.0.join(BACKUP_DB_NAME);
        let mut conn = SqliteConnection::establish(path_str(&db_path).unwrap()).unwrap();
        create_backup_schema(&mut conn).unwrap();
        let date = "2025-01-03T00:00:00Z";
        let space_names = [("1", "Personal"), ("2", "Family")];
        for (id, name) in space_names {
            diesel::insert_into(spaces::table)
                .values((
                    spaces::id.eq(id),
                    spaces::name.eq(name),
                    spaces::created_at.eq(date),
                    spaces::item_order.eq(0),
                ))
                .execute(&mut conn)
                .unwrap();
        }
        conn.batch_execute(
            "INSERT INTO focus_history (id, quest_id, space_id, trigger, created_at)
            VALUES ('focus', 'quest', '1', 'manual', '2025-01-03T00:00:00Z');",
        )
        .unwrap();
        drop(conn);
        let manifest = BackupManifest {
            format: BACKUP_FORMAT.into(),
            version: 4,
            app_version: "0.4.1".into(),
            exported_at: date.into(),
            domains: vec![
                "spaces".into(),
                "quests".into(),
                "quest_occurrences".into(),
                "focus_history".into(),
            ],
            spaces: space_names
                .into_iter()
                .map(|(id, name)| ManifestSpace {
                    id: id.into(),
                    name: name.into(),
                })
                .collect(),
            counts: ManifestCounts {
                spaces: 2,
                quests: 2,
                quest_occurrences: 2,
            },
        };
        let path = folder.0.join("source.zip");
        let target = ArchiveFolder::new("v4-import-target-test").unwrap();
        let docs: Arc<dyn SpaceDocDataSource> =
            Arc::new(LoroSpaceDocDataSource::new(&target.0).unwrap());
        let db: Arc<dyn DbDataSource> = Arc::new(DieselDbDataSource::new(DbPool::open_for_test(
            &target.0.join("target.db"),
        )));
        let spaces = SpaceRepository::new(docs.clone(), db.clone());
        let quests = QuestRepository::new(docs, db);

        for (deleted, different_title) in [(false, false), (true, true), (true, false)] {
            let mut snapshots = BTreeMap::new();
            for (id, name) in space_names {
                let doc = LoroDoc::new();
                let meta = doc.get_map("meta");
                meta.insert("name", name).unwrap();
                meta.insert("created_at", date).unwrap();
                let quest = doc.get_map("quests").ensure_mergeable_map("quest").unwrap();
                let rank = Rank::from_legacy(0.0);
                for (key, value) in [
                    ("title", if different_title { name } else { "Family" }),
                    ("status", "active"),
                    ("energy", "medium"),
                    ("priority", "medium"),
                    ("order_rank", rank.as_str()),
                    ("created_at", date),
                    ("updated_at", date),
                ] {
                    quest.insert(key, value).unwrap();
                }
                if id == "1" && deleted {
                    quest.insert("deleted_at", date).unwrap();
                }
                let mark = doc
                    .get_map("occurrences")
                    .ensure_mergeable_map("quest/2025-01-03")
                    .unwrap();
                for (key, value) in [
                    ("status", "completed"),
                    ("created_at", date),
                    ("updated_at", date),
                ] {
                    mark.insert(key, value).unwrap();
                }
                snapshots.insert(id.into(), doc.export(loro::ExportMode::Snapshot).unwrap());
            }
            export_zip(&path, &manifest, &db_path, &snapshots).unwrap();
            let bytes = fs::read(&path).unwrap();
            let result = import_cli(&spaces, &quests, &path, true);
            if deleted && !different_title {
                let result = result.unwrap();
                assert_eq!((result.quests, result.quest_occurrences), (1, 1));
                let quest = quests.get("quest").unwrap();
                assert_eq!((&*quest.space_id, &*quest.title), ("2", "Family"));
            } else {
                assert!(result
                    .unwrap_err()
                    .contains("More than one space contains quest quest"));
                assert!(quests.find_stored_record("quest").unwrap().is_none());
            }
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }
        let exported = folder.0.join("export.zip");
        export_backup(&spaces, &exported, &["2".into()]).unwrap();
        assert!(open_zip(&exported).unwrap().local_focus.is_empty());
        export_backup(&spaces, &exported, &["1".into(), "2".into()]).unwrap();
        let archive = open_zip(&exported).unwrap();
        assert_eq!(archive.local_focus.len(), 1);
        assert_eq!(archive.local_focus[0].space_id, "1");
    }

    /// Change the space after the database read ends, before the archive is written.
    struct RenameDbDataSource {
        db: Arc<dyn DbDataSource>,
        docs: Arc<dyn SpaceDocDataSource>,
        space: Mutex<Option<Space>>,
    }

    impl DbDataSource for RenameDbDataSource {
        fn read_session(
            &self,
            work: &mut dyn FnMut(&mut dyn DbSession) -> Result<(), String>,
        ) -> Result<(), String> {
            self.db.read_session(work)?;
            let space = self.space.lock().unwrap().take().unwrap();
            self.docs.update_space(&space)
        }

        fn write_session(
            &self,
            work: &mut dyn FnMut(&mut dyn DbSession) -> Result<(), String>,
        ) -> Result<(), String> {
            self.db.write_session(work)
        }
    }

    #[test]
    fn export_uses_captured_metadata_when_a_space_changes_after_read() {
        let folder = ArchiveFolder::new("captured-metadata-test").unwrap();
        let docs: Arc<dyn SpaceDocDataSource> =
            Arc::new(LoroSpaceDocDataSource::new(&folder.0).unwrap());
        let db: Arc<dyn DbDataSource> = Arc::new(DieselDbDataSource::new(DbPool::open_for_test(
            &folder.0.join("source.db"),
        )));
        let spaces = SpaceRepository::new(docs.clone(), db.clone());
        let original = Space {
            id: "captured-space".to_string(),
            name: "Before".to_string(),
            item_order: 17,
            created_at: "2026-01-01T00:00:00Z".to_string(),
        };
        spaces.create_space(&original).unwrap();
        let quests = QuestRepository::new(docs.clone(), db.clone());
        let quest = quests
            .create(
                serde_json::from_value(serde_json::json!({
                    "space_id": original.id,
                    "title": "Backup quest",
                }))
                .unwrap(),
            )
            .unwrap();
        let renamed = Space {
            name: "Renamed".to_string(),
            created_at: "2026-02-01T00:00:00Z".to_string(),
            ..original.clone()
        };
        let racing = SpaceRepository::new(
            docs.clone(),
            Arc::new(RenameDbDataSource {
                db: db.clone(),
                docs: docs.clone(),
                space: Mutex::new(Some(renamed.clone())),
            }),
        );
        let path = folder.0.join("backup.zip");
        let exported = export_backup(&racing, &path, std::slice::from_ref(&original.id)).unwrap();
        docs.set_local_data(db);
        assert_eq!(spaces.get(&original.id).unwrap(), renamed);
        assert_eq!(exported.manifest.spaces[0].name, original.name);

        // A later rename must not change any metadata in the archive.
        docs.update_space(&Space {
            name: "After".to_string(),
            ..renamed
        })
        .unwrap();
        assert!(open_backup(&path).unwrap().valid);
        let archive = open_zip(&path).unwrap();
        assert_eq!(archive.spaces, vec![original.clone()]);
        assert_eq!(archive.manifest.spaces.len(), 1);
        let declared = &archive.manifest.spaces[0];
        assert_eq!(archive.manifest.counts.quests, 1);
        let mut conn =
            SqliteConnection::establish(path_str(&archive._folder.0.join(BACKUP_DB_NAME)).unwrap())
                .unwrap();
        let rows = spaces::table
            .select(Space::as_select())
            .load::<Space>(&mut conn)
            .unwrap();
        assert_eq!(rows, vec![original.clone()]);
        let mut zip = zip::ZipArchive::new(File::open(&path).unwrap()).unwrap();
        let mut bytes = Vec::new();
        zip.by_name(&format!("spaces/{}/{SNAPSHOT_NAME}", original.id))
            .unwrap()
            .read_to_end(&mut bytes)
            .unwrap();
        let (space, quests, marks) =
            LoroSpaceDocDataSource::import_backup_snapshot(&original.id, &bytes).unwrap();
        assert_eq!((&declared.id, &declared.name), (&space.id, &space.name));
        assert_eq!(space.created_at, rows[0].created_at);
        assert_eq!(quests, vec![quest.clone()]);
        assert!(marks.is_empty());

        let target_folder = ArchiveFolder::new("captured-metadata-import-test").unwrap();
        let target_docs: Arc<dyn SpaceDocDataSource> =
            Arc::new(LoroSpaceDocDataSource::new(&target_folder.0).unwrap());
        let target_db: Arc<dyn DbDataSource> = Arc::new(DieselDbDataSource::new(
            DbPool::open_for_test(&target_folder.0.join("target.db")),
        ));
        let target_spaces = SpaceRepository::new(target_docs.clone(), target_db.clone());
        let target_quests = QuestRepository::new(target_docs, target_db);
        let result = import_backup(
            &target_spaces,
            &target_quests,
            &path,
            &[BackupSpaceMappingInput {
                backup_space_id: original.id.clone(),
                mode: "create_new".to_string(),
                local_space_id: None,
            }],
            &[],
        )
        .unwrap();
        assert!(result.imported);
        assert_eq!(target_spaces.get(&original.id).unwrap(), original);
        assert_eq!(target_quests.get(&quest.id).unwrap(), quest);
    }
}
