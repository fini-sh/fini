use std::collections::BTreeMap;

use super::quest_repository::QuestChange;
use crate::models::{FocusHistoryEntry, Quest, QuestOccurrence};

pub type QuestEdit<'a> = dyn FnMut(&Quest, &[QuestOccurrence]) -> Result<(QuestChange, Option<FocusHistoryEntry>), String>
    + 'a;

/// One native document owns each quest, its text, and its occurrence marks.
/// Space ids are local read context, never native quest fields.
pub trait QuestDocDataSource: Send + Sync {
    fn close(&self);
    fn get(&self, id: &str, space: &str) -> Result<Quest, String>;
    fn create(&self, quest: &Quest) -> Result<(), String>;
    fn write(&self, quest: &Quest) -> Result<(), String>;
    fn quest_edit(
        &self,
        id: &str,
        space: &str,
        edit: &mut QuestEdit<'_>,
    ) -> Result<(Vec<u8>, Option<FocusHistoryEntry>), String>;
    fn occurrences(&self, id: &str) -> Result<Vec<QuestOccurrence>, String>;
    fn write_occurrence(&self, day: &QuestOccurrence) -> Result<(), String>;
    fn delete_occurrence(&self, id: &str, day: &str) -> Result<(), String>;
    fn version_vector(&self, id: &str) -> Result<BTreeMap<u64, i32>, String>;
    fn export_snapshot(&self, id: &str) -> Result<Vec<u8>, String>;
    fn import_updates(&self, id: &str, bytes: &[u8]) -> Result<(), String>;
    fn sync_updates(&self, id: &str) -> Result<(), String>;
    fn list_history(&self, id: &str, space: &str, field: &str) -> Result<Vec<Quest>, String>;
}
