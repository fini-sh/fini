use std::collections::BTreeMap;

use super::quest_repository::QuestChange;
use super::DbSession;
use crate::models::{Quest, QuestOccurrence};

pub type QuestEdit<'a> = dyn FnMut(&Quest, &[QuestOccurrence]) -> Result<QuestChange, String> + 'a;

/// One native document owns each quest, its text, and its occurrence marks.
/// Space ids are local read context, never native quest fields.
pub trait QuestDocDataSource: Send + Sync {
    fn close(&self);
    fn get(&self, id: &str, space: &str, db: Option<&mut dyn DbSession>) -> Result<Quest, String>;
    fn create(&self, quest: &Quest, db: Option<&mut dyn DbSession>) -> Result<(), String>;
    fn write(&self, quest: &Quest, db: Option<&mut dyn DbSession>) -> Result<(), String>;
    fn quest_edit(
        &self,
        id: &str,
        space: &str,
        edit: &mut QuestEdit<'_>,
        db: Option<&mut dyn DbSession>,
    ) -> Result<Vec<u8>, String>;
    fn occurrences(
        &self,
        id: &str,
        db: Option<&mut dyn DbSession>,
    ) -> Result<Vec<QuestOccurrence>, String>;
    fn write_occurrence(
        &self,
        day: &QuestOccurrence,
        db: Option<&mut dyn DbSession>,
    ) -> Result<(), String>;
    fn delete_occurrence(
        &self,
        id: &str,
        day: &str,
        db: Option<&mut dyn DbSession>,
    ) -> Result<(), String>;
    fn version_vector(
        &self,
        id: &str,
        db: Option<&mut dyn DbSession>,
    ) -> Result<BTreeMap<u64, i32>, String>;
    fn export_snapshot(&self, id: &str, db: Option<&mut dyn DbSession>) -> Result<Vec<u8>, String>;
    fn import_updates(
        &self,
        id: &str,
        bytes: &[u8],
        read_current: bool,
        db: Option<&mut dyn DbSession>,
    ) -> Result<(), String>;
    fn sync_updates(&self, id: &str, db: Option<&mut dyn DbSession>) -> Result<(), String>;
    fn list_history(
        &self,
        id: &str,
        space: &str,
        field: &str,
        db: Option<&mut dyn DbSession>,
    ) -> Result<Vec<Quest>, String>;
}
