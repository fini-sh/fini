use super::{DbDataSource, DbSession, LocalWrite, SpaceDocDataSource};
use crate::models::{
    ChannelKind, CreateSpaceInput, Quest, QuestOccurrence, Reminder, Space, UpdateSpaceInput,
};
use crate::services::db::utc_now;
use std::sync::Arc;

#[derive(Clone)]
pub struct SpaceRepository {
    docs: Arc<dyn SpaceDocDataSource>,
    db: Arc<dyn DbDataSource>,
}
impl SpaceRepository {
    pub fn new(docs: Arc<dyn SpaceDocDataSource>, db: Arc<dyn DbDataSource>) -> Self {
        docs.set_local_data(db.clone());
        Self { docs, db }
    }
    pub fn list(&self) -> Result<Vec<Space>, String> {
        let rows = self.db.read(|db| db.list_spaces())?;
        let mut result = Vec::new();
        for mut row in rows {
            let space = self.docs.space(&row.id)?;
            row.name = space.name;
            row.created_at = space.created_at;
            result.push(row);
        }
        Ok(result)
    }
    pub(crate) fn list_in(&self, db: &mut dyn DbSession) -> Result<Vec<Space>, String> {
        db.list_spaces()?
            .into_iter()
            .map(|mut row| {
                let space = self.docs.space_in(&row.id, db)?;
                row.name = space.name;
                row.created_at = space.created_at;
                Ok(row)
            })
            .collect()
    }
    pub fn get(&self, id: &str) -> Result<Space, String> {
        let mut row = self
            .db
            .read(|db| db.list_spaces())?
            .into_iter()
            .find(|space| space.id == id)
            .ok_or_else(|| format!("space {id} not found"))?;
        let space = self.docs.space(id)?;
        row.name = space.name;
        row.created_at = space.created_at;
        Ok(row)
    }
    pub fn status(&self) -> Result<Vec<super::SpaceStatus>, String> {
        Ok(self
            .db
            .read(|db| db.list_spaces())?
            .into_iter()
            .map(|row| {
                self.docs
                    .space_status(&row.id)
                    .unwrap_or_else(|error| super::SpaceStatus {
                        id: row.id,
                        name: None,
                        state: super::SpaceLoadState::Failed,
                        error: Some(error),
                    })
            })
            .collect())
    }
    pub fn start(&self, id: &str) -> Result<(), String> {
        if !self
            .db
            .read(|db| db.list_spaces())?
            .iter()
            .any(|row| row.id == id)
        {
            return Err(format!("space {id} not found"));
        }
        self.docs.start_space(id)
    }
    pub fn create(&self, input: CreateSpaceInput) -> Result<Space, String> {
        let row = Space {
            id: uuid::Uuid::new_v4().to_string(),
            name: input.name,
            item_order: input.item_order,
            created_at: utc_now(),
        };
        self.create_space(&row)?;
        Ok(row)
    }
    /// A peer or backup can create a space with its existing identity.
    pub fn create_space(&self, space: &Space) -> Result<(), String> {
        self.docs.create_space(space)?;
        self.db.write_transaction(|db| {
            db.write(LocalWrite::Space(space.clone()))?;
            self.docs.space_in(&space.id, db).map(|_| ())
        })
    }
    pub(crate) fn create_space_in(
        &self,
        space: &Space,
        db: &mut dyn DbSession,
    ) -> Result<(), String> {
        self.docs.create_space_in(space, db)
    }
    pub fn update(&self, id: &str, input: UpdateSpaceInput) -> Result<Space, String> {
        if input.name.is_none() && input.item_order.is_none() {
            return self.get(id);
        }
        self.db.write_transaction(|db| {
            let row = db
                .list_spaces()?
                .into_iter()
                .find(|space| space.id == id)
                .ok_or_else(|| format!("space {id} not found"))?;
            let mut space = match input.name {
                Some(name) => self.docs.update_space_in(id, &name, db)?,
                None => self.docs.space_in(id, db)?,
            };
            if let Some(order) = input.item_order {
                db.write(LocalWrite::SpaceOrder(id.into(), order))?;
            }
            space.item_order = input.item_order.unwrap_or(row.item_order);
            Ok(space)
        })
    }
    pub fn delete(&self, id: &str) -> Result<Vec<(String, Vec<Reminder>)>, String> {
        if ["1", "2", "3"].contains(&id) {
            return Err("a built-in space cannot be deleted".to_string());
        }
        let captured = self.db.write_transaction(|db| {
            let mut captured = Vec::new();
            for quest in self.docs.list_quests_in(id, db)? {
                let quest_id = quest.id;
                captured.push((quest_id.clone(), db.quest_reminders(&quest_id)?));
                db.write(LocalWrite::DeleteQuestReminders(quest_id.clone()))?;
                db.write(LocalWrite::DeleteFocusHistory(quest_id.clone()))?;
                db.write(LocalWrite::RemoveQuestSpace(quest_id, id.to_string()))?;
            }
            for mut mapping in db
                .list_mappings()?
                .into_iter()
                .filter(|mapping| mapping.space_id == id && mapping.end_of_sync_at.is_none())
            {
                mapping.end_of_sync_at = Some(utc_now());
                db.write(LocalWrite::Mapping(mapping))?;
            }
            db.write(LocalWrite::DeleteSpace(id.to_string()))?;
            Ok(captured)
        })?;
        if let Err(error) = self.docs.delete_space_files(id) {
            log::warn!("Could not delete files for space {id}: {error}");
        }
        Ok(captured)
    }
    pub fn list_quests(&self, id: &str) -> Result<Vec<Quest>, String> {
        self.docs.list_quests(id)
    }
    pub fn list_occurrences(&self, id: &str) -> Result<Vec<QuestOccurrence>, String> {
        self.docs.list_occurrences(id)
    }
    pub fn version_vector(&self, id: &str) -> Result<Vec<u8>, String> {
        self.docs.version_vector(id)
    }
    pub(crate) fn record_space_device(
        &self,
        space: &str,
        vector: &[u8],
        peer: &str,
        key: &str,
        kind: ChannelKind,
        local_key: &str,
    ) -> Result<bool, String> {
        self.docs
            .record_space_device(space, vector, peer, key, kind, local_key)
    }
    pub fn compare_version_vector(&self, id: &str, peer: &[u8]) -> Result<bool, String> {
        self.docs.compare_version_vector(id, peer)
    }
    pub fn export_updates(&self, id: &str, peer: &[u8]) -> Result<Vec<u8>, String> {
        self.docs.export_updates(id, peer)
    }
    pub fn import_updates(&self, id: &str, bytes: &[u8]) -> Result<(), String> {
        self.docs.import_updates(id, bytes)
    }
    pub fn export_snapshot(&self, id: &str) -> Result<Vec<u8>, String> {
        self.docs.export_snapshot(id)
    }
    pub fn export_backup_snapshot(
        &self,
        id: &str,
        db: &mut dyn super::DbSession,
    ) -> Result<Vec<u8>, String> {
        self.docs.export_backup_snapshot(id, db)
    }
    /// Decode an archive without changing loaded docs or device rows.
    pub fn import_snapshot(
        &self,
        id: &str,
        bytes: &[u8],
    ) -> Result<(Space, Vec<Quest>, Vec<QuestOccurrence>), String> {
        self.docs.import_snapshot(id, bytes)
    }
    pub fn export_snapshot_file(&self, id: &str) -> Result<(), String> {
        self.docs.export_snapshot_file(id)
    }
    pub fn compare_update_files(&self) -> Result<Vec<String>, String> {
        self.docs.compare_update_files()
    }
    pub fn local_data(&self) -> Arc<dyn DbDataSource> {
        self.db.clone()
    }
}
