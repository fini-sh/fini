use super::quest_doc_data_source::QuestEdit;
use crate::models::{ChannelKind, Quest, QuestOccurrence, Space};

/// The stored space data. Reads include deleted keys; repositories select
/// one copy per quest id before they apply public filters.
#[derive(Clone, Copy, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SpaceLoadState {
    Unloaded,
    Loading,
    Ready,
    Failed,
}

#[derive(Clone, serde::Serialize)]
pub struct SpaceStatus {
    pub id: String,
    pub name: Option<String>,
    pub state: SpaceLoadState,
    pub error: Option<String>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct QuestDevice {
    pub space_id: String,
    pub quest_id: String,
    pub quest_number: String,
    pub device_id: String,
}

pub struct SpacePeer<'a> {
    pub device_id: &'a str,
    pub key: &'a str,
    pub kind: ChannelKind,
    pub local_key: &'a str,
}

pub trait SpaceDocDataSource: Send + Sync {
    /// Global reads use the current local membership, not folder presence.
    fn set_local_data(&self, _db: std::sync::Arc<dyn super::DbDataSource>) {}
    fn space_status(&self, id: &str) -> Result<SpaceStatus, String> {
        let space = self.space(id)?;
        Ok(SpaceStatus {
            id: id.into(),
            name: Some(space.name),
            state: SpaceLoadState::Ready,
            error: None,
        })
    }
    fn space(&self, id: &str) -> Result<Space, String> {
        self.list_spaces()?
            .into_iter()
            .find(|space| space.id == id)
            .ok_or_else(|| format!("space not found: {id}"))
    }
    fn space_in(&self, id: &str, db: &mut dyn super::DbSession) -> Result<Space, String>;
    /// Read the stored space doc into its cache; a valid cache needs no read.
    /// An explicit call can read again after failure. It does not reset data or start services.
    fn start_space(&self, id: &str) -> Result<(), String> {
        self.space(id).map(|_| ())
    }
    fn close(&self) {}
    fn compare_space_files(&self, id: &str) -> Result<(), String> {
        self.space(id).map(|_| ())
    }
    /// Release a cache after a confirmed local membership removal; never delete bytes.
    fn release_space(&self, _id: &str) {}
    fn list_spaces(&self) -> Result<Vec<Space>, String>;
    fn list_quests(&self, space_id: &str) -> Result<Vec<Quest>, String>;
    fn list_occurrences(&self, space_id: &str) -> Result<Vec<QuestOccurrence>, String>;
    fn list_quests_in(
        &self,
        space_id: &str,
        _db: &mut dyn super::DbSession,
    ) -> Result<Vec<Quest>, String> {
        self.list_quests(space_id)
    }
    fn list_occurrences_in(
        &self,
        space_id: &str,
        _db: &mut dyn super::DbSession,
    ) -> Result<Vec<QuestOccurrence>, String> {
        self.list_occurrences(space_id)
    }
    fn get_quest(&self, id: &str) -> Result<Option<Quest>, String>;
    fn find_quest(
        &self,
        id: &str,
        db_session: &mut dyn super::DbSession,
    ) -> Result<Option<Quest>, String>;
    fn create_space(&self, space: &Space) -> Result<(), String>;
    fn create_space_in(&self, space: &Space, db: &mut dyn super::DbSession) -> Result<(), String>;
    fn update_space(&self, space: &Space) -> Result<(), String>;
    fn update_space_in(
        &self,
        id: &str,
        name: &str,
        db: &mut dyn super::DbSession,
    ) -> Result<Space, String>;
    fn delete_space_files(&self, space_id: &str) -> Result<(), String>;
    fn create_quest(&self, space_id: &str, quest: &Quest) -> Result<(), String>;
    /// Write quest values from a backup, including a moved deletion record.
    fn write_quest(&self, space_id: &str, quest: &Quest) -> Result<(), String>;
    fn write_quest_in(&self, quest: &Quest, db: &mut dyn super::DbSession) -> Result<(), String>;
    fn update_quest(&self, space_id: &str, quest: &Quest) -> Result<(), String>;
    fn write_quest_edit(
        &self,
        space: &str,
        id: &str,
        edit: &mut QuestEdit<'_>,
        db: &mut dyn super::DbSession,
    ) -> Result<(), String>;
    fn move_quest_space(
        &self,
        id: &str,
        source: &str,
        destination: &str,
    ) -> Result<(Quest, Vec<QuestOccurrence>), String>;
    fn write_occurrence(&self, space_id: &str, occurrence: &QuestOccurrence) -> Result<(), String>;
    fn update_occurrence_mark(
        &self,
        space_id: &str,
        mark: &QuestOccurrence,
        db_session: &mut dyn super::DbSession,
    ) -> Result<(), String>;
    fn delete_occurrence(
        &self,
        space_id: &str,
        quest_id: &str,
        period_key: &str,
    ) -> Result<(), String>;
    fn version_vector(&self, space_id: &str) -> Result<Vec<u8>, String>;
    /// Record the local device before a content frame goes to a peer.
    /// The session supplies the peer key.
    fn record_space_device(
        &self,
        space: &str,
        vector: &[u8],
        peer: &str,
        key: &str,
        kind: ChannelKind,
        local_key: &str,
    ) -> Result<bool, String>;
    fn list_quest_devices(
        &self,
        space: &str,
        peer: &SpacePeer<'_>,
    ) -> Result<Vec<QuestDevice>, String>;
    fn accept_quest_device(
        &self,
        device: &QuestDevice,
        peer: &SpacePeer<'_>,
    ) -> Result<bool, String>;
    fn set_quest_device_accepted(
        &self,
        device: &QuestDevice,
        peer: &SpacePeer<'_>,
    ) -> Result<(), String>;
    fn compare_version_vector(&self, space_id: &str, peer: &[u8]) -> Result<bool, String>;
    fn compare_peer_vector(&self, space_id: &str, peer: &[u8]) -> Result<Option<bool>, String>;
    fn export_peer_updates(
        &self,
        space_id: &str,
        peer: &[u8],
    ) -> Result<(Vec<u8>, Vec<u8>), String>;
    fn import_peer_updates(
        &self,
        space_id: &str,
        bytes: &[u8],
        peer: &SpacePeer<'_>,
    ) -> Result<Result<(), String>, String>;
    fn export_updates(&self, space_id: &str, peer: &[u8]) -> Result<Vec<u8>, String>;
    fn import_updates(&self, space_id: &str, bytes: &[u8]) -> Result<(), String>;
    fn export_snapshot(&self, space_id: &str) -> Result<Vec<u8>, String>;
    fn export_backup_snapshot(
        &self,
        _space_id: &str,
        _db: &mut dyn super::DbSession,
    ) -> Result<Vec<u8>, String> {
        Err("Fini cannot export this backup.".into())
    }
    /// Read archive values in isolation. Never merge an archive into a live doc.
    fn import_snapshot(
        &self,
        space_id: &str,
        bytes: &[u8],
    ) -> Result<(Space, Vec<Quest>, Vec<QuestOccurrence>), String>;
    /// Return changed space ids, including added and removed space folders.
    fn compare_update_files(&self) -> Result<Vec<String>, String>;
    fn export_snapshot_file(&self, space_id: &str) -> Result<(), String>;
    fn list_history(&self, quest_id: &str, field: &str) -> Result<Vec<Quest>, String>;
    fn space_history(
        &self,
        space_id: &str,
        quest_id: &str,
        field: &str,
    ) -> Result<Vec<Quest>, String> {
        let _ = space_id;
        Err(format!(
            "space history is not supported for quest {quest_id}, field {field}"
        ))
    }
}

/// A read and write scope. It never substitutes an empty result for a failed source.
pub struct SpaceDocScope {
    source: std::sync::Arc<dyn SpaceDocDataSource>,
    ids: Vec<String>,
}

impl SpaceDocScope {
    fn get_quest_from(
        &self,
        id: &str,
        mut list: impl FnMut(&str) -> Result<Vec<Quest>, String>,
    ) -> Result<Option<Quest>, String> {
        for space in &self.ids {
            // The first space is the displayed quest's source, not a move destination.
            let quest = list(space)?
                .into_iter()
                .filter(|quest| quest.id == id)
                .min_by(|a, b| {
                    (
                        a.moved_to.is_none(),
                        a.deleted_at.is_some(),
                        a.space_id.as_bytes(),
                    )
                        .cmp(&(
                            b.moved_to.is_none(),
                            b.deleted_at.is_some(),
                            b.space_id.as_bytes(),
                        ))
                });
            if quest.is_some() {
                return Ok(quest);
            }
        }
        Ok(None)
    }

    pub fn new(source: std::sync::Arc<dyn SpaceDocDataSource>, ids: Vec<String>) -> Self {
        Self { source, ids }
    }
    fn check(&self, id: &str) -> Result<(), String> {
        if self.ids.iter().any(|selected| selected == id) {
            Ok(())
        } else {
            Err(format!("space is outside the requested scope: {id}"))
        }
    }
}

impl SpaceDocDataSource for SpaceDocScope {
    fn set_local_data(&self, db: std::sync::Arc<dyn super::DbDataSource>) {
        self.source.set_local_data(db);
    }
    fn compare_space_files(&self, id: &str) -> Result<(), String> {
        self.check(id)?;
        self.source.compare_space_files(id)
    }
    fn list_spaces(&self) -> Result<Vec<Space>, String> {
        self.ids.iter().map(|id| self.source.space(id)).collect()
    }
    fn space(&self, id: &str) -> Result<Space, String> {
        self.check(id)?;
        self.source.space(id)
    }
    fn space_in(&self, id: &str, db: &mut dyn super::DbSession) -> Result<Space, String> {
        self.check(id)?;
        self.source.space_in(id, db)
    }
    fn space_status(&self, id: &str) -> Result<SpaceStatus, String> {
        self.check(id)?;
        self.source.space_status(id)
    }
    fn start_space(&self, id: &str) -> Result<(), String> {
        self.check(id)?;
        self.source.start_space(id)
    }
    fn list_quests(&self, id: &str) -> Result<Vec<Quest>, String> {
        self.check(id)?;
        self.source.list_quests(id)
    }
    fn list_occurrences(&self, id: &str) -> Result<Vec<QuestOccurrence>, String> {
        self.check(id)?;
        self.source.list_occurrences(id)
    }
    fn list_quests_in(
        &self,
        id: &str,
        db: &mut dyn super::DbSession,
    ) -> Result<Vec<Quest>, String> {
        self.check(id)?;
        self.source.list_quests_in(id, db)
    }
    fn list_occurrences_in(
        &self,
        id: &str,
        db: &mut dyn super::DbSession,
    ) -> Result<Vec<QuestOccurrence>, String> {
        self.check(id)?;
        self.source.list_occurrences_in(id, db)
    }
    fn get_quest(&self, id: &str) -> Result<Option<Quest>, String> {
        self.get_quest_from(id, |space| self.source.list_quests(space))
    }
    fn find_quest(
        &self,
        id: &str,
        db_session: &mut dyn super::DbSession,
    ) -> Result<Option<Quest>, String> {
        self.get_quest_from(id, |space| self.source.list_quests_in(space, db_session))
    }
    fn create_space(&self, space: &Space) -> Result<(), String> {
        self.check(&space.id)?;
        self.source.create_space(space)
    }
    fn create_space_in(&self, space: &Space, db: &mut dyn super::DbSession) -> Result<(), String> {
        self.check(&space.id)?;
        self.source.create_space_in(space, db)
    }
    fn update_space(&self, space: &Space) -> Result<(), String> {
        self.check(&space.id)?;
        self.source.update_space(space)
    }
    fn update_space_in(
        &self,
        id: &str,
        name: &str,
        db: &mut dyn super::DbSession,
    ) -> Result<Space, String> {
        self.check(id)?;
        self.source.update_space_in(id, name, db)
    }
    fn delete_space_files(&self, id: &str) -> Result<(), String> {
        self.check(id)?;
        self.source.delete_space_files(id)
    }
    fn create_quest(&self, id: &str, quest: &Quest) -> Result<(), String> {
        self.check(id)?;
        self.source.create_quest(id, quest)
    }
    fn write_quest(&self, id: &str, quest: &Quest) -> Result<(), String> {
        self.check(id)?;
        self.source.write_quest(id, quest)
    }
    fn write_quest_in(&self, quest: &Quest, db: &mut dyn super::DbSession) -> Result<(), String> {
        self.check(&quest.space_id)?;
        self.source.write_quest_in(quest, db)
    }
    fn update_quest(&self, id: &str, quest: &Quest) -> Result<(), String> {
        self.check(id)?;
        self.source.update_quest(id, quest)
    }
    fn write_quest_edit(
        &self,
        space: &str,
        id: &str,
        edit: &mut QuestEdit<'_>,
        db: &mut dyn super::DbSession,
    ) -> Result<(), String> {
        self.check(space)?;
        self.source.write_quest_edit(space, id, edit, db)
    }

    fn move_quest_space(
        &self,
        id: &str,
        source: &str,
        destination: &str,
    ) -> Result<(Quest, Vec<QuestOccurrence>), String> {
        self.check(source)?;
        self.check(destination)?;
        self.source.move_quest_space(id, source, destination)
    }
    fn write_occurrence(&self, id: &str, day: &QuestOccurrence) -> Result<(), String> {
        self.check(id)?;
        self.source.write_occurrence(id, day)
    }
    fn update_occurrence_mark(
        &self,
        space_id: &str,
        mark: &QuestOccurrence,
        db_session: &mut dyn super::DbSession,
    ) -> Result<(), String> {
        self.check(space_id)?;
        self.source
            .update_occurrence_mark(space_id, mark, db_session)
    }
    fn delete_occurrence(&self, id: &str, quest: &str, day: &str) -> Result<(), String> {
        self.check(id)?;
        self.source.delete_occurrence(id, quest, day)
    }
    fn version_vector(&self, id: &str) -> Result<Vec<u8>, String> {
        self.check(id)?;
        self.source.version_vector(id)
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
        self.check(space)?;
        self.source
            .record_space_device(space, vector, peer, key, kind, local_key)
    }
    fn list_quest_devices(
        &self,
        space: &str,
        peer: &SpacePeer<'_>,
    ) -> Result<Vec<QuestDevice>, String> {
        self.check(space)?;
        self.source.list_quest_devices(space, peer)
    }
    fn accept_quest_device(
        &self,
        device: &QuestDevice,
        peer: &SpacePeer<'_>,
    ) -> Result<bool, String> {
        self.check(&device.space_id)?;
        self.source.accept_quest_device(device, peer)
    }
    fn set_quest_device_accepted(
        &self,
        device: &QuestDevice,
        peer: &SpacePeer<'_>,
    ) -> Result<(), String> {
        self.check(&device.space_id)?;
        self.source.set_quest_device_accepted(device, peer)
    }
    fn compare_version_vector(&self, id: &str, peer: &[u8]) -> Result<bool, String> {
        self.check(id)?;
        self.source.compare_version_vector(id, peer)
    }
    fn compare_peer_vector(&self, id: &str, peer: &[u8]) -> Result<Option<bool>, String> {
        self.check(id)?;
        self.source.compare_peer_vector(id, peer)
    }
    fn export_peer_updates(&self, id: &str, peer: &[u8]) -> Result<(Vec<u8>, Vec<u8>), String> {
        self.check(id)?;
        self.source.export_peer_updates(id, peer)
    }
    fn import_peer_updates(
        &self,
        id: &str,
        bytes: &[u8],
        peer: &SpacePeer<'_>,
    ) -> Result<Result<(), String>, String> {
        self.check(id)?;
        self.source.import_peer_updates(id, bytes, peer)
    }
    fn export_updates(&self, id: &str, peer: &[u8]) -> Result<Vec<u8>, String> {
        self.check(id)?;
        self.source.export_updates(id, peer)
    }
    fn import_updates(&self, id: &str, bytes: &[u8]) -> Result<(), String> {
        self.check(id)?;
        self.source.import_updates(id, bytes)
    }
    fn export_snapshot(&self, id: &str) -> Result<Vec<u8>, String> {
        self.check(id)?;
        self.source.export_snapshot(id)
    }
    fn import_snapshot(
        &self,
        id: &str,
        bytes: &[u8],
    ) -> Result<(Space, Vec<Quest>, Vec<QuestOccurrence>), String> {
        self.check(id)?;
        self.source.import_snapshot(id, bytes)
    }
    fn compare_update_files(&self) -> Result<Vec<String>, String> {
        Err("file comparison requires the complete source".into())
    }
    fn export_snapshot_file(&self, id: &str) -> Result<(), String> {
        self.check(id)?;
        self.source.export_snapshot_file(id)
    }
    fn list_history(&self, quest: &str, field: &str) -> Result<Vec<Quest>, String> {
        match self.get_quest(quest)? {
            Some(selected) => self.source.space_history(&selected.space_id, quest, field),
            None => Ok(Vec::new()),
        }
    }
    fn space_history(&self, id: &str, quest: &str, field: &str) -> Result<Vec<Quest>, String> {
        self.check(id)?;
        self.source.space_history(id, quest, field)
    }
}
