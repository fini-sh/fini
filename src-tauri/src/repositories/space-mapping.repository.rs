use super::{DbDataSource, DbSession, LocalWrite};
use crate::models::SpaceMapping;
use crate::services::db::utc_now;
use std::sync::Arc;

pub type SpaceMappingRow = (String, Option<String>, Option<String>, String);

#[derive(serde::Deserialize, serde::Serialize)]
struct SpaceMappingApproval {
    mapping_number: String,
    approval: Option<(String, String)>,
}

#[derive(Clone)]
pub struct SpaceMappingRepository {
    db: Arc<dyn DbDataSource>,
}
impl SpaceMappingRepository {
    pub fn new(db: Arc<dyn DbDataSource>) -> Self {
        Self { db }
    }
    pub fn active(&self, peer: &str) -> Result<Vec<String>, String> {
        self.db.read(|db| {
            Ok(db
                .list_mappings()?
                .into_iter()
                .filter(|row| row.peer_device_id == peer && row.end_of_sync_at.is_none())
                .map(|row| row.space_id)
                .collect())
        })
    }
    pub fn all(&self, peer: &str) -> Result<Vec<String>, String> {
        self.db.read(|db| {
            Ok(db
                .list_mappings()?
                .into_iter()
                .filter(|row| row.peer_device_id == peer)
                .map(|row| row.space_id)
                .collect())
        })
    }
    /// Space id, last sync, end, and enabled moment.
    pub fn rows(&self, peer: &str) -> Result<Vec<SpaceMappingRow>, String> {
        self.db.read(|db| {
            Ok(db
                .list_mappings()?
                .into_iter()
                .filter(|row| row.peer_device_id == peer)
                .map(|row| {
                    (
                        row.space_id,
                        row.last_synced_at,
                        row.end_of_sync_at,
                        row.enabled_at,
                    )
                })
                .collect())
        })
    }
    pub fn is_active(&self, peer: &str, space: &str) -> Result<bool, String> {
        Ok(self.active(peer)?.iter().any(|id| id == space))
    }

    fn space_approval_key(row: &SpaceMapping) -> Result<String, String> {
        serde_json::to_string(&(&row.peer_device_id, &row.space_id))
            .map(|value| format!("space.approval.{value}"))
            .map_err(|error| error.to_string())
    }

    fn read_space_approval(
        db: &mut dyn DbSession,
        row: &SpaceMapping,
    ) -> Result<SpaceMappingApproval, String> {
        let value = db.find_setting(&Self::space_approval_key(row)?)?;
        Ok(value
            .and_then(|value| serde_json::from_str(&value).ok())
            .unwrap_or_else(|| SpaceMappingApproval {
                mapping_number: row.enabled_at.clone(),
                approval: None,
            }))
    }

    fn write_space_approval(
        db: &mut dyn DbSession,
        row: &SpaceMapping,
        approval: SpaceMappingApproval,
    ) -> Result<(), String> {
        let value = serde_json::to_string(&approval).map_err(|error| error.to_string())?;
        db.write(LocalWrite::Setting(Self::space_approval_key(row)?, value))
    }

    fn record_space_mapping(db: &mut dyn DbSession, row: SpaceMapping) -> Result<(), String> {
        Self::write_space_approval(
            db,
            &row,
            SpaceMappingApproval {
                mapping_number: uuid::Uuid::new_v4().to_string(),
                approval: None,
            },
        )?;
        db.write(LocalWrite::Mapping(row))
    }

    pub(crate) fn record_space_approvals(
        &self,
        peer: &str,
        spaces: &[String],
    ) -> Result<(), String> {
        self.db.write_transaction(|db| {
            let Some(key) = db
                .list_devices()?
                .into_iter()
                .find(|device| device.peer_device_id == peer)
                .and_then(|device| device.endpoint_id)
            else {
                return Ok(());
            };
            for row in db.list_mappings()?.into_iter().filter(|row| {
                row.peer_device_id == peer
                    && row.end_of_sync_at.is_none()
                    && spaces.contains(&row.space_id)
            }) {
                let mut approval = Self::read_space_approval(db, &row)?;
                approval.approval = Some((key.clone(), uuid::Uuid::new_v4().to_string()));
                Self::write_space_approval(db, &row, approval)?;
            }
            Ok(())
        })
    }

    pub(crate) fn space_approval(
        &self,
        peer: &str,
        space: &str,
        key: &str,
    ) -> Result<Option<String>, String> {
        Ok(self.active_space_approval(peer, space)?.and_then(|value| {
            value
                .approval
                .and_then(|(approval_key, number)| (approval_key == key).then_some(number))
        }))
    }

    pub(crate) fn space_mapping_number(
        &self,
        peer: &str,
        space: &str,
    ) -> Result<Option<String>, String> {
        Ok(self
            .active_space_approval(peer, space)?
            .map(|value| value.mapping_number))
    }

    fn active_space_approval(
        &self,
        peer: &str,
        space: &str,
    ) -> Result<Option<SpaceMappingApproval>, String> {
        self.db.read(|db| {
            let Some(row) = db.list_mappings()?.into_iter().find(|row| {
                row.peer_device_id == peer && row.space_id == space && row.end_of_sync_at.is_none()
            }) else {
                return Ok(None);
            };
            Self::read_space_approval(db, &row).map(Some)
        })
    }

    pub fn stop(&self, peer: &str, spaces: &[String], ended_at: &str) -> Result<(), String> {
        self.db.write_transaction(|db| {
            for mut row in db
                .list_mappings()?
                .into_iter()
                .filter(|row| row.peer_device_id == peer && spaces.contains(&row.space_id))
            {
                row.end_of_sync_at = Some(ended_at.to_string());
                db.write(LocalWrite::Mapping(row))?;
            }
            Ok(())
        })
    }
    pub fn start(&self, peer: &str, spaces: &[String]) -> Result<(), String> {
        self.db.write_transaction(|db| {
            let existing = db.list_mappings()?;
            let now = utc_now();
            for space in spaces {
                let mut row = existing
                    .iter()
                    .find(|row| row.peer_device_id == peer && &row.space_id == space)
                    .cloned()
                    .unwrap_or_else(|| SpaceMapping {
                        peer_device_id: peer.to_string(),
                        space_id: space.clone(),
                        enabled_at: now.clone(),
                        last_synced_at: None,
                        end_of_sync_at: None,
                    });
                row.enabled_at = now.clone();
                row.last_synced_at = None;
                row.end_of_sync_at = None;
                Self::record_space_mapping(db, row)?;
            }
            Ok(())
        })
    }
    pub fn record_synced(&self, peer: &str, space: &str, at: &str) -> Result<(), String> {
        self.db.write_transaction(|db| {
            if let Some(mut row) = db
                .list_mappings()?
                .into_iter()
                .find(|row| row.peer_device_id == peer && row.space_id == space)
            {
                if row
                    .last_synced_at
                    .as_deref()
                    .is_none_or(|current| current < at)
                {
                    row.last_synced_at = Some(at.to_string());
                    db.write(LocalWrite::Mapping(row))?;
                }
            }
            Ok(())
        })
    }
    pub fn space_peers(&self, space: &str) -> Result<Vec<String>, String> {
        self.db.read(|db| {
            Ok(db
                .list_mappings()?
                .into_iter()
                .filter(|row| row.space_id == space)
                .map(|row| row.peer_device_id)
                .collect())
        })
    }
    pub fn move_space(&self, from: &str, to: &str) -> Result<(), String> {
        self.db.write_transaction(|db| {
            let rows = db.list_mappings()?;
            for mut row in rows.iter().filter(|row| row.space_id == from).cloned() {
                let peer = row.peer_device_id.clone();
                row.space_id = to.to_string();
                row.enabled_at = utc_now();
                if !rows
                    .iter()
                    .any(|other| other.peer_device_id == peer && other.space_id == to)
                {
                    Self::record_space_mapping(db, row)?;
                }
                db.write(LocalWrite::DeleteMapping(peer, from.to_string()))?;
            }
            Ok(())
        })
    }
}
