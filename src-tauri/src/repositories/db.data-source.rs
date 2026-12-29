use crate::models::*;

pub(super) const QUEST_REMOVED: &str = "quest.removed.";
pub(super) const QUEST_DEVICE_NUMBER: &str = "quest.device-number.";
const QUEST_SHARED: &str = "quest.shared.";
const LOCAL_QUEST_REMOVED: &str = "1";

/// Device writes that must share one SQL transaction.
pub enum LocalWrite {
    Space(Space),
    SpaceOrder(String, i64),
    DeleteSpace(String),
    Reminder(Reminder),
    DeleteReminder(String),
    DeleteQuestReminders(String),
    FocusHistory(FocusHistoryEntry),
    DeleteFocusHistory(String),
    MoveQuest {
        source_id: String,
        quest_id: String,
        space_id: String,
    },
    QuestSpace(String, String, String, bool),
    QuestSnapshot(String, Vec<u8>),
    SpaceSnapshot(Space, Vec<u8>),
    ShareQuestSpace(String, String),
    RemoveQuestSpace(String, String),
    MoveQuestSpace(String, String, String),
    Device(Device),
    DeleteDevice(String),
    Channel(Channel),
    Mapping(SpaceMapping),
    DeleteMapping(String, String),
    Setting(String, String),
    Snooze(NotificationSnooze),
    DeleteSnooze(String),
}

pub type SpaceStatusRead = Box<dyn FnOnce(&dyn DbDataSource)>;

/// A device-data call. No SQL or library connection crosses this port.
pub trait DbSession {
    fn list_spaces(&mut self) -> Result<Vec<Space>, String>;
    /// Run one catalog read per space after the connection is returned.
    /// A failed read still needs a status. A rolled-back write does not.
    fn read_space_status_after_session(&mut self, _id: &str, _read: SpaceStatusRead) {}
    fn quest_snapshot(&mut self, _id: &str) -> Result<Option<Vec<u8>>, String> {
        Err("Quest snapshots are not available.".into())
    }
    fn space_snapshot(&mut self, _id: &str) -> Result<Option<Vec<u8>>, String> {
        Err("Space snapshots are not available.".into())
    }
    fn quest_spaces(
        &mut self,
        space: Option<&str>,
    ) -> Result<Vec<(String, String, String, bool)>, String> {
        let _ = space;
        Err("Quest space data is not available.".into())
    }
    fn list_reminders(&mut self) -> Result<Vec<Reminder>, String>;
    fn quest_reminders(&mut self, quest_id: &str) -> Result<Vec<Reminder>, String> {
        Ok(self
            .list_reminders()?
            .into_iter()
            .filter(|row| row.quest_id == quest_id)
            .collect())
    }
    fn find_reminder(&mut self, id: &str) -> Result<Option<Reminder>, String> {
        Ok(self.list_reminders()?.into_iter().find(|row| row.id == id))
    }
    fn list_focus_history(&mut self) -> Result<Vec<FocusHistoryEntry>, String>;
    fn list_devices(&mut self) -> Result<Vec<Device>, String>;
    fn list_channels(&mut self) -> Result<Vec<Channel>, String>;
    fn list_mappings(&mut self) -> Result<Vec<SpaceMapping>, String>;
    fn list_snoozes(&mut self) -> Result<Vec<NotificationSnooze>, String>;
    fn list_quest_removals(&mut self, space: &str) -> Result<Vec<(String, String)>, String>;
    fn quest_recovery_ids(&mut self) -> Result<std::collections::BTreeSet<String>, String>;
    fn find_setting(&mut self, key: &str) -> Result<Option<String>, String>;
    fn write(&mut self, value: LocalWrite) -> Result<(), String>;
}

impl dyn DbSession + '_ {
    pub(super) fn quest_is_shared(
        &mut self,
        id: &str,
        space: &str,
        number: &str,
    ) -> Result<bool, String> {
        if let Some(first_share) = self.find_setting(&format!("{QUEST_DEVICE_NUMBER}{id}"))? {
            let binding = serde_json::to_string(&(space, number)).map_err(|e| e.to_string())?;
            return Ok(first_share == binding);
        }
        Ok(self.find_setting(&format!("{QUEST_SHARED}{id}"))? == Some(format!("{space}/{number}")))
    }

    pub(super) fn record_quest_share(
        &mut self,
        id: &str,
        space: &str,
        number: &str,
    ) -> Result<(), String> {
        if !self.quest_is_shared(id, space, number)? {
            self.write(LocalWrite::Setting(
                format!("{QUEST_SHARED}{id}"),
                format!("{space}/{number}"),
            ))?;
        }
        Ok(())
    }

    pub(super) fn quest_is_removed(&mut self, id: &str, space: &str) -> Result<bool, String> {
        Ok(self
            .find_setting(&format!("{QUEST_REMOVED}{space}/{id}"))?
            .is_some()
            || self
                .find_setting(&format!("{QUEST_REMOVED}{id}"))?
                .is_some())
    }

    pub(super) fn purge_quest(
        &mut self,
        id: &str,
        space: &str,
        number: Option<&str>,
        placed: bool,
    ) -> Result<(), String> {
        let mark = match number {
            Some(number) => {
                LocalWrite::Setting(format!("{QUEST_REMOVED}{space}/{id}"), number.into())
            }
            None => LocalWrite::Setting(format!("{QUEST_REMOVED}{id}"), LOCAL_QUEST_REMOVED.into()),
        };
        self.write(mark)?;
        if placed {
            self.write(LocalWrite::RemoveQuestSpace(id.into(), space.into()))?;
            self.write(LocalWrite::DeleteQuestReminders(id.into()))?;
            self.write(LocalWrite::DeleteFocusHistory(id.into()))?;
        }
        Ok(())
    }
}

pub trait DbDataSource: Send + Sync {
    fn read_session(
        &self,
        work: &mut dyn FnMut(&mut dyn DbSession) -> Result<(), String>,
    ) -> Result<(), String>;
    fn write_session(
        &self,
        work: &mut dyn FnMut(&mut dyn DbSession) -> Result<(), String>,
    ) -> Result<(), String>;
}

impl dyn DbDataSource + '_ {
    pub fn read<T>(
        &self,
        work: impl FnOnce(&mut dyn DbSession) -> Result<T, String>,
    ) -> Result<T, String> {
        let mut work = Some(work);
        let mut result = None;
        self.read_session(&mut |db| {
            result = Some(work.take().ok_or("database operation called twice")?(db)?);
            Ok(())
        })?;
        result.ok_or_else(|| "database operation was not called".to_string())
    }

    pub fn write_transaction<T>(
        &self,
        work: impl FnOnce(&mut dyn DbSession) -> Result<T, String>,
    ) -> Result<T, String> {
        let mut work = Some(work);
        let mut result = None;
        self.write_session(&mut |db| {
            result = Some(work.take().ok_or("database operation called twice")?(db)?);
            Ok(())
        })?;
        result.ok_or_else(|| "database operation was not called".to_string())
    }
}
