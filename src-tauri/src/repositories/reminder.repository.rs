use super::{DbDataSource, DbSession, LocalWrite, SpaceDocDataSource};
use crate::models::{CreateReminderInput, Quest, Reminder, UpdateReminderInput, REMINDER_RELATIVE};
use crate::services::db::utc_now;
use chrono::{DateTime, Utc};
use std::sync::Arc;

#[derive(Clone)]
pub struct ReminderRepository {
    docs: Arc<dyn SpaceDocDataSource>,
    db: Arc<dyn DbDataSource>,
}

impl ReminderRepository {
    pub fn new(db: Arc<dyn DbDataSource>, docs: Arc<dyn SpaceDocDataSource>) -> Self {
        docs.set_local_data(db.clone());
        Self { docs, db }
    }

    pub fn new_scope(&self, docs: Arc<dyn SpaceDocDataSource>) -> Self {
        Self {
            docs,
            db: self.db.clone(),
        }
    }

    pub fn get(&self, id: &str) -> Result<Reminder, String> {
        let row = self
            .db
            .read(|db| db.find_reminder(id))?
            .ok_or_else(|| format!("reminder {id} not found"))?;
        if self.docs.get_quest(&row.quest_id)?.is_none() {
            return Err(format!("quest {} not found", row.quest_id));
        }
        Ok(row)
    }

    pub fn find_due_reminder(&self, quest_id: &str) -> Result<Option<Reminder>, String> {
        Ok(self.list(quest_id)?.into_iter().next())
    }

    pub fn update_due_reminder(&self, quest_id: &str) -> Result<Option<Reminder>, String> {
        if self.docs.get_quest(quest_id)?.is_none() {
            return Err(format!("quest {quest_id} not found"));
        }
        self.db.write_transaction(|db| {
            let rows = db.quest_reminders(quest_id)?;
            Self::write_due_reminder(db, quest_id, rows)
        })
    }

    pub(crate) fn due_reminder_key(id: &str) -> String {
        format!("quest.no-due-reminder.{id}")
    }

    #[cfg(any(feature = "ui-plane", test))]
    pub(crate) fn quest_id_is_unavailable(&self, id: &str) -> Result<bool, String> {
        self.db
            .read(|db| super::LoroSpaceDocDataSource::quest_id_is_unavailable(db, id))
    }

    pub(super) fn write_due_reminder(
        db: &mut dyn DbSession,
        quest_id: &str,
        rows: Vec<Reminder>,
    ) -> Result<Option<Reminder>, String> {
        if let Some(row) = rows.into_iter().find(|row| row.quest_id == quest_id) {
            return Ok(Some(row));
        }
        if db
            .find_setting(&Self::due_reminder_key(quest_id))?
            .is_some()
        {
            return Ok(None);
        }
        let row = Reminder {
            id: uuid::Uuid::new_v4().to_string(),
            quest_id: quest_id.to_string(),
            kind: REMINDER_RELATIVE.to_string(),
            mm_offset: Some(0),
            due_at_utc: None,
            created_at: utc_now(),
            scheduled_notification_id: None,
        };
        db.write(LocalWrite::Reminder(row.clone()))?;
        Ok(Some(row))
    }

    pub(crate) fn fires_later(day: &Quest, reminders: &[Reminder], now: DateTime<Utc>) -> bool {
        if reminders.is_empty() {
            return day.due_at().is_some_and(|at| at > now);
        }
        reminders
            .iter()
            .any(|reminder| reminder.moment(day).is_some_and(|at| at > now))
    }

    pub fn set_scheduled_notification_id(
        &self,
        id: &str,
        notification_id: Option<&str>,
    ) -> Result<Reminder, String> {
        self.get(id)?;
        self.db.write_transaction(|db| {
            let mut row = db.find_reminder(id)?.ok_or("reminder not found")?;
            row.scheduled_notification_id = notification_id.map(str::to_string);
            db.write(LocalWrite::Reminder(row.clone()))?;
            Ok(row)
        })
    }

    pub fn delete_quest_reminders(&self, quest_id: &str) -> Result<(), String> {
        self.db.write_transaction(|db| {
            db.write(LocalWrite::DeleteQuestReminders(quest_id.to_string()))
        })
    }

    /// Reads retain device rows: another process can have newer document data.
    pub fn list(&self, quest_id: &str) -> Result<Vec<Reminder>, String> {
        if self.docs.get_quest(quest_id)?.is_none() {
            return Ok(Vec::new());
        }
        self.stored_reminders(quest_id)
    }

    pub(crate) fn stored_reminders(&self, quest_id: &str) -> Result<Vec<Reminder>, String> {
        self.db.read(|db| db.quest_reminders(quest_id))
    }

    pub(crate) fn all(&self) -> Result<Vec<Reminder>, String> {
        self.db.read(|db| db.list_reminders())
    }

    pub fn create(&self, input: CreateReminderInput) -> Result<Reminder, String> {
        if self.docs.get_quest(&input.quest_id)?.is_none() {
            return Err(format!("quest {} not found", input.quest_id));
        }
        let row = Reminder {
            id: uuid::Uuid::new_v4().to_string(),
            quest_id: input.quest_id,
            kind: input.kind,
            mm_offset: input.mm_offset,
            due_at_utc: input.due_at_utc,
            created_at: utc_now(),
            scheduled_notification_id: None,
        };
        self.db
            .write_transaction(|db| db.write(LocalWrite::Reminder(row.clone())))?;
        Ok(row)
    }

    pub fn update(&self, id: &str, input: UpdateReminderInput) -> Result<Reminder, String> {
        self.get(id)?;
        self.db.write_transaction(|db| {
            let mut row = db.find_reminder(id)?.ok_or("reminder not found")?;
            if let Some(kind) = input.kind {
                row.kind = kind;
            }
            if let Some(offset) = input.mm_offset {
                row.mm_offset = Some(offset);
            }
            if let Some(at) = input.due_at_utc {
                row.due_at_utc = Some(at);
            }
            if let Some(notification_id) = input.scheduled_notification_id {
                row.scheduled_notification_id = Some(notification_id);
            }
            db.write(LocalWrite::Reminder(row.clone()))?;
            Ok(row)
        })
    }
    pub fn delete(&self, id: &str) -> Result<(), String> {
        self.db
            .write_transaction(|db| db.write(LocalWrite::DeleteReminder(id.to_string())))
    }
}
