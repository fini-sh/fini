use super::db_data_source::{SpaceStatusRead, QUEST_REMOVED};
use super::{DbDataSource, DbSession, LocalWrite};
use crate::models::*;
use crate::schema::{
    channels, focus_history, notification_snoozes, pair_space_mappings, paired_devices,
    quest_recovery, quest_spaces, reminders, settings, spaces,
};
use crate::services::db::{DbPool, WriteTransaction};
use diesel::prelude::*;
use diesel::sqlite::SqliteConnection;
use std::collections::BTreeMap;

type SpaceStatusReads = BTreeMap<String, SpaceStatusRead>;

pub struct DieselDbDataSource {
    pool: DbPool,
}

impl DieselDbDataSource {
    pub fn new(pool: DbPool) -> Self {
        Self { pool }
    }
}

impl DbDataSource for DieselDbDataSource {
    fn read_session(
        &self,
        work: &mut dyn FnMut(&mut dyn DbSession) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut conn = self.pool.get()?;
        let mut status_reads = SpaceStatusReads::new();
        let result = conn
            .transaction::<_, diesel::result::Error, _>(|conn| {
                let mut session = DieselSession {
                    conn,
                    writable: false,
                    status_reads: &mut status_reads,
                };
                work(&mut session)
                    .map_err(|error| diesel::result::Error::QueryBuilderError(error.into()))
            })
            .map_err(|error| error.to_string());
        drop(conn);
        status_reads.into_values().for_each(|read| read(self));
        result
    }
    fn write_session(
        &self,
        work: &mut dyn FnMut(&mut dyn DbSession) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut conn = self.pool.get()?;
        let mut status_reads = SpaceStatusReads::new();
        conn.write_transaction(|conn| {
            work(&mut DieselSession {
                conn,
                writable: true,
                status_reads: &mut status_reads,
            })
        })?;
        drop(conn);
        status_reads.into_values().for_each(|read| read(self));
        Ok(())
    }
}

struct DieselSession<'a> {
    conn: &'a mut SqliteConnection,
    writable: bool,
    status_reads: &'a mut SpaceStatusReads,
}

impl DbSession for DieselSession<'_> {
    fn read_space_status_after_session(&mut self, id: &str, read: SpaceStatusRead) {
        self.status_reads.entry(id.into()).or_insert(read);
    }

    fn quest_snapshot(&mut self, id: &str) -> Result<Option<Vec<u8>>, String> {
        quest_spaces::table
            .find(id)
            .select(quest_spaces::native_snapshot)
            .first(self.conn)
            .map_err(|error| error.to_string())
    }

    fn space_snapshot(&mut self, id: &str) -> Result<Option<Vec<u8>>, String> {
        spaces::table
            .find(id)
            .select(spaces::native_snapshot)
            .first(self.conn)
            .map_err(|error| error.to_string())
    }

    fn quest_spaces(
        &mut self,
        space: Option<&str>,
    ) -> Result<Vec<(String, String, String, bool)>, String> {
        let mut query = quest_spaces::table.into_boxed();
        if let Some(space) = space {
            query = query.filter(quest_spaces::space_id.eq(space));
        }
        query
            .select((
                quest_spaces::quest_id,
                quest_spaces::space_id,
                quest_spaces::quest_number,
                quest_spaces::may_move,
            ))
            .load(self.conn)
            .map_err(|error| error.to_string())
    }

    fn list_spaces(&mut self) -> Result<Vec<Space>, String> {
        spaces::table
            .select(Space::as_select())
            .order((spaces::item_order.asc(), spaces::id.asc()))
            .load(self.conn)
            .map_err(|e| e.to_string())
    }
    fn list_reminders(&mut self) -> Result<Vec<Reminder>, String> {
        reminders::table
            .select(Reminder::as_select())
            .order(reminders::id.asc())
            .load(self.conn)
            .map_err(|e| e.to_string())
    }
    fn quest_reminders(&mut self, quest_id: &str) -> Result<Vec<Reminder>, String> {
        reminders::table
            .filter(reminders::quest_id.eq(quest_id))
            .select(Reminder::as_select())
            .order(reminders::id.asc())
            .load(self.conn)
            .map_err(|e| e.to_string())
    }
    fn find_reminder(&mut self, id: &str) -> Result<Option<Reminder>, String> {
        reminders::table
            .find(id)
            .select(Reminder::as_select())
            .first(self.conn)
            .optional()
            .map_err(|e| e.to_string())
    }
    fn list_focus_history(&mut self) -> Result<Vec<FocusHistoryEntry>, String> {
        focus_history::table
            .select(FocusHistoryEntry::as_select())
            .order(focus_history::created_at.asc())
            .load(self.conn)
            .map_err(|e| e.to_string())
    }
    fn list_devices(&mut self) -> Result<Vec<Device>, String> {
        paired_devices::table
            .select(Device::as_select())
            .order(paired_devices::paired_at.desc())
            .load(self.conn)
            .map_err(|e| e.to_string())
    }
    fn list_channels(&mut self) -> Result<Vec<Channel>, String> {
        channels::table
            .select(Channel::as_select())
            .load(self.conn)
            .map_err(|e| e.to_string())
    }
    fn list_mappings(&mut self) -> Result<Vec<SpaceMapping>, String> {
        pair_space_mappings::table
            .select(SpaceMapping::as_select())
            .order(pair_space_mappings::space_id.asc())
            .load(self.conn)
            .map_err(|e| e.to_string())
    }
    fn list_snoozes(&mut self) -> Result<Vec<NotificationSnooze>, String> {
        notification_snoozes::table
            .select(NotificationSnooze::as_select())
            .load(self.conn)
            .map_err(|e| e.to_string())
    }
    fn quest_recovery_ids(&mut self) -> Result<std::collections::BTreeSet<String>, String> {
        quest_recovery::table
            .select(quest_recovery::quest_id)
            .load::<String>(self.conn)
            .map(|rows| rows.into_iter().collect())
            .map_err(|error| error.to_string())
    }

    fn list_quest_removals(&mut self, space: &str) -> Result<Vec<(String, String)>, String> {
        let prefix = format!("{QUEST_REMOVED}{space}/");
        let rows = settings::table
            .filter(settings::key.like(format!("{prefix}%")))
            .select((settings::key, settings::value))
            .order(settings::key.asc())
            .load::<(String, String)>(self.conn)
            .map_err(|e| e.to_string())?;
        Ok(rows
            .into_iter()
            .filter_map(|(key, value)| Some((key.strip_prefix(&prefix)?.into(), value)))
            .collect())
    }
    fn find_setting(&mut self, key: &str) -> Result<Option<String>, String> {
        settings::table
            .find(key)
            .select(settings::value)
            .first(self.conn)
            .optional()
            .map_err(|e| e.to_string())
    }
    fn write(&mut self, value: LocalWrite) -> Result<(), String> {
        if !self.writable {
            return Err("a local write requires a write transaction".to_string());
        }
        match value {
            LocalWrite::QuestSnapshot(id, bytes) => {
                let count = diesel::update(quest_spaces::table.find(id))
                    .set(quest_spaces::native_snapshot.eq(bytes))
                    .execute(self.conn)
                    .map_err(|error| error.to_string())?;
                if count != 1 {
                    return Err("The quest space is absent.".into());
                }
                Ok(count)
            }
            LocalWrite::SpaceSnapshot(space, bytes) => {
                let count = diesel::update(spaces::table.find(space.id))
                    .set((
                        spaces::name.eq(space.name),
                        spaces::created_at.eq(space.created_at),
                        spaces::native_snapshot.eq(bytes),
                    ))
                    .execute(self.conn)
                    .map_err(|error| error.to_string())?;
                if count != 1 {
                    return Err("The space is absent.".into());
                }
                Ok(count)
            }
            LocalWrite::QuestSpace(id, space, number, may_move) => {
                diesel::insert_into(quest_spaces::table)
                    .values((
                        quest_spaces::quest_id.eq(id),
                        quest_spaces::space_id.eq(space),
                        quest_spaces::quest_number.eq(number),
                        quest_spaces::may_move.eq(may_move),
                    ))
                    .execute(self.conn)
            }
            LocalWrite::ShareQuestSpace(id, space) => diesel::update(
                quest_spaces::table
                    .find(id)
                    .filter(quest_spaces::space_id.eq(space)),
            )
            .set(quest_spaces::may_move.eq(false))
            .execute(self.conn),
            LocalWrite::RemoveQuestSpace(id, space) => {
                let count = diesel::delete(
                    quest_spaces::table
                        .find(id)
                        .filter(quest_spaces::space_id.eq(space)),
                )
                .execute(self.conn)
                .map_err(|error| error.to_string())?;
                if count != 1 {
                    return Err("Fini could not remove the quest space.".into());
                }
                Ok(count)
            }
            LocalWrite::MoveQuestSpace(id, source, space) => {
                let count = diesel::update(
                    quest_spaces::table
                        .find(&id)
                        .filter(quest_spaces::space_id.eq(source))
                        .filter(quest_spaces::may_move.eq(true)),
                )
                .set(quest_spaces::space_id.eq(&space))
                .execute(self.conn)
                .map_err(|error| error.to_string())?;
                if count != 1 {
                    return Err("Fini cannot move this quest.".into());
                }
                diesel::update(focus_history::table.filter(focus_history::quest_id.eq(id)))
                    .set(focus_history::space_id.eq(space))
                    .execute(self.conn)
            }
            LocalWrite::SpaceOrder(id, order) => {
                let count = diesel::update(spaces::table.find(id))
                    .set(spaces::item_order.eq(order))
                    .execute(self.conn)
                    .map_err(|error| error.to_string())?;
                if count != 1 {
                    return Err("The space is absent.".into());
                }
                Ok(count)
            }
            LocalWrite::Space(row) => {
                let values = (
                    spaces::id.eq(&row.id),
                    spaces::name.eq(&row.name),
                    spaces::item_order.eq(row.item_order),
                    spaces::created_at.eq(&row.created_at),
                );
                diesel::insert_into(spaces::table)
                    .values(values)
                    .on_conflict(spaces::id)
                    .do_update()
                    .set((
                        spaces::name.eq(&row.name),
                        spaces::item_order.eq(row.item_order),
                        spaces::created_at.eq(&row.created_at),
                    ))
                    .execute(self.conn)
            }
            LocalWrite::DeleteSpace(id) => {
                let count = diesel::delete(spaces::table.find(id))
                    .execute(self.conn)
                    .map_err(|error| error.to_string())?;
                if count != 1 {
                    return Err("Fini could not delete the space.".into());
                }
                Ok(count)
            }
            LocalWrite::Reminder(row) => {
                let values = (
                    reminders::id.eq(&row.id),
                    reminders::quest_id.eq(&row.quest_id),
                    reminders::kind.eq(&row.kind),
                    reminders::mm_offset.eq(row.mm_offset),
                    reminders::due_at_utc.eq(&row.due_at_utc),
                    reminders::created_at.eq(&row.created_at),
                    reminders::scheduled_notification_id.eq(&row.scheduled_notification_id),
                );
                diesel::insert_into(reminders::table)
                    .values(values)
                    .on_conflict(reminders::id)
                    .do_update()
                    .set((
                        reminders::quest_id.eq(&row.quest_id),
                        reminders::kind.eq(&row.kind),
                        reminders::mm_offset.eq(row.mm_offset),
                        reminders::due_at_utc.eq(&row.due_at_utc),
                        reminders::created_at.eq(&row.created_at),
                        reminders::scheduled_notification_id.eq(&row.scheduled_notification_id),
                    ))
                    .execute(self.conn)
            }
            LocalWrite::DeleteReminder(id) => {
                diesel::delete(notification_snoozes::table.find(&id))
                    .execute(self.conn)
                    .map_err(|e| e.to_string())?;
                diesel::delete(reminders::table.find(id)).execute(self.conn)
            }
            LocalWrite::DeleteQuestReminders(id) => {
                let ids = reminders::table
                    .filter(reminders::quest_id.eq(&id))
                    .select(reminders::id);
                diesel::delete(
                    notification_snoozes::table
                        .filter(notification_snoozes::reminder_id.eq_any(ids)),
                )
                .execute(self.conn)
                .map_err(|e| e.to_string())?;
                diesel::delete(reminders::table.filter(reminders::quest_id.eq(id)))
                    .execute(self.conn)
            }
            LocalWrite::FocusHistory(row) => diesel::insert_into(focus_history::table)
                .values((
                    focus_history::id.eq(&row.id),
                    focus_history::quest_id.eq(&row.quest_id),
                    focus_history::space_id.eq(&row.space_id),
                    focus_history::trigger.eq(&row.trigger),
                    focus_history::created_at.eq(&row.created_at),
                ))
                .on_conflict(focus_history::id)
                .do_nothing()
                .execute(self.conn),
            LocalWrite::DeleteFocusHistory(id) => {
                diesel::delete(focus_history::table.filter(focus_history::quest_id.eq(id)))
                    .execute(self.conn)
            }
            LocalWrite::MoveQuest {
                source_id,
                quest_id,
                space_id,
            } => {
                diesel::update(reminders::table.filter(reminders::quest_id.eq(&source_id)))
                    .set(reminders::quest_id.eq(&quest_id))
                    .execute(self.conn)
                    .map_err(|error| error.to_string())?;
                diesel::update(focus_history::table.filter(focus_history::quest_id.eq(&source_id)))
                    .set((
                        focus_history::quest_id.eq(&quest_id),
                        focus_history::space_id.eq(&space_id),
                    ))
                    .execute(self.conn)
            }
            LocalWrite::Device(row) => diesel::insert_into(paired_devices::table)
                .values((
                    paired_devices::peer_device_id.eq(&row.peer_device_id),
                    paired_devices::display_name.eq(&row.display_name),
                    paired_devices::paired_at.eq(&row.paired_at),
                    paired_devices::last_seen_at.eq(&row.last_seen_at),
                    paired_devices::pair_state.eq(&row.pair_state),
                    paired_devices::endpoint_id.eq(&row.endpoint_id),
                ))
                .on_conflict(paired_devices::peer_device_id)
                .do_update()
                .set((
                    paired_devices::display_name.eq(&row.display_name),
                    paired_devices::last_seen_at.eq(&row.last_seen_at),
                    paired_devices::pair_state.eq(&row.pair_state),
                    paired_devices::endpoint_id.eq(&row.endpoint_id),
                ))
                .execute(self.conn),
            LocalWrite::DeleteDevice(id) => {
                diesel::delete(paired_devices::table.find(id)).execute(self.conn)
            }
            LocalWrite::Channel(row) => diesel::insert_into(channels::table)
                .values((
                    channels::device_id.eq(&row.device_id),
                    channels::channel_kind.eq(&row.channel_kind),
                    channels::enabled.eq(row.enabled),
                    channels::is_primary.eq(row.is_primary),
                    channels::address.eq(&row.address),
                    channels::configured_at.eq(&row.configured_at),
                ))
                .on_conflict((channels::device_id, channels::channel_kind))
                .do_update()
                .set((
                    channels::enabled.eq(row.enabled),
                    channels::is_primary.eq(row.is_primary),
                    channels::address.eq(&row.address),
                ))
                .execute(self.conn),
            LocalWrite::Mapping(row) => diesel::insert_into(pair_space_mappings::table)
                .values((
                    pair_space_mappings::peer_device_id.eq(&row.peer_device_id),
                    pair_space_mappings::space_id.eq(&row.space_id),
                    pair_space_mappings::enabled_at.eq(&row.enabled_at),
                    pair_space_mappings::last_synced_at.eq(&row.last_synced_at),
                    pair_space_mappings::end_of_sync_at.eq(&row.end_of_sync_at),
                ))
                .on_conflict((
                    pair_space_mappings::peer_device_id,
                    pair_space_mappings::space_id,
                ))
                .do_update()
                .set((
                    pair_space_mappings::enabled_at.eq(&row.enabled_at),
                    pair_space_mappings::last_synced_at.eq(&row.last_synced_at),
                    pair_space_mappings::end_of_sync_at.eq(&row.end_of_sync_at),
                ))
                .execute(self.conn),
            LocalWrite::DeleteMapping(peer, space) => diesel::delete(
                pair_space_mappings::table
                    .filter(pair_space_mappings::peer_device_id.eq(peer))
                    .filter(pair_space_mappings::space_id.eq(space)),
            )
            .execute(self.conn),
            LocalWrite::Setting(key, value) => diesel::insert_into(settings::table)
                .values((settings::key.eq(&key), settings::value.eq(&value)))
                .on_conflict(settings::key)
                .do_update()
                .set(settings::value.eq(&value))
                .execute(self.conn),
            LocalWrite::Snooze(row) => diesel::insert_into(notification_snoozes::table)
                .values((
                    notification_snoozes::reminder_id.eq(&row.reminder_id),
                    notification_snoozes::fire_at_utc.eq(&row.fire_at_utc),
                    notification_snoozes::created_at.eq(&row.created_at),
                ))
                .on_conflict(notification_snoozes::reminder_id)
                .do_update()
                .set((
                    notification_snoozes::fire_at_utc.eq(&row.fire_at_utc),
                    notification_snoozes::created_at.eq(&row.created_at),
                ))
                .execute(self.conn),
            LocalWrite::DeleteSnooze(id) => {
                diesel::delete(notification_snoozes::table.find(id)).execute(self.conn)
            }
        }
        .map(|_| ())
        .map_err(|e| e.to_string())
    }
}
