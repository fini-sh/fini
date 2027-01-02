use super::{DbDataSource, DbSession, LocalWrite, ReminderRepository, SpaceDocDataSource};
use crate::models::checklist;
use crate::models::*;
use crate::services::db::utc_now;
use chrono::{DateTime, Local, NaiveDate, Utc};
use std::{
    collections::{hash_map::Entry, BTreeMap, HashMap, HashSet},
    sync::Arc,
};

#[derive(Clone)]
pub struct QuestRepository {
    docs: Arc<dyn SpaceDocDataSource>,
    db: Arc<dyn DbDataSource>,
    space_ids: Vec<String>,
}

impl QuestRepository {
    pub fn new(docs: Arc<dyn SpaceDocDataSource>, db: Arc<dyn DbDataSource>) -> Self {
        docs.set_local_data(db.clone());
        Self {
            docs,
            db,
            space_ids: Vec::new(),
        }
    }

    pub fn scoped(&self, ids: &[String]) -> Result<Self, String> {
        if ids.is_empty() {
            return Ok(self.clone());
        }
        let rows = self.db.read(|db| db.list_spaces())?;
        for id in ids {
            if !rows.iter().any(|row| &row.id == id) {
                return Err(format!("space {id} not found"));
            }
        }
        Ok(Self {
            docs: Arc::new(super::SpaceDocScope::new(self.docs.clone(), ids.to_vec())),
            db: self.db.clone(),
            space_ids: ids.to_vec(),
        })
    }

    /// The SQLite membership does not require any document load.
    #[cfg(any(feature = "ui-plane", test))]
    pub(crate) fn local_space_ids(&self) -> Result<Vec<String>, String> {
        self.db
            .read(|db| db.list_spaces())
            .map(|rows| rows.into_iter().map(|row| row.id).collect())
    }

    /// Select copies in the requested spaces before applying other filters.
    fn read_selected(&self, space_ids: &[String]) -> Result<Vec<Quest>, String> {
        self.db.read(|db| self.read_selected_in(space_ids, db))
    }

    fn read_selected_in(
        &self,
        space_ids: &[String],
        db: &mut dyn DbSession,
    ) -> Result<Vec<Quest>, String> {
        let mut selected = BTreeMap::<String, Quest>::new();
        let space_ids = if space_ids.is_empty() {
            &self.space_ids
        } else {
            space_ids
        };
        let local = db.list_spaces()?;
        let ids = if space_ids.is_empty() {
            local.into_iter().map(|space| space.id).collect::<Vec<_>>()
        } else {
            for id in space_ids {
                if !local.iter().any(|row| &row.id == id) {
                    return Err(format!("space {id} not found"));
                }
            }
            space_ids.to_vec()
        };
        for id in ids {
            for quest in self.docs.list_quests_in(&id, db)? {
                let replace = selected.get(&quest.id).is_none_or(|old| {
                    (
                        quest.moved_to.is_none(),
                        quest.deleted_at.is_some(),
                        quest.space_id.as_bytes(),
                    ) < (
                        old.moved_to.is_none(),
                        old.deleted_at.is_some(),
                        old.space_id.as_bytes(),
                    )
                });
                if replace {
                    selected.insert(quest.id.clone(), quest);
                }
            }
        }
        Ok(selected
            .into_values()
            .filter(|quest| quest.moved_to.is_none())
            .collect())
    }

    pub fn list(&self, input: ListQuestsInput) -> Result<Vec<Quest>, String> {
        if input.page.is_some() {
            return Err("quest paging is not supported".to_string());
        }
        let filter = input.filter;
        let text = filter.text.map(|text| text.to_lowercase());
        let mut rows = self.db.read(|db| {
            let mut rows = Vec::new();
            let mut space_marks = HashMap::<String, Vec<QuestOccurrence>>::new();
            for quest in self.read_selected_in(&filter.space_ids, db)? {
                if !filter.space_ids.is_empty() && !filter.space_ids.contains(&quest.space_id) {
                    continue;
                }
                if filter
                    .quest_ids
                    .as_ref()
                    .is_some_and(|ids| !ids.is_empty() && !ids.contains(&quest.id))
                {
                    continue;
                }
                if match filter.deleted {
                    Deleted::Exclude => quest.deleted_at.is_some(),
                    Deleted::Only => quest.deleted_at.is_none(),
                    Deleted::Include => false,
                } {
                    continue;
                }
                let days = self.read_list_rows(quest, &mut space_marks, db)?;
                rows.extend(days.into_iter().filter(|row| {
                    filter
                        .status
                        .as_deref()
                        .is_none_or(|status| row.status == status)
                        && text.as_deref().is_none_or(|text| {
                            row.title.to_lowercase().contains(text)
                                || row
                                    .description
                                    .as_deref()
                                    .unwrap_or_default()
                                    .to_lowercase()
                                    .contains(text)
                        })
                }));
            }
            Ok(rows)
        })?;
        let now = Utc::now();
        rows.sort_by(|a, b| {
            match input.order_by {
                QuestOrder::List => a.list_order(b, &now),
                QuestOrder::Rank => a.rank_order(b),
            }
            .then_with(|| a.due.cmp(&b.due))
        });
        Ok(rows)
    }

    fn read_list_rows(
        &self,
        quest: Quest,
        space_marks: &mut HashMap<String, Vec<QuestOccurrence>>,
        db: &mut dyn DbSession,
    ) -> Result<Vec<Quest>, String> {
        let marks: &[QuestOccurrence] = if quest.repeat_rule.is_some() {
            match space_marks.entry(quest.space_id.clone()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    entry.insert(self.docs.list_occurrences_in(&quest.space_id, db)?)
                }
            }
        } else {
            &[]
        };
        Ok(match RepeatingQuest::new(&quest, marks) {
            Some(repeating) => (quest.status == "active")
                .then(|| repeating.oldest_open())
                .flatten()
                .into_iter()
                .chain(repeating.closed())
                .map(|day| repeating.on_day(&day))
                .collect(),
            None => vec![quest],
        })
    }

    pub fn get(&self, id: &str) -> Result<Quest, String> {
        self.docs
            .get_quest(id)?
            .filter(|quest| quest.deleted_at.is_none() && quest.moved_to.is_none())
            .ok_or_else(|| format!("quest {id} not found"))
    }
    pub fn find_stored(&self, id: &str) -> Result<Option<Quest>, String> {
        Ok(self
            .find_stored_record(id)?
            .filter(|quest| quest.moved_to.is_none()))
    }
    /// Include moved deletion records when comparing an archive with local data.
    pub(crate) fn find_stored_record(&self, id: &str) -> Result<Option<Quest>, String> {
        self.docs.get_quest(id)
    }
    /// Use the given `DbSession` to find the quest or its moved deletion record.
    pub(crate) fn find_local_quest(
        &self,
        id: &str,
        db_session: &mut dyn DbSession,
    ) -> Result<Option<Quest>, String> {
        self.docs.find_quest(id, db_session)
    }
    pub fn get_quest_space(&self, id: &str) -> Result<(Quest, Space), String> {
        let quest = self.get(id)?;
        let space = self
            .docs
            .list_spaces()?
            .into_iter()
            .find(|space| space.id == quest.space_id)
            .ok_or("space not found")?;
        Ok((quest, space))
    }
    pub fn find_active(&self, id: &str) -> Result<Option<Quest>, String> {
        Ok(self.docs.get_quest(id)?.filter(|quest| {
            quest.deleted_at.is_none() && quest.moved_to.is_none() && quest.status == "active"
        }))
    }
    pub fn occurrences(&self, id: &str) -> Result<Vec<QuestOccurrence>, String> {
        let Some(quest) = self.find_stored(id)? else {
            return Ok(Vec::new());
        };
        let mut marks = self
            .docs
            .list_occurrences(&quest.space_id)?
            .into_iter()
            .filter(|mark| mark.quest_id == id)
            .collect::<Vec<_>>();
        marks.sort_by(|a, b| a.period_key.cmp(&b.period_key));
        Ok(marks)
    }
    pub fn all_occurrences(&self) -> Result<Vec<QuestOccurrence>, String> {
        let mut result = Vec::new();
        for quest in self.read_selected(&[])? {
            result.extend(self.occurrences(&quest.id)?);
        }
        result.sort_by(|a, b| (&a.quest_id, &a.period_key).cmp(&(&b.quest_id, &b.period_key)));
        Ok(result)
    }
    pub fn find_occurrence(&self, id: &str, day: &str) -> Result<Option<QuestOccurrence>, String> {
        Ok(self
            .occurrences(id)?
            .into_iter()
            .find(|mark| mark.period_key == day))
    }
    pub(crate) fn find_local_occurrence_mark(
        &self,
        space_id: &str,
        quest_id: &str,
        period_key: &str,
        include_moved: bool,
        db_session: &mut dyn DbSession,
    ) -> Result<Option<QuestOccurrence>, String> {
        let Some(quest) = self
            .find_local_quest(quest_id, db_session)?
            .filter(|quest| {
                quest.space_id == space_id && (include_moved || quest.moved_to.is_none())
            })
        else {
            return Ok(None);
        };
        Ok(self
            .docs
            .list_occurrences_in(&quest.space_id, db_session)?
            .into_iter()
            .find(|mark| mark.quest_id == quest_id && mark.period_key == period_key))
    }
    pub fn update_occurrence(&self, mark: &QuestOccurrence) -> Result<QuestOccurrence, String> {
        let quest = self.find_stored(&mark.quest_id)?.ok_or("quest not found")?;
        self.docs.write_occurrence(&quest.space_id, mark)?;
        Ok(mark.clone())
    }
    /// Keep the marks of moved deletion records. Use the `DbSession` for the import.
    pub(crate) fn import_occurrence_mark(
        &self,
        space_id: &str,
        mark: &QuestOccurrence,
        db_session: &mut dyn DbSession,
    ) -> Result<(), String> {
        self.docs.update_occurrence_mark(space_id, mark, db_session)
    }
    pub fn delete_occurrence(&self, id: &str, day: &str) -> Result<(), String> {
        let quest = self.find_stored(id)?.ok_or("quest not found")?;
        self.docs.delete_occurrence(&quest.space_id, id, day)
    }
    pub fn completed_occurrence_count(&self, id: &str) -> Result<i64, String> {
        Ok(self
            .occurrences(id)?
            .iter()
            .filter(|mark| mark.status.as_deref() == Some(OCCURRENCE_COMPLETED))
            .count() as i64)
    }
    pub fn resolved(&self, id: &str) -> Result<Quest, String> {
        let quest = self.get(id)?;
        let marks = self.occurrences(id)?;
        Ok(shown_quest(&quest, &marks))
    }
    pub fn is_repeating(&self, id: &str) -> Result<bool, String> {
        Ok(RepeatRule::parse(self.get(id)?.repeat_rule.as_deref()).is_some())
    }
    pub fn reminder_occurrence(
        &self,
        id: &str,
        fires_later: impl Fn(&Quest) -> bool,
    ) -> Result<Option<Quest>, String> {
        let quest = self.get(id)?;
        let marks = self.occurrences(id)?;
        Ok(Self::reminder_occurrence_for(&quest, &marks, fires_later))
    }
    fn reminder_occurrence_for(
        quest: &Quest,
        marks: &[QuestOccurrence],
        fires_later: impl Fn(&Quest) -> bool,
    ) -> Option<Quest> {
        if quest.status != "active" {
            return None;
        }
        let repeating = RepeatingQuest::new(quest, marks)?;
        let day = repeating
            .open_from(Local::now().date_naive())
            .map(|key| repeating.on_day(&key))
            .find(fires_later);
        day
    }
    pub fn missed_reminder_occurrence(
        &self,
        quest: &Quest,
        fired: impl Fn(&Quest) -> bool,
    ) -> Result<Option<Quest>, String> {
        if quest.deleted_at.is_some() {
            return Ok(None);
        }
        let marks = self.occurrences(&quest.id)?;
        let Some(repeating) = RepeatingQuest::new(quest, &marks) else {
            return Ok(fired(quest).then(|| quest.clone()));
        };
        Ok(repeating
            .open_through(Local::now().date_naive())
            .iter()
            .rev()
            .map(|key| repeating.on_day(key))
            .find(fired))
    }
    pub fn focus(&self, now: DateTime<Utc>) -> Result<Option<Quest>, String> {
        let candidates = self
            .list(ListQuestsInput {
                filter: QuestFilter {
                    status: Some("active".to_string()),
                    ..Default::default()
                },
                ..Default::default()
            })?
            .into_iter()
            .filter(|quest| quest.due_at().is_none_or(|due| due <= now))
            .collect::<Vec<_>>();
        let moments = self.last_set_focus_at()?;
        let newest = candidates
            .iter()
            .filter_map(|quest| {
                let at = [moments.get(&quest.id).copied(), quest.due_at()]
                    .into_iter()
                    .flatten()
                    .max()?;
                Some((at, quest))
            })
            .max_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.rank_order(a.1)))
            .map(|(_, quest)| quest.clone());
        Ok(newest.or_else(|| candidates.into_iter().next()))
    }
    fn last_set_focus_at(&self) -> Result<HashMap<String, DateTime<Utc>>, String> {
        let rows = self.db.read(|db| db.list_focus_history())?;
        let mut moments = HashMap::new();
        for row in rows {
            match self.docs.get_quest(&row.quest_id)? {
                None => {}
                Some(_) => {
                    if let Some(at) = parse_utc_timestamp(&row.created_at) {
                        moments
                            .entry(row.quest_id)
                            .and_modify(|old: &mut DateTime<Utc>| *old = (*old).max(at))
                            .or_insert(at);
                    }
                }
            }
        }
        Ok(moments)
    }
    pub fn record_focus_history(
        &self,
        id: &str,
        space_id: &str,
        trigger: &str,
        created_at: Option<&str>,
    ) -> Result<(), String> {
        self.get(id)?;
        self.write_focus_history(id, space_id, trigger, created_at)
    }
    fn write_focus_history(
        &self,
        id: &str,
        space_id: &str,
        trigger: &str,
        created_at: Option<&str>,
    ) -> Result<(), String> {
        let row = Self::focus_history_entry(id, space_id, trigger, created_at);
        self.db
            .write_transaction(|db| db.write(LocalWrite::FocusHistory(row)))
    }
    fn focus_history_entry(
        id: &str,
        space_id: &str,
        trigger: &str,
        created_at: Option<&str>,
    ) -> FocusHistoryEntry {
        FocusHistoryEntry {
            id: uuid::Uuid::new_v4().to_string(),
            quest_id: id.to_string(),
            space_id: space_id.to_string(),
            trigger: trigger.to_string(),
            created_at: created_at.map(str::to_string).unwrap_or_else(utc_now),
        }
    }
    pub fn delete_focus_history(&self, id: &str) -> Result<(), String> {
        self.db
            .write_transaction(|db| db.write(LocalWrite::DeleteFocusHistory(id.to_string())))
    }
    pub fn set_focus(&self, id: &str, trigger: &str) -> Result<Quest, String> {
        let source = self
            .find_active(id)?
            .ok_or("cannot set Focus on non-active quest")?
            .space_id;
        self.db.write_transaction(|db| {
            let at = utc_now();
            let mut shown = None;
            let mut edit = |quest: &Quest, marks: &[QuestOccurrence]| {
                if quest.deleted_at.is_some()
                    || quest.moved_to.is_some()
                    || quest.status != "active"
                {
                    return Err("cannot set Focus on non-active quest".into());
                }
                let mut quest = quest.clone();
                quest.updated_at.clone_from(&at);
                shown = Some(shown_quest(&quest, marks));
                Ok(QuestChange {
                    quest,
                    quest_row_changed: true,
                    occurrences: Vec::new(),
                    removed_occurrences: Vec::new(),
                    restore_should_focus: false,
                    due_reminder_only: false,
                })
            };
            self.docs.write_quest_edit(&source, id, &mut edit, db)?;
            let quest = shown.ok_or("Fini did not read the quest edit.")?;
            db.write(LocalWrite::FocusHistory(Self::focus_history_entry(
                id,
                &source,
                trigger,
                Some(&at),
            )))?;
            Ok(quest)
        })
    }

    pub fn create(&self, mut input: CreateQuestInput) -> Result<Quest, String> {
        validate_metadata(input.energy, input.priority)?;
        if !self
            .docs
            .list_spaces()?
            .iter()
            .any(|space| space.id == input.space_id)
        {
            return Err("space not found".to_string());
        }
        if RepeatRule::parse(input.repeat_rule.as_deref()).is_some() && input.due.is_none() {
            input.due = Some(period_key_of(Local::now().date_naive()));
        }
        let keys = self
            .read_selected(&[])?
            .into_iter()
            .map(|quest| quest.order_rank)
            .filter(|key| Rank::validate(key).is_ok())
            .collect::<Vec<_>>();
        let now = utc_now();
        let quest = Quest {
            id: uuid::Uuid::new_v4().to_string(),
            space_id: input.space_id,
            title: input.title,
            is_checklist: !checklist::parse(input.description.as_deref().unwrap_or_default())
                .is_empty(),
            description: input.description,
            status: "active".to_string(),
            energy: input.energy,
            priority: input.priority,
            due: input.due,
            due_time: input.due_time,
            repeat_rule: input.repeat_rule,
            completed_at: None,
            order_rank: Rank::between(keys.iter().max().map(String::as_str), None)?,
            focus_enter_count: 0,
            created_at: now.clone(),
            updated_at: now,
            deleted_at: None,
            moved_to: None,
        };
        self.docs.create_quest(&quest.space_id, &quest)?;
        self.resolved(&quest.id)
    }

    /// Write archive values as new edits in the destination space.
    pub fn import_quest(&self, quest: &Quest) -> Result<(), String> {
        self.db
            .write_transaction(|db| self.import_quest_in(quest, db))
    }

    pub(crate) fn import_quest_in(
        &self,
        quest: &Quest,
        db: &mut dyn DbSession,
    ) -> Result<(), String> {
        validate_metadata(quest.energy, quest.priority)?;
        self.docs.write_quest_in(quest, db)
    }

    fn quest_with_patch(previous: &Quest, patch: QuestUpdatePatch) -> Result<Quest, String> {
        let mut quest = previous.clone();
        let input = patch.input;
        if let Some(title) = input.title {
            quest.title = title;
        }
        if let Some(status) = input.status {
            if !matches!(status.as_str(), "active" | "completed" | "abandoned") {
                return Err("invalid quest status".to_string());
            }
            quest.completed_at = (status == "completed").then(utc_now);
            quest.status = status;
        }
        if let Some(energy) = input.energy {
            quest.energy = energy;
        }
        if let Some(priority) = input.priority {
            quest.priority = priority;
        }
        if let Some(value) = input.description {
            quest.description = Some(value);
        }
        if let Some(value) = input.due {
            quest.due = Some(value);
        }
        if let Some(value) = input.due_time {
            quest.due_time = Some(value);
        }
        if let Some(value) = input.repeat_rule {
            quest.repeat_rule = Some(value);
        }
        for (target, edit) in [
            (&mut quest.description, patch.description),
            (&mut quest.due, patch.due),
            (&mut quest.due_time, patch.due_time),
            (&mut quest.repeat_rule, patch.repeat_rule),
        ] {
            match edit {
                QuestFieldPatch::Unchanged => {}
                QuestFieldPatch::Set(value) => *target = Some(value),
                QuestFieldPatch::Clear => *target = None,
            }
        }
        quest.is_checklist =
            !checklist::parse(quest.description.as_deref().unwrap_or_default()).is_empty();
        validate_metadata(quest.energy, quest.priority)?;
        if quest != *previous {
            quest.updated_at = utc_now();
        }
        Ok(quest)
    }
    /// Repeat this device-row write after a peer move or a failed local SQL write.
    pub fn move_quest_references(&self, source_id: &str, quest_id: &str) -> Result<(), String> {
        let destination = self
            .move_destination(source_id, quest_id)?
            .ok_or("destination quest not found")?;
        self.db.write_transaction(|db| {
            db.write(LocalWrite::MoveQuest {
                source_id: source_id.to_string(),
                quest_id: destination.id,
                space_id: destination.space_id,
            })
        })
    }

    fn move_destination(&self, source_id: &str, quest_id: &str) -> Result<Option<Quest>, String> {
        let source = self
            .docs
            .get_quest(source_id)?
            .ok_or("source quest not found")?;
        if source.moved_to.as_deref() != Some(quest_id) {
            return Err("quest move does not match its deletion record".to_string());
        }
        let mut visited = HashSet::from([source_id.to_string()]);
        let mut next = quest_id.to_string();
        loop {
            if !visited.insert(next.clone()) {
                return Err("quest move returns to an earlier id".to_string());
            }
            let Some(destination) = self.docs.get_quest(&next)? else {
                return Ok(None);
            };
            if let Some(target) = &destination.moved_to {
                next = target.clone();
            } else {
                return Ok(Some(destination));
            }
        }
    }

    /// Keep device rows until the full move destination is available.
    pub fn move_stored_quest_references(&self) -> Result<bool, String> {
        let ids = self.db.read(|db| {
            let mut ids: HashSet<_> = db
                .list_reminders()?
                .into_iter()
                .map(|row| row.quest_id)
                .collect();
            ids.extend(db.list_focus_history()?.into_iter().map(|row| row.quest_id));
            Ok(ids)
        })?;
        let mut writes = Vec::new();
        for id in ids {
            let source = match self.docs.get_quest(&id) {
                Ok(Some(source)) => source,
                Ok(None) => continue,
                Err(error) => return Err(format!("cannot read move source {id}: {error}")),
            };
            let Some(target) = &source.moved_to else {
                continue;
            };
            match self.move_destination(&id, target) {
                Ok(Some(destination)) => writes.push(LocalWrite::MoveQuest {
                    source_id: id,
                    quest_id: destination.id,
                    space_id: destination.space_id,
                }),
                Ok(None) => {}
                Err(error) => {
                    return Err(format!("cannot read move destination for {id}: {error}"))
                }
            }
        }
        if writes.is_empty() {
            return Ok(false);
        }
        self.db.write_transaction(|db| {
            for write in writes {
                db.write(write)?;
            }
            Ok(true)
        })
    }
    pub fn delete(&self, id: &str) -> Result<Quest, String> {
        let mut quest = self.get(id)?;
        quest.deleted_at = Some(utc_now());
        self.docs.update_quest(&quest.space_id, &quest)?;
        Ok(quest)
    }
    pub fn restore(&self, id: &str) -> Result<Quest, String> {
        let mut quest = self.find_stored(id)?.ok_or("quest not found")?;
        if quest.deleted_at.is_some() {
            quest.deleted_at = None;
            self.docs.update_quest(&quest.space_id, &quest)?;
        }
        self.get(id)
    }
    pub fn purge(&self) -> Result<Vec<String>, String> {
        let cutoff = Utc::now() - chrono::Duration::days(30);
        self.db.write_transaction(|db| {
            let mut affected = Vec::new();
            for space in db.list_spaces()? {
                let placements: HashMap<_, _> = db
                    .quest_spaces(Some(&space.id))?
                    .into_iter()
                    .map(|(id, _, number, may_move)| (id, (number, may_move)))
                    .collect();
                for quest in self.docs.list_quests_in(&space.id, db)? {
                    if quest.moved_to.is_none()
                        && quest
                            .deleted_at
                            .as_deref()
                            .and_then(parse_utc_timestamp)
                            .is_some_and(|at| at < cutoff)
                    {
                        let id = quest.id;
                        let (number, may_move) =
                            placements.get(&id).ok_or("The quest space is absent.")?;
                        let shared = db.quest_is_shared(&id, &space.id, number)?;
                        if !shared && !may_move {
                            continue;
                        }
                        db.purge_quest(&id, &space.id, shared.then_some(number.as_str()), true)?;
                        affected.push(id);
                    }
                }
            }
            affected.sort();
            Ok(affected)
        })
    }
    pub fn list_history(&self, id: &str, field: &str) -> Result<Vec<Quest>, String> {
        self.find_stored(id)?.ok_or("quest not found")?;
        self.docs.list_history(id, field)
    }

    fn rank_list(&self, db: &mut dyn DbSession) -> Result<Vec<Quest>, String> {
        let mut rows = Vec::new();
        let mut space_marks = HashMap::<String, Vec<QuestOccurrence>>::new();
        for quest in self
            .read_selected_in(&[], db)?
            .into_iter()
            .filter(|quest| quest.deleted_at.is_none())
        {
            let marks = match space_marks.entry(quest.space_id.clone()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    entry.insert(self.docs.list_occurrences_in(&quest.space_id, db)?)
                }
            };
            rows.push(shown_quest(&quest, marks));
        }
        rows.sort_by(Quest::rank_order);
        Ok(rows)
    }
    fn placement_slot(
        rows: &[Quest],
        id: &str,
        placement: &QuestPlacement,
    ) -> Result<usize, String> {
        let position = |target: &str| {
            if id == target {
                return Err("quest cannot move next to itself".to_string());
            }
            rows.iter()
                .position(|quest| quest.id == target)
                .ok_or_else(|| format!("quest {target} not found"))
        };
        match placement {
            QuestPlacement::Top => Ok(0),
            QuestPlacement::Bottom => Ok(rows.len()),
            QuestPlacement::Before(id) => position(id),
            QuestPlacement::After(id) => position(id).map(|index| index + 1),
        }
    }
    pub fn move_quest(&self, id: &str, placement: &QuestPlacement) -> Result<Vec<String>, String> {
        self.db.write_transaction(|db| {
            self.move_quest_in(id, placement, db)
                .map(|(_, written)| written)
        })
    }
    fn move_quest_in(
        &self,
        id: &str,
        placement: &QuestPlacement,
        db: &mut dyn DbSession,
    ) -> Result<(String, Vec<String>), String> {
        let mut rows = self.rank_list(db)?;
        let index = rows
            .iter()
            .position(|quest| quest.id == id)
            .ok_or_else(|| format!("quest {id} not found"))?;
        let quest = rows.remove(index);
        let slot = Self::placement_slot(&rows, id, placement)?;
        let lower = slot
            .checked_sub(1)
            .map(|index| rows[index].order_rank.as_str());
        let upper = rows.get(slot).map(|row| row.order_rank.as_str());
        if let Ok(key) = Rank::between(lower, upper) {
            if key.len() <= Rank::MAX_KEY_LEN {
                self.write_rank(db, &quest, &key, true)?;
                return Ok((key, vec![id.to_string()]));
            }
        }
        rows.insert(slot, quest);
        let keys = Rank::spread(rows.len());
        let rank = keys[slot].clone();
        let mut written = vec![id.to_string()];
        for (row, key) in rows.into_iter().zip(keys) {
            let moves = row.id == id;
            if moves || row.order_rank != key {
                self.write_rank(db, &row, &key, moves)?;
                if !moves {
                    written.push(row.id);
                }
            }
        }
        Ok((rank, written))
    }
    fn write_rank(
        &self,
        db: &mut dyn DbSession,
        row: &Quest,
        key: &str,
        moves: bool,
    ) -> Result<(), String> {
        self.docs.write_quest_edit(
            &row.space_id,
            &row.id,
            &mut |quest, _| {
                if quest.deleted_at.is_some() || quest.moved_to.is_some() {
                    return Err(format!("quest {} not found", quest.id));
                }
                let mut quest = quest.clone();
                quest.order_rank = key.to_string();
                if moves {
                    quest.updated_at = utc_now();
                }
                Ok(QuestChange {
                    quest,
                    quest_row_changed: true,
                    occurrences: Vec::new(),
                    removed_occurrences: Vec::new(),
                    restore_should_focus: false,
                    due_reminder_only: false,
                })
            },
            db,
        )
    }

    pub fn complete(&self, id: &str, origin: Option<&str>) -> Result<QuestChange, String> {
        self.update(
            id,
            status_patch(OCCURRENCE_COMPLETED),
            EditScope::All,
            None,
            origin,
        )
    }
    pub fn abandon(&self, id: &str, origin: Option<&str>) -> Result<QuestChange, String> {
        self.update(
            id,
            status_patch(OCCURRENCE_ABANDONED),
            EditScope::All,
            None,
            origin,
        )
    }
    pub fn update(
        &self,
        id: &str,
        patch: QuestUpdatePatch,
        scope: EditScope,
        period_key: Option<&str>,
        _origin: Option<&str>,
    ) -> Result<QuestChange, String> {
        self.update_with(id, patch, scope, period_key, |_, _, _, _| Ok(()))
    }

    #[cfg(feature = "cli-plane")]
    pub(crate) fn update_with_reminders(
        &self,
        id: &str,
        patch: QuestUpdatePatch,
        trigger: Option<&str>,
        placement: Option<&QuestPlacement>,
    ) -> Result<QuestChange, String> {
        self.update_with(
            id,
            patch,
            EditScope::All,
            None,
            |db, change, quest, marks| {
                Self::update_reminders(db, quest, marks)?;
                if let Some(trigger) = trigger.or(change.restore_should_focus.then_some("manual")) {
                    db.write(LocalWrite::FocusHistory(Self::focus_history_entry(
                        &quest.id,
                        &quest.space_id,
                        trigger,
                        None,
                    )))?;
                }
                if let Some(placement) = placement {
                    change.quest.order_rank = self.move_quest_in(id, placement, db)?.0;
                }
                Ok(())
            },
        )
    }

    #[cfg(feature = "cli-plane")]
    fn update_reminders(
        db: &mut dyn DbSession,
        quest: &Quest,
        marks: &[QuestOccurrence],
    ) -> Result<(), String> {
        if quest.status == "active" {
            let repeats = RepeatRule::parse(quest.repeat_rule.as_deref()).is_some();
            if repeats || quest.due.is_some() {
                let rows = db.quest_reminders(&quest.id)?;
                let now = Utc::now();
                if !repeats
                    || Self::reminder_occurrence_for(quest, marks, |day| {
                        ReminderRepository::fires_later(day, &rows, now)
                    })
                    .is_some()
                {
                    return ReminderRepository::write_due_reminder(db, &quest.id, rows).map(|_| ());
                }
            }
        }
        db.write(LocalWrite::DeleteQuestReminders(quest.id.clone()))
    }

    fn update_with(
        &self,
        id: &str,
        patch: QuestUpdatePatch,
        scope: EditScope,
        period_key: Option<&str>,
        write: impl FnOnce(
            &mut dyn DbSession,
            &mut QuestChange,
            &Quest,
            &[QuestOccurrence],
        ) -> Result<(), String>,
    ) -> Result<QuestChange, String> {
        let source = self.get(id)?.space_id;
        if let Some(destination) = patch.input.space_id.as_deref().filter(|id| *id != source) {
            if !patch.is_quest_space() {
                return Err("Move the quest and change its data separately.".into());
            }
            let (quest, marks) = self.docs.move_quest_space(id, &source, destination)?;
            return Ok(QuestChange {
                quest: shown_quest(&quest, &marks),
                quest_row_changed: true,
                occurrences: Vec::new(),
                removed_occurrences: Vec::new(),
                restore_should_focus: false,
                due_reminder_only: false,
            });
        }
        if patch.is_quest_space() {
            return Ok(QuestChange {
                quest: self.get(id)?,
                quest_row_changed: false,
                occurrences: Vec::new(),
                removed_occurrences: Vec::new(),
                restore_should_focus: false,
                due_reminder_only: false,
            });
        }
        self.db.write_transaction(|db| {
            let due_reminder_key = ReminderRepository::due_reminder_key(id);
            let update_due_reminder = (!matches!(patch.due, QuestFieldPatch::Unchanged)
                || !matches!(patch.due_time, QuestFieldPatch::Unchanged)
                || !matches!(patch.repeat_rule, QuestFieldPatch::Unchanged))
                && db.find_setting(&due_reminder_key)?.is_some();
            let mut patch = Some(patch);
            let mut result = None;
            let mut edit = |quest: &Quest, marks: &[QuestOccurrence]| {
                if quest.deleted_at.is_some() || quest.moved_to.is_some() {
                    return Err("The quest is deleted.".into());
                }
                let patch = patch.take().ok_or("Fini already read the quest edit.")?;
                validate_optional_metadata(patch.input.energy, patch.input.priority)?;
                let (change, day) = Self::quest_change(quest, marks, patch, scope, period_key)?;
                let mut shown = change.clone();
                shown.due_reminder_only = update_due_reminder
                    && change.quest == *quest
                    && change.removed_occurrences.is_empty()
                    && change.occurrences.iter().all(|mark| marks.contains(mark));
                let repeats = RepeatingQuest::new(quest, marks).is_some();
                let mut updated_marks = Vec::new();
                if repeats || RepeatRule::parse(change.quest.repeat_rule.as_deref()).is_some() {
                    updated_marks.extend(
                        marks
                            .iter()
                            .filter(|mark| {
                                !change.removed_occurrences.contains(&mark.period_key)
                                    && !change
                                        .occurrences
                                        .iter()
                                        .any(|row| row.period_key == mark.period_key)
                            })
                            .cloned(),
                    );
                    updated_marks.extend(change.occurrences.iter().cloned());
                }
                if repeats {
                    shown.quest = Self::repeat_quest(&change.quest, &updated_marks, day.as_deref());
                }
                result = Some((shown, change.quest.clone(), updated_marks));
                Ok(change)
            };
            self.docs.write_quest_edit(&source, id, &mut edit, db)?;
            let (mut result, quest, marks) = result.ok_or("Fini did not read the quest edit.")?;
            if update_due_reminder {
                db.write(LocalWrite::DeleteSetting(due_reminder_key))?;
            }
            if result.restore_should_focus {
                db.write(LocalWrite::FocusHistory(Self::focus_history_entry(
                    id, &source, "restore", None,
                )))?;
            }
            write(db, &mut result, &quest, &marks)?;
            Ok(result)
        })
    }

    fn quest_change(
        quest: &Quest,
        marks: &[QuestOccurrence],
        patch: QuestUpdatePatch,
        scope: EditScope,
        period_key: Option<&str>,
    ) -> Result<(QuestChange, Option<String>), String> {
        let Some(repeating) = RepeatingQuest::new(quest, marks) else {
            return Ok((Self::one_time_change(quest, patch)?, None));
        };
        let mut change = QuestChange {
            quest: quest.clone(),
            quest_row_changed: false,
            occurrences: Vec::new(),
            removed_occurrences: Vec::new(),
            restore_should_focus: false,
            due_reminder_only: false,
        };

        match patch.input.status.as_deref() {
            Some(status @ (OCCURRENCE_COMPLETED | OCCURRENCE_ABANDONED)) => {
                let day = period_key
                    .map(str::to_string)
                    .or_else(|| repeating.oldest_open())
                    .ok_or("the quest has no open occurrence")?;
                change
                    .occurrences
                    .push(Self::closed_occurrence(&repeating, &day, status));
                return Ok((change, Some(day)));
            }
            Some("active") if period_key.is_some() => {
                let day = period_key.unwrap();
                if let Some(mark) = Self::open_occurrence(&repeating, day)? {
                    change.occurrences.push(mark);
                } else {
                    change.removed_occurrences.push(day.into());
                }
                return Ok((change, None));
            }
            _ => {}
        }
        if matches!(patch.repeat_rule, QuestFieldPatch::Clear) {
            let mut rest = patch;
            rest.repeat_rule = QuestFieldPatch::Unchanged;
            rest.input.status = None;
            let stored = Self::quest_with_patch(quest, rest)?;
            let repeating = RepeatingQuest::new(&stored, marks).ok_or("quest does not repeat")?;
            change.quest = Self::stopped_repeat(&repeating)?;
            change.quest_row_changed = true;
            return Ok((change, None));
        }
        match scope {
            EditScope::Day => {
                let day = period_key
                    .map(str::to_string)
                    .or_else(|| repeating.oldest_open())
                    .ok_or("the quest has no open occurrence")?;
                let mut mark = repeating.mark_or_new(&day);
                if let Some(title) = patch.input.title {
                    mark.title = (title != quest.title).then_some(title);
                }
                if let Some(energy) = patch.input.energy {
                    mark.energy = (energy != quest.energy).then_some(energy);
                }
                if let Some(priority) = patch.input.priority {
                    mark.priority = (priority != quest.priority).then_some(priority);
                }
                match patch.description {
                    QuestFieldPatch::Set(value) => mark.description = Some(value),
                    QuestFieldPatch::Clear => mark.description = None,
                    QuestFieldPatch::Unchanged => {
                        if let Some(value) = patch.input.description {
                            mark.description = Some(value);
                        }
                    }
                }
                match patch.due_time {
                    QuestFieldPatch::Set(value) => {
                        mark.due_time = (Some(&value) != quest.due_time.as_ref()).then_some(value);
                    }
                    QuestFieldPatch::Clear => mark.due_time = None,
                    QuestFieldPatch::Unchanged => {
                        if let Some(value) = patch.input.due_time {
                            mark.due_time = Some(value);
                        }
                    }
                }
                mark.updated_at = utc_now();
                change.occurrences.push(mark);
                Ok((change, Some(day)))
            }
            EditScope::All => {
                let mut patch = patch;
                patch.input.status = None;
                let changed = match (
                    &patch.repeat_rule,
                    RepeatRule::parse(quest.repeat_rule.as_deref()),
                ) {
                    (QuestFieldPatch::Set(rule), Some(stored)) => {
                        RepeatRule::parse(Some(rule)).is_some_and(|new| !new.same_days_as(&stored))
                    }
                    _ => false,
                };
                if changed && matches!(patch.due, QuestFieldPatch::Unchanged) {
                    patch.due = QuestFieldPatch::Set(period_key_of(Local::now().date_naive()));
                }
                change.quest = Self::quest_with_patch(quest, patch)?;
                change.quest_row_changed = true;
                Ok((change, None))
            }
        }
    }
    fn one_time_change(previous: &Quest, patch: QuestUpdatePatch) -> Result<QuestChange, String> {
        let quest = Self::quest_with_patch(previous, patch)?;
        let restore_should_focus = previous.status != "active"
            && quest.status == "active"
            && should_set_focus_now_for_restore(quest.due.as_deref(), Utc::now());
        let mut occurrences = Vec::new();
        if RepeatRule::parse(previous.repeat_rule.as_deref()).is_none()
            && RepeatRule::parse(quest.repeat_rule.as_deref()).is_some()
            && quest.is_checklist
        {
            if let Some(day) = quest.due.as_deref() {
                if quest.description.as_deref().map(checklist::reset_unchecked) != quest.description
                {
                    let mut mark = QuestOccurrence::new(&quest.id, day, &utc_now());
                    mark.description = quest.description.clone();
                    occurrences.push(mark);
                }
            }
        }
        Ok(QuestChange {
            quest,
            quest_row_changed: true,
            occurrences,
            removed_occurrences: Vec::new(),
            restore_should_focus,
            due_reminder_only: false,
        })
    }
    fn closed_occurrence(
        repeating: &RepeatingQuest<'_>,
        day: &str,
        status: &str,
    ) -> QuestOccurrence {
        let mut mark = repeating.mark_or_new(day);
        let now = utc_now();
        mark.status = Some(status.to_string());
        mark.closed_at = Some(now.clone());
        mark.updated_at = now;
        if repeating.quest().is_checklist && mark.description.is_none() {
            mark.description = repeating.on_day(day).description;
        }
        mark
    }
    fn open_occurrence(
        repeating: &RepeatingQuest<'_>,
        day: &str,
    ) -> Result<Option<QuestOccurrence>, String> {
        let mut mark = repeating
            .mark(day)
            .cloned()
            .ok_or("this day is not closed")?;
        mark.status = None;
        mark.closed_at = None;
        mark.updated_at = utc_now();
        let keep = mark.title.is_some()
            || mark.energy.is_some()
            || mark.priority.is_some()
            || mark.due_time.is_some()
            || (mark.description.is_some()
                && mark.description
                    != repeating
                        .quest()
                        .description
                        .as_deref()
                        .map(checklist::reset_unchecked));
        Ok(keep.then_some(mark))
    }
    fn stopped_repeat(repeating: &RepeatingQuest<'_>) -> Result<Quest, String> {
        let quest = repeating.quest();
        let closed = repeating.closed();
        let mut patch = QuestUpdatePatch::unchanged(UpdateQuestInputBuilder::default().build());
        match closed.last() {
            Some(last) => {
                let mut rule = repeating.rule().clone();
                rule.end = Some("on_date".to_string());
                rule.end_date = Some(last.clone());
                rule.end_after = None;
                patch.input.status = Some("completed".to_string());
                patch.repeat_rule = QuestFieldPatch::Set(
                    serde_json::to_string(&rule).map_err(|error| error.to_string())?,
                );
            }
            None => {
                patch.repeat_rule = QuestFieldPatch::Clear;
                if let Some(day) = repeating.oldest_open().map(|day| repeating.on_day(&day)) {
                    patch.input.title = Some(day.title);
                    patch.input.energy = Some(day.energy);
                    patch.input.priority = Some(day.priority);
                    patch.description = day
                        .description
                        .map_or(QuestFieldPatch::Clear, QuestFieldPatch::Set);
                    patch.due_time = day
                        .due_time
                        .map_or(QuestFieldPatch::Clear, QuestFieldPatch::Set);
                }
            }
        }
        Self::quest_with_patch(quest, patch)
    }
    pub fn complete_open_days(
        &self,
        id: &str,
        _origin: Option<&str>,
    ) -> Result<QuestChange, String> {
        let quest = self.get(id)?;
        let marks = self.occurrences(id)?;
        let repeating = RepeatingQuest::new(&quest, &marks).ok_or("quest does not repeat")?;
        let days = repeating.open_through(Local::now().date_naive());
        if days.is_empty() {
            return Err("no open occurrence is dated today or before".to_string());
        }
        let mut closed = Vec::new();
        for day in &days {
            closed.push(self.update_occurrence(&Self::closed_occurrence(
                &repeating,
                day,
                OCCURRENCE_COMPLETED,
            ))?);
        }
        self.complete_repeat(
            id,
            closed,
            Vec::new(),
            false,
            days.last().map(String::as_str),
        )
    }
    fn complete_repeat(
        &self,
        id: &str,
        occurrences: Vec<QuestOccurrence>,
        removed_occurrences: Vec<String>,
        quest_row_changed: bool,
        changed_day: Option<&str>,
    ) -> Result<QuestChange, String> {
        let stored = self.get(id)?;
        let marks = self.occurrences(id)?;
        Ok(QuestChange {
            quest: Self::repeat_quest(&stored, &marks, changed_day),
            occurrences,
            removed_occurrences,
            quest_row_changed,
            restore_should_focus: false,
            due_reminder_only: false,
        })
    }

    fn repeat_quest(stored: &Quest, marks: &[QuestOccurrence], changed_day: Option<&str>) -> Quest {
        match RepeatingQuest::new(stored, marks) {
            Some(repeating) => {
                let open = (stored.status == "active")
                    .then(|| repeating.oldest_open())
                    .flatten();
                match (open, changed_day) {
                    (Some(day), _) => repeating.on_day(&day),
                    (None, Some(day)) => repeating.on_day(day),
                    _ => (*stored).clone(),
                }
            }
            None => (*stored).clone(),
        }
    }
}

fn shown_quest(quest: &Quest, marks: &[QuestOccurrence]) -> Quest {
    match RepeatingQuest::new(quest, marks) {
        Some(repeating) if quest.status == "active" => repeating
            .oldest_open()
            .map(|day| repeating.on_day(&day))
            .unwrap_or_else(|| quest.clone()),
        _ => quest.clone(),
    }
}
fn status_patch(status: &str) -> QuestUpdatePatch {
    QuestUpdatePatch::unchanged(UpdateQuestInputBuilder::default().status(status).build())
}
pub(crate) fn should_set_focus_now_for_restore(due: Option<&str>, now: DateTime<Utc>) -> bool {
    due.and_then(|due| NaiveDate::parse_from_str(due, "%Y-%m-%d").ok())
        .is_none_or(|due| due <= now.date_naive())
}

#[derive(Clone)]
pub struct QuestChange {
    pub quest: Quest,
    pub quest_row_changed: bool,
    pub occurrences: Vec<QuestOccurrence>,
    pub removed_occurrences: Vec<String>,
    pub restore_should_focus: bool,
    pub due_reminder_only: bool,
}
