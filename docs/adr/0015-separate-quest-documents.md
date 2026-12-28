# 0015 — Separate quest documents

## Status

Accepted design for PR #213. Shared moves are not supported.
This decision changes the move rule in
[ADR-0014](0014-sync-by-state-reconciliation.md). It keeps Loro for document
content and gives SQLite control of current quest placement.

## Context

With quests inside a space document, a move copied the quest to a new ID.
This required changes to occurrence keys, reminders, and Focus history.
It also tied a quest's edit history to the space's shared history.

## Decision

### Quest data and space membership

Give each quest its own Loro document. Keep its content, occurrence marks,
and edit history in that document. Keep space metadata in the space document.
Use one `quest_spaces` row per stored quest ID in SQLite. The row gives the
quest's current space. A list, sync message, or backup uses that row, not
membership references in old space files.

Read quest documents on demand. Store current native snapshots in SQLite when
a document write must commit with placement or other local rows. Use the
existing files when the snapshot column is null. Full snapshots have a storage
and write cost; this decision does not establish a cost limit.

### Moves and sync

A move changes the placement and the space ID on the quest's Focus history
entries in one SQLite write transaction. The move keeps those entries, the
quest ID, quest document bytes, occurrence keys, and reminders. A failed move
makes no change. A copy is a different quest. Do not store a move request or
finish a new move at startup.

Only an eligible new local quest can move. A first send of quest identity ends
that permission, even if delivery fails. A quest from migration or import does
not get move permission. An active mapping on either space also prevents the
move. Refuse shared moves until a device can confirm the move and destination
access in the same operation. A move cannot recall data a peer already has.

Peers use typed version 4 vectors and update payloads on `fini/sync/12`.
See [Peer updates](../architecture/data.md#peer-updates) for the removal rule
and the limit on what a device can know before it accepts a quest.

### Upgrade and backup

Upgrade existing profiles in place. Keep current quest values, IDs,
occurrence marks, and device references. The old native edit history does
not have to transfer. Keep the old files. If the sources or recovery files
do not agree, stop the conversion and keep them unchanged.

Use only migration 33 for the conversion and SQLite schema change. Refuse
earlier migration 33 drafts without changing their data. See
[Migration 33](../db.md#migration-33).

Export current space metadata and native quest snapshots in backup format 6.
Keep readers for formats 3–5. Restore writes selected values as new edits;
it does not replace live documents with snapshots. Keep historical
moved-away records without making their old quest IDs active again.

### Quest row controls

Where quest order can change, hold and drag the checkbox to move the row.
Hold the rest of the row to open the context menu. A short press on the
checkbox still changes the quest status. A drag does not change that status.
Keep right-click and keyboard access to the menu.

## Alternatives

- Keep all quests in the space document. This keeps one shared document per
  space, but a move still ties quest history to its old space or copies it to
  a different identity.
- Keep the original mixed history behind a device that serves requests.
  This keeps the history in place, but a destination device cannot read or
  change it independently when that device is unavailable.
- Store the file format version separately from the database migration
  history. This removes the SQL entry but needs a separate record for startup
  and recovery. Use the existing migration history for this conversion.

See the [data architecture](../architecture/data.md) for the storage, move,
backup, and recovery contracts. Keep test results and open verification work
in the PR.
