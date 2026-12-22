# 0015 — Separate quest documents

## Status

Accepted design for PR #213. Shared move confirmation is not complete.
This decision changes the move rule in
[ADR-0014](0014-sync-by-state-reconciliation.md). It keeps Loro for shared
data and SQLite for device data.

## Context

With quests inside a space document, a move copied the quest to a new ID.
This required changes to occurrence keys, reminders, and Focus history.
It also tied a quest's edit history to the space's shared history.

## Decision

### Quest data and space membership

Give each quest its own Loro document. Keep its content, occurrence marks,
and edit history in that document. Keep space metadata and quest membership
in the space document. A move changes membership, not the quest ID or its
history. A copy is a different quest.

Read quest documents on demand. Separate documents let peers exchange quest
content by membership, but add files and sync data. Keeping all quest
documents open uses more memory. This decision does not select a packed file
format or an index for list and search reads.

### Moves and sync

Keep pending moves in existing device settings, not in a new table. A move
request does not change membership or give peers access to content. Record
approval before changing the documents. After a restart, finish an approved
local move and update the device references before removing its request.

The device that first shares a quest confirms its shared moves. If that device
is unavailable, keep the move pending. A destination must grant access
separately. Do not send future edits to peers with access only to the source.
An approval to read a destination does not by itself move a quest.

The implementation records the first device and checks destination access.
It does not yet complete shared moves. The new sync format requires compatible
app versions on both devices. It does not recall data already received.

### Upgrade and backup

Upgrade existing profiles in place. Keep current quest values, IDs,
occurrence marks, and device references. The old native edit history does
not have to transfer. Keep the old files. If the sources or recovery files
do not agree, stop the conversion and keep them unchanged.

Use the existing migration history to record the conversion. The SQL entry
has no schema change: Rust writes and checks the document files before
startup records the version. See
[Changes to document files only](../db.md#changes-to-document-files-only).

Export native space and quest snapshots in the new backup format. Keep the
readers for older supported archives. Restore writes selected values as new
edits; it does not replace live documents with snapshots. Keep moved-away
records without making their old quest IDs active again.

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
