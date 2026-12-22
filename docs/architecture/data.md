# Data

The ownership, storage and backup contracts for Fini data. Repository
composition and SQLite access are in [`db.md`](../db.md). Model and storage
conversion rules are in [`code-design.md`](code-design.md#objects-own-their-state-and-their-behavior).
The reasons for separate quest documents are in
[ADR-0015](../adr/0015-separate-quest-documents.md).

## Local-first boundary

Fini is local-first. The main app stores and processes data on the device.
The main app has no cloud database or cloud backend. Device-to-device sync
preserves local data ownership.

## Data ownership

- Loro owns shared space metadata, quests and occurrence marks. Each quest
  has its own `LoroDoc`, which also holds its occurrence marks. Space documents
  hold space metadata and references to quests, not quest content. SQLite owns
  device data: space membership and order, reminders, snoozes, Focus history,
  settings, pairs, channels and mappings. SpaceSync shares only document data.
  A backup can carry selected device data, as defined in "Backups" below.
- Upgrade the previous quest format in place. Keep current quest data and
  references. The previous native edit history does not have to transfer.
  Keep the source files as described in [Cutover](#cutover).
- Repositories own operations that change both stores. Document edits become
  durable before the device rows change in one SQLite transaction.
- Reads keep device rows when the loaded documents do not contain their quest.
  Another process can have written data that this cache has not read yet.
  Explicit deletion and purge own cleanup; reads do not repair storage.

A soft-deleted quest is still stored. Keep its reminders, focus history and day
marks until purge. Cancel notifications and snoozes when the selected identity
is deleted or absent. A surviving selected live copy remains eligible for its
reminders. Keep device rows while any stored copy of that quest id remains in
any space, including a deleted copy.
Unavailable document data is not proof that a quest was deleted. Keep local
rows and existing timers when a failed read prevents complete selection.
Cancel notifications only when a complete read establishes that the selected
identity is deleted, absent or not eligible. There is no outbox or cross-store
transaction.

## Per-document storage

```text
<data dir>/
  fini.db                         device data and local space membership/order
  spaces/
    <space-id>/
      snapshot.bin                full Loro snapshot, with history
      updates/
        <peer-id>-<n>.bin          durable updates
  quests/
    <quest-id>/
      updates/
        <uuid>.bin                durable quest updates
```

The data directory is the parent of the resolved database path, including a
`FINI_DB_PATH` override. Independent databases need separate parent directories.
Each document instance keeps Loro's new random peer id at each app or CLI start.
No stored peer id or writer file lock is required.

[`LoroSpaceDocDataSource`](../../src-tauri/src/repositories/loro-space-doc.data-source.rs)
owns loaded documents, durable files and the model cache. All space documents
load when an operation needs them and stay loaded while the app runs. The
adapter owns the loading state and error of each space. A read of one space
does not require an unrelated space to load. A failed read remains an error
until starting again succeeds; it is not an empty document or a deleted space.
[`LoroQuestDocDataSource`](../../src-tauri/src/repositories/loro-quest-doc.data-source.rs)
reads each quest document when an operation needs it. It holds quest content
and occurrence marks separately from the space document. Descriptions use
child `LoroText` containers. Full snapshots keep history; shallow snapshots
are deferred.

An update becomes visible to other writers through a disk flush and atomic
rename. A successful write means the update is durable. After a failed write,
the data source reads durable state before the next operation.
Only the app writes full snapshots. Keep update bytes with pending dependencies:
a snapshot alone does not contain those operations.

The CLI is a document writer, not a sync peer. It writes durable updates without
running sessions. The app imports complete update files and publishes the same
domain facts as for app writes and peer imports. This keeps CLI changes eligible
for sync and local reminder processing.

## Spaces

`SpaceRepository` combines shared space metadata from Loro with local SQLite
membership and `item_order`. A space name and `created_at` belong to its space
doc. Membership and display order belong to this device. A space list requires
all included documents; an unavailable document makes the read fail. A separate
local membership list keeps every space available for selection, with its
loading state or error. Show a name only after its document loads. Reads keep
rows whose document is absent.

Built-in space ids are `1`, `2` and `3`. They can be renamed but cannot be
deleted. A new custom space gets a UUID. A peer or backup can create a space
with its existing id. Sync and backup mapping use ids, not display names.
Settings owns the space-management UI. Pair mappings are described in
[`communication.md`](communication.md).

## Moves, copies, and local space deletion

A move to another space changes the quest membership. It keeps the quest id,
its `LoroDoc`, and its occurrence keys. A move does not copy quest content
into a different space document or create a new quest id.

Reminders and Focus history keep the same quest id after a move. Cancel old
notifications before scheduling the destination's eligible reminders. A move
is not a transaction across documents or across Loro and SQLite.

Device settings hold the list of moves that Fini has not completed. When Fini
records a move, it does not change space membership or give a peer access to
the quest.
Fini records approval for a local move before it changes the documents.
After a restart, Fini completes approved local moves. It changes local
references and removes the completed move in one SQLite transaction.
Shared moves remain pending until the device that first shared the quest can
confirm the move. The current implementation does not complete shared moves.

After a move, send future quest content only to peers allowed to read the
destination. A source-space reference does not grant access to that content.
Previously received data remains on the receiving device.

For a list, select one stored copy per quest id in the requested spaces before
applying the other read filters. An empty space filter means all local spaces.
A selected-space view uses its own copy without reading unrelated spaces.
A moved-away deletion record has priority over other copies of its source id
in that scope. Otherwise, prefer a live copy, then the bytewise-smallest
`space_id` for equal deletion state. Read occurrence marks and field history
from that selected copy. Selection keeps the other copies unchanged; it is not
a repair write.

A view shows complete results for its requested spaces. While an included
space loads, show loading rather than an empty or partial list. If an included
space cannot load, show an error with a Start again button. A view of a healthy space remains
usable when another space fails. The all-spaces view requires every included
space. A failed document does not remove its local membership or durable files.

A space delete removes its document and quests on this device only. It stops
local mappings and removes local membership. Other devices keep their copies.
Quests do not move to Personal. An absent space folder is not enough for a
read to remove its local row or mappings. Explicit space deletion owns
these writes. Other I/O errors remain errors.

## Command scope

Quest and reminder commands can carry a top-level `spaceId` for the source
of an existing quest. A selected-space operation reads and changes that
source without requiring unrelated documents. Omitted scope uses all local
spaces and must report an unavailable source as an error. Copy selection
uses the requested scope before other filters.

The source is separate from `input.space_id` in a quest update, which names
the move destination. Manual ranking uses the view scope: one space in a
selected view, all spaces in the all-spaces view. Source information stays
with the native change notification through reminder processing; an ID alone
does not require a new global read after a scoped write.

`space_status` reads local membership without loading every document. It
reports unloaded, loading, ready or failed state and keeps failed entries
selectable. `space_start` starts only the named source again and reports its
actual result. Neither status nor starting again deletes data or invents a name.

## Backups

[`backup.service.rs`](../../src-tauri/src/services/backup.service.rs) owns
portable backup export, archive validation, conflict comparison and import.
A backup is a local ZIP file, not a clone of the live database.

### Archive contents

Current exports use `fini-backup` format 5:

```text
backup.zip
  manifest.json
  fini-backup.sqlite
  spaces/
    <selected-space-id>/
      snapshot.bin
```

Each selected space entry contains native snapshots for its space document
and each included quest document. The quest snapshots include stored quests,
soft-deleted quests, moved-away deletion records, and occurrence marks.
Export fails if a document has unreadable records or pending dependency
updates that its snapshot would omit.

The manifest and archived space rows use metadata from the captured document
snapshot. A concurrent rename cannot make these copies disagree. Space order
comes from the device read; it is not part of the shared document.

The backup carries selected space membership and order, reminders, Focus history
and snoozes. Local rows must refer to quests and reminders in the archive.
Operating-system notification ids are not portable. Settings, device identity,
pairs, channels and sync mappings stay outside the backup. Imported device data
remains local; SpaceSync does not share it.

The manifest identifies the format and selected spaces and counts their stored
records. Counts include deleted quests, moved-away records and repeated ids
across documents. They are archive counts, not UI list counts.

Import also accepts format 3 through a separate historical SQLite reader and
format 4 through the reader for the old space documents. It does not run live
database migrations on an archive. Other versions are rejected.
Validation rejects unsafe or duplicate ZIP entries, missing or undeclared
files, invalid snapshots, and incorrect counts or references. Inspection uses
isolated documents and does not open the live database.

Export publishes the completed archive through a temporary file, disk flush and
rename. This file boundary does not make export a transaction across the live
stores.

### Import and write boundaries

Import validates and compares the archive before changing live data. Built-in
spaces and existing custom ids keep their identity. A missing custom space
needs either creation with its backup id or mapping to an existing local space.
This mapping does not combine local spaces.

Quest and occurrence conflicts have separate local-or-backup choices. Import
uses the same copy selection as reads and takes marks from that selected space.
It keeps moved-away records and rejects restoration of a moved source id.

Import writes values as new document edits through repositories, so imported
changes can sync. It does not replace live documents with archived snapshots.
New spaces and document edits become durable before one final SQLite transaction
for accepted reminders, Focus history and snoozes. There is no archive-wide
transaction or rollback; a later failure can leave earlier durable writes.

Device rows follow accepted quest ids and mapped space ids. Local notification
ids stay local. Import results count choices, not raw archive records: all
incoming spaces count, but moved-away records and their marks do not.

App import preserves accepted future snoozes and schedules their saved fire
times, including when document data stays unchanged. Earlier queued events
cannot cancel those rows. Later normal edits retain their usual cancellation
behavior. Import does not recreate a removed or replaced snooze.

The CLI exports explicit `--space-id` selections or `--all-spaces`. It creates
missing custom spaces with their backup ids and rejects conflicts unless
`--force` selects backup values. Settings provides native document pickers,
space mapping and separate item conflict choices.

## Cutover

New installations create the built-in spaces directly as Loro documents and
store their membership and order in SQLite. Initial documents do not come
from a SQL export. Reopening preserves existing space names and edits;
it does not repeat the initial writes. The startup paths are defined in
[New installations and upgrades](../db.md#new-installations-and-upgrades).

The data migration imports historical synced SQLite rows into space documents.
Device data stays in SQLite. Keep the old synced tables unchanged and unused
for one release; remove them in a separate next-release change. Historical
backups use their own reader. A downgrade after cutover is not supported.

The quest document conversion separates quest content from each old space
document and keeps the old files. It keeps quest IDs, current values,
occurrence keys, and device references. It does not copy native edit history.
If two old spaces contain the same quest ID, startup stops without selecting
one copy or changing the source files. The conversion uses the existing
[migration history](../db.md#changes-to-document-files-only).

Interrupted installation or migration requires a durable ownership record for
that database and migration. New installations retain the original space seed
values in that record, so recovery repeats the same logical initialization.
Exact source and output hashes must still agree before recovery can reuse the
output. Changed source data, changed output or unrelated
folders remain untouched. A failed SQL commit retains the published files and
ownership record instead of deleting a tree another writer could have changed.

This recovery boundary is not a transaction across SQLite and document files.
Directory flush is Unix-only. Checked rename does not provide an atomic
no-replace guarantee against another writer.

Close older app and CLI processes before conversion. The new sync format
requires compatible versions on both devices. The file conversion does not
add a rule for merging legacy edits after the upgrade.
