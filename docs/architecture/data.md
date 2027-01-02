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

- Loro holds space metadata and quest content. Each quest has its own `LoroDoc`,
  which also holds its occurrence marks. SQLite owns current quest placement.
  Old space documents can contain quest references, but those references do not
  control placement. SQLite also holds space order, reminders, snoozes, Focus
  history, settings, pairs, channels and mappings.
- Upgrade the previous quest format in place. Keep current quest data and
  references. The previous native edit history does not have to transfer.
  Keep the source files as described in [Cutover](#cutover).
- Repositories own writes that change documents and local rows. A repository
  can commit native snapshots and local rows in one SQLite transaction. A read
  that needs both uses the same SQLite read transaction.
- Reads keep device rows when the loaded documents do not contain their quest.
  Another process can have written data that this cache has not read yet.
  Explicit deletion and purge own cleanup; reads do not repair storage.

A soft-deleted quest keeps its placement and occurrence marks until purge.
Cancel notifications for a deleted or absent quest. Keep local rows for a
stored quest unless the operation that owns those rows removes them.
Unavailable document data is not proof that a quest was deleted. Keep local
rows and existing timers when a failed read prevents complete selection.
Cancel notifications only when a complete read shows that the quest is deleted,
absent, or not eligible.

## Per-document storage

```text
<data dir>/
  fini.db                         local rows, quest placement, native snapshots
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

Read native files only when the SQLite snapshot column is null. After a write
stores a snapshot there, that snapshot is the current document. Such a write
does not change the old files. A failed SQLite commit does not publish the new
snapshot. Where a write still uses files, a disk flush and rename publish the
file; a SQLite rollback cannot undo that file write.

The CLI uses the same repositories to write documents. It does not run sync
sessions. CLI changes are part of the current state that SpaceSync compares.

## Spaces

`SpaceRepository` combines shared space metadata from Loro with SQLite
placement and `item_order`. A space name and `created_at` belong to its space
document. Placement and display order belong to this device. A space list requires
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

A move changes the quest's one placement row. It keeps the Focus history
entries and changes their space ID in the same SQLite write transaction.
The move keeps the quest ID, quest document bytes, occurrence keys, and
reminders. It does not write to the source or destination document. A copy
gets a different ID.

The move checks the source, destination, and move permission inside one SQLite
write transaction. It commits there or returns an error. There is no queue,
saved approval, or replay at startup for new moves.

Only an eligible new local quest can move. An active mapping on either space
prevents the move. Once a quest is offered in a vector or update, it cannot
move, even if the send fails or the mapping later ends. Migrated or imported
quests cannot move. Shared moves are refused until authority and destination
access can be confirmed in the same operation.

After a move, send future quest content only to peers allowed to read the
destination. A source-space reference does not grant access to that content.
Previously received data remains on the receiving device.

Lists select quests by their placement in the requested spaces before applying
other filters. An empty space filter means all local spaces. A selected-space
view does not read unrelated spaces. A historical `moved_to` record stays
deleted. Startup can repair its old local references; it does not replay a move.

A view shows complete results for its requested spaces. While an included
space loads, show loading rather than an empty or partial list. If an included
space cannot load, show an error with a Start again button. A view of a healthy space remains
usable when another space fails. The all-spaces view requires every included
space. A failed document does not remove its local membership or durable files.

Deleting a custom space removes its placements and related local rows, ends
its active mappings, and removes the space row in one SQLite transaction.
Fini removes native space files after commit. A file cleanup error does not
undo the committed deletion. Other devices keep their copies. Quests do not
move to Personal. A read does not remove a row or mapping if files are absent.

## Command scope

Quest and reminder commands can carry a top-level `spaceId` for the source
of an existing quest. A selected-space operation reads and changes that
source without requiring unrelated documents. Omitted scope uses all local
spaces and must report an unavailable source as an error. Quest selection uses
placement and the requested scope before other filters.

The source is separate from `input.space_id` in a quest update, which names
the move destination. Submit a move separately from a content edit or rank
change. Manual ranking uses the view scope: one space in a selected view,
all spaces in the all-spaces view. Source information stays
with the native change notification through reminder processing; an ID alone
does not require a new global read after a scoped write.

`space_status` reads local membership without loading every document. It
reports unloaded, loading, ready or failed state and keeps failed entries
selectable. `space_start` starts only the named source again and reports its
actual result. Neither status nor starting again deletes data or invents a name.

## Peer updates

SpaceSync uses typed version 4 vectors and update payloads. Network sync
sessions use `fini/sync/12`. Both data types carry the space ID, current space
metadata, and removal marks. Each quest
entry carries its ID, quest number, and either a version vector or native
snapshot. SQLite placement selects the entries. The payload does not include
the old space document, its membership references, or its history. Older
session or payload formats are not compatible.

Before sending a vector or update, Fini checks current state and peer access.
The receiver checks the active mapping, channel, and pinned peer key again in
the SQLite write transaction. It checks quest IDs, quest numbers, and current
placement. An accepted update commits its snapshots, placements, metadata,
and removal changes together. Comparing current state needs no move replay.

For a quest number from migration 33, a mapped peer can still send a copy
from the old space. Fini ignores that copy only if the saved space files
show it was deleted there and kept in the quest's current space. It does
not send the kept quest to the old space or add a removal mark for the copy.
Other valid quest updates, removals, and space metadata can still apply.
Without those saved records, the normal placement check still applies.

A receiver accepts a removal only if it has a share record for that quest ID,
space ID, and quest number. An unseen removal creates neither a share record
nor a removal mark. It does not block unrelated quest edits in the payload.
A receiver that has stored a removal mark does not restore the quest from an
older snapshot.

If a receiver first ignores a removal and then accepts an older snapshot, the
quest can appear until the next successful comparison with a peer that still
has the removal mark. That comparison can send the mark again. A receiver
that never accepts the quest need not store the mark or have an identical
vector. This is a limit of the current design, not an approved user experience.

## Backups

[`backup.service.rs`](../../src-tauri/src/services/backup.service.rs) owns
portable backup export, archive validation, conflict comparison and import.
A backup is a local ZIP file, not a clone of the live database.

### Archive contents

Current exports use `fini-backup` format 6:

```text
backup.zip
  manifest.json
  fini-backup.sqlite
  spaces/
    <selected-space-id>/
      snapshot.bin
```

Each selected space entry contains current space metadata and native snapshots
for the quests placed there. The quest snapshots include soft-deleted quests,
historical moved-away records, and occurrence marks.
Export fails if a document has unreadable records or pending dependency
updates that its snapshot would omit.

One SQLite read supplies placement, snapshots, and local rows. The manifest
and archived space rows use the captured metadata. Space order comes from the
device read; it is not part of the shared document.

The backup carries selected space membership and order, reminders, Focus history
and snoozes. Local rows must refer to quests and reminders in the archive.
Focus history also keeps its space ID. Export includes a Focus history row
only if its space is selected.
Operating-system notification ids are not portable. Settings, device identity,
pairs, channels and sync mappings stay outside the backup. Imported device data
remains local; SpaceSync does not share it.

The manifest identifies the format and selected spaces and counts their stored
records. Counts include deleted quests and moved-away records. They are archive
counts, not UI list counts. A version 6 archive cannot repeat a quest ID.

Import also accepts formats 3, 4, and 5 through the earlier readers. It does
not run live database migrations on an archive. Other versions are rejected.
If an older archive has the same quest ID in two spaces, import requires one
live record, valid deletion times on the other records, and no quest move
record that uses the ID. The quest values and occurrence marks must agree.
Import does not change the archive.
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
keeps moved-away records and rejects restoration of a moved source ID.
When a mapped quest has no local record, the comparison and import both
reject its ID if the quest document conversion made that ID unavailable.
The CLI option `--force` does not override this check.

Import writes values as new document edits through repositories, so imported
changes can sync. It does not replace live documents with archived snapshots.
New spaces, document edits, reminders, Focus history and snoozes become durable
in one SQLite transaction. A failed transaction leaves them unchanged.
A quest kept in a different space does not receive occurrence marks from the
archive.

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
If old spaces contain the same quest ID, use its only live record when the
other records have valid deletion times. The old backup writer could update
the current space and set a deletion time in the old space without making
their values or marks the same. The conversion keeps the old space files
unchanged and uses only the live space's values and marks in current storage.
A quest move record for that ID prevents selection. If exactly two live
records have the same ID and no move uses it, the conversion keeps both.
It gives each quest a new ID and puts it in a new space with no sync mappings.
There is one new space for each source space with these quests. Each quest
keeps the values and occurrence marks from its source space. The old ID
becomes unavailable, and the conversion does not assign its device references
to either new quest. If neither rule can resolve the records, the conversion
stops before changing source data. The conversion uses the existing
[migration history](../db.md#migration-33).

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
