ALTER TABLE spaces ADD COLUMN native_snapshot BLOB;

CREATE TABLE quest_spaces (
    quest_id TEXT NOT NULL PRIMARY KEY,
    space_id TEXT NOT NULL REFERENCES spaces(id) ON DELETE RESTRICT,
    quest_number TEXT NOT NULL,
    may_move INTEGER NOT NULL DEFAULT 0 CHECK (may_move IN (0, 1)),
    native_snapshot BLOB,
    CONSTRAINT migration_quest_number CHECK (
        quest_number NOT GLOB 'v32/*'
        OR (quest_number = 'v32/' || space_id || '/' || quest_id AND may_move = 0)
    )
);
CREATE INDEX quest_spaces_space ON quest_spaces(space_id);

CREATE TABLE quest_recovery (
    quest_id TEXT NOT NULL PRIMARY KEY,
    data TEXT NOT NULL,
    alarms_stopped INTEGER NOT NULL DEFAULT 0 CHECK (alarms_stopped IN (0, 1))
);

CREATE TRIGGER quest_recovery_no_placement
BEFORE INSERT ON quest_spaces
WHEN EXISTS (SELECT 1 FROM quest_recovery WHERE quest_id = NEW.quest_id)
BEGIN
    SELECT RAISE(ABORT, 'This quest is in local recovery.');
END;

CREATE TRIGGER quest_recovery_no_placement_update
BEFORE UPDATE OF quest_id ON quest_spaces
WHEN EXISTS (SELECT 1 FROM quest_recovery WHERE quest_id = NEW.quest_id)
BEGIN
    SELECT RAISE(ABORT, 'This quest is in local recovery.');
END;
