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
