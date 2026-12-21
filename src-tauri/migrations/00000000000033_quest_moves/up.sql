CREATE TABLE quest_moves (
    quest_id TEXT NOT NULL PRIMARY KEY,
    source_space_id TEXT NOT NULL REFERENCES spaces(id),
    source_number TEXT NOT NULL,
    destination_space_id TEXT NOT NULL REFERENCES spaces(id),
    destination_number TEXT NOT NULL UNIQUE,
    confirmed BOOLEAN NOT NULL DEFAULT 0 CHECK (confirmed IN (0, 1)),
    CHECK (source_space_id <> destination_space_id),
    CHECK (source_number <> destination_number)
);
