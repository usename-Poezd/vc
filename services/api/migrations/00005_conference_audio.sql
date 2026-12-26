-- +goose Up
-- Legacy meetings retain webinar moderation independently of scenario.
ALTER TABLE meetings ADD COLUMN mode text NOT NULL DEFAULT 'webinar'
    CHECK (mode IN ('conference', 'webinar'));

-- NULL means no successful join since this migration. Never infer a node from
-- the current route: the user may still be connected to an older assignment.
ALTER TABLE meeting_participants ADD COLUMN last_joined_node_id text
    CHECK (last_joined_node_id ~ '^[A-Za-z0-9_-]{1,128}$');

GRANT INSERT (mode) ON meetings TO api;
GRANT INSERT (last_joined_node_id), UPDATE (last_joined_node_id)
    ON meeting_participants TO api;

-- +goose Down
ALTER TABLE meeting_participants DROP COLUMN last_joined_node_id;
ALTER TABLE meetings DROP COLUMN mode;
