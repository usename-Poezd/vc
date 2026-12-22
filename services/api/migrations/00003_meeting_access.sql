-- +goose Up
-- Existing rows remain ownerless and inaccessible until ownership is assigned
-- explicitly by an administrator. Never infer ownership from a new request.
ALTER TABLE meetings ADD COLUMN owner_user_id text
    CHECK (owner_user_id ~ '^[A-Za-z0-9_-]{1,128}$');

CREATE INDEX meetings_owner_page
    ON meetings (owner_user_id, created_at DESC, meeting_id DESC)
    WHERE owner_user_id IS NOT NULL;

CREATE TABLE meeting_participants (
    meeting_id text NOT NULL REFERENCES meetings ON DELETE CASCADE,
    user_id text NOT NULL CHECK (user_id ~ '^[A-Za-z0-9_-]{1,128}$'),
    can_publish boolean NOT NULL DEFAULT false,
    hand_raised boolean NOT NULL DEFAULT false,
    PRIMARY KEY (meeting_id, user_id)
);

-- Owners are immutable to the runtime role. Participant rows are created only
-- after a successful Join; an invitation alone is not a speaking permission.
GRANT INSERT (owner_user_id) ON meetings TO api;
GRANT SELECT, INSERT (meeting_id, user_id), UPDATE (can_publish, hand_raised)
    ON meeting_participants TO api;

-- +goose Down
DROP TABLE meeting_participants;
DROP INDEX meetings_owner_page;
ALTER TABLE meetings DROP COLUMN owner_user_id;
