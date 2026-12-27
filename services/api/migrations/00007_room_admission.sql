-- +goose Up
-- Drain active meetings before deploying the SFU-authoritative control protocol.
LOCK TABLE meetings, meeting_participants IN ACCESS EXCLUSIVE MODE;
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM meetings WHERE meeting_state = 'live') THEN
        RAISE EXCEPTION 'room admission cutover requires active meetings to be drained';
    END IF;
END
$$;
-- +goose StatementEnd

-- Only the last manual admission survives in SQL. Permissions, presence and
-- hands belong to the actual Origin room and must not survive its deletion.
ALTER TABLE meeting_participants
    DROP COLUMN hand_raised,
    DROP COLUMN microphone,
    DROP COLUMN camera,
    DROP COLUMN screen,
    DROP COLUMN participant_sid,
    DROP COLUMN last_seen_at,
    DROP COLUMN permission_revision,
    DROP COLUMN applied_revision,
    ADD COLUMN generation bigint NOT NULL DEFAULT 1 CHECK (generation >= 1),
    ADD COLUMN is_host boolean NOT NULL DEFAULT false;

GRANT INSERT (generation, is_host), UPDATE (generation, is_host)
    ON meeting_participants TO api;

-- Lifecycle registrations are not a room-state checkpoint. They retain only
-- delivery destinations, including nodes superseded by a later manual join.
-- End arms these rows in the same transaction as the meeting state change;
-- successful idempotent deliveries delete them. No historical meeting scan.
CREATE TABLE meeting_lifecycle_deliveries (
    meeting_id text NOT NULL REFERENCES meetings ON DELETE CASCADE,
    node_id text NOT NULL CHECK (node_id ~ '^[A-Za-z0-9_-]{1,128}$'),
    pending boolean NOT NULL DEFAULT false,
    next_attempt_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (meeting_id, node_id)
);
CREATE INDEX meeting_lifecycle_pending ON meeting_lifecycle_deliveries (next_attempt_at)
    WHERE pending;
GRANT SELECT, INSERT, UPDATE, DELETE ON meeting_lifecycle_deliveries TO api;

-- +goose Down
DROP TABLE meeting_lifecycle_deliveries;
-- This restores the old shape, not ephemeral control state.
ALTER TABLE meeting_participants
    DROP COLUMN generation,
    DROP COLUMN is_host,
    ADD COLUMN hand_raised boolean NOT NULL DEFAULT false,
    ADD COLUMN microphone boolean,
    ADD COLUMN camera boolean,
    ADD COLUMN screen boolean,
    ADD COLUMN participant_sid text CHECK (participant_sid ~ '^PA_[A-Za-z0-9]{1,125}$'),
    ADD COLUMN last_seen_at timestamptz,
    ADD COLUMN permission_revision bigint NOT NULL DEFAULT 1 CHECK (permission_revision >= 1),
    ADD COLUMN applied_revision bigint NOT NULL DEFAULT 0,
    ADD CONSTRAINT meeting_participants_applied_revision CHECK (
        applied_revision >= 0 AND applied_revision <= permission_revision
    );
GRANT INSERT (microphone, camera, screen),
    UPDATE (hand_raised, microphone, camera, screen, participant_sid, last_seen_at,
            permission_revision, applied_revision)
    ON meeting_participants TO api;
