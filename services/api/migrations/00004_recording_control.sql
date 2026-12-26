-- +goose Up
-- Только новый start назначает операцию и Origin; старые live/ended не записываем.
ALTER TABLE meetings
    ADD COLUMN recording_id uuid,
    ADD COLUMN recording_node_id text,
    ADD COLUMN recording_observed_at timestamptz,
    ADD CONSTRAINT meetings_recording_binding CHECK (
        (recording_id IS NULL AND recording_node_id IS NULL AND recording_observed_at IS NULL)
        OR (recording_id IS NOT NULL AND recording_node_id IS NOT NULL
            AND recording_node_id ~ '^[A-Za-z0-9_-]{1,128}$' AND started_at IS NOT NULL)
    );

CREATE UNIQUE INDEX meetings_recording_id ON meetings (recording_id)
    WHERE recording_id IS NOT NULL;
CREATE INDEX meetings_recording_desired ON meetings (meeting_id)
    WHERE recording_id IS NOT NULL AND meeting_state IN ('live', 'ended')
        AND recording_state IN ('pending', 'recording', 'finalizing');

GRANT UPDATE (recording_id, recording_node_id, recording_observed_at) ON meetings TO api;

-- +goose Down
DROP INDEX meetings_recording_desired;
DROP INDEX meetings_recording_id;
ALTER TABLE meetings DROP CONSTRAINT meetings_recording_binding,
    DROP COLUMN recording_observed_at, DROP COLUMN recording_node_id, DROP COLUMN recording_id;
