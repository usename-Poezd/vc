-- +goose Up
LOCK TABLE meetings, meeting_participants IN ACCESS EXCLUSIVE MODE;
-- +goose StatementBegin
DO $$ BEGIN
 IF EXISTS (SELECT 1 FROM meetings WHERE meeting_state='live') THEN
  RAISE EXCEPTION 'media resource cutover requires active meetings to be drained';
 END IF;
END $$;
-- +goose StatementEnd
ALTER TABLE meetings ADD COLUMN root_node_id text CHECK (root_node_id ~ '^[A-Za-z0-9_-]{1,128}$');
UPDATE meetings SET root_node_id=recording_node_id;
GRANT SELECT (root_node_id), UPDATE (root_node_id) ON meetings TO api;
ALTER TABLE meeting_participants DROP COLUMN generation;

-- Candidates do not change a user's current transport. Only the first signaling
-- upgrade makes a candidate current, serialized by the meeting row lock.
CREATE TABLE meeting_media_sessions (
 session_id text PRIMARY KEY CHECK (session_id ~ '^[A-Za-z0-9_-]{1,128}$'),
 meeting_id text NOT NULL REFERENCES meetings ON DELETE CASCADE,
 user_id text NOT NULL CHECK (user_id ~ '^[A-Za-z0-9_-]{1,128}$'),
 node_id text NOT NULL CHECK (node_id ~ '^[A-Za-z0-9_-]{1,128}$'),
 root_id text NOT NULL CHECK (root_id ~ '^[A-Za-z0-9_-]{1,128}$'),
 root_started_at double precision NOT NULL CHECK (root_started_at>0 AND root_started_at<'Infinity'::double precision),
 bridge_session text NOT NULL DEFAULT '',
 is_host boolean NOT NULL,
 display_name text NOT NULL DEFAULT '',
 default_microphone boolean NOT NULL,
 default_camera boolean NOT NULL,
 default_screen boolean NOT NULL,
 expires_at timestamptz NOT NULL,
 status text NOT NULL DEFAULT 'candidate' CHECK (status IN ('candidate','switching','current','revoked')),
 sid text NOT NULL DEFAULT '',
 recovery_until timestamptz,
 attempt_id text,
 attempt_until timestamptz,
 pending_token_until timestamptz,
 reconciled_at timestamptz NOT NULL DEFAULT statement_timestamp(),
 created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
 UNIQUE (meeting_id,user_id,session_id)
);
CREATE INDEX meeting_media_sessions_pending ON meeting_media_sessions(meeting_id) WHERE status IN ('switching','current');
CREATE INDEX meeting_media_sessions_reconcile ON meeting_media_sessions(attempt_until,recovery_until) WHERE status <> 'candidate';
CREATE TABLE meeting_media_assignments (
 meeting_id text NOT NULL REFERENCES meetings ON DELETE CASCADE,
 user_id text NOT NULL,
 session_id text NOT NULL,
 previous_session_id text,
 PRIMARY KEY(meeting_id,user_id),
 FOREIGN KEY(meeting_id,user_id,session_id) REFERENCES meeting_media_sessions(meeting_id,user_id,session_id)
);
GRANT SELECT,INSERT,UPDATE,DELETE ON meeting_media_sessions,meeting_media_assignments TO api;

-- +goose Down
DROP TABLE meeting_media_assignments;
DROP TABLE meeting_media_sessions;
ALTER TABLE meeting_participants ADD COLUMN generation bigint NOT NULL DEFAULT 1 CHECK(generation>=1);
GRANT INSERT(generation),UPDATE(generation) ON meeting_participants TO api;
ALTER TABLE meetings DROP COLUMN root_node_id;
