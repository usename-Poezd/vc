-- +goose Up
ALTER TABLE meetings
    ADD COLUMN owner_kind text NOT NULL DEFAULT ''
        CHECK (owner_kind IN ('', 'account', 'anonymous')),
    ADD COLUMN entry_version bigint NOT NULL DEFAULT 0,
    ADD COLUMN join_until timestamptz,
    ADD CONSTRAINT meetings_typed_owner CHECK (
        owner_kind = '' OR (owner_user_id IS NOT NULL AND owner_user_id <> '')
    );

-- A previous admission permits occupancy checks, but does not imply presence.
UPDATE meetings m SET entry_version = 1
    WHERE meeting_state = 'live' AND EXISTS (
        SELECT 1 FROM meeting_participants p WHERE p.meeting_id = m.meeting_id
    );

CREATE INDEX meetings_live ON meetings (meeting_id) WHERE meeting_state = 'live';
CREATE INDEX meetings_anonymous_scheduled ON meetings (created_at)
    WHERE owner_kind = 'anonymous' AND meeting_state = 'scheduled';
GRANT INSERT (owner_kind), UPDATE (entry_version, join_until) ON meetings TO api;

CREATE TABLE accounts (
    user_id text PRIMARY KEY CHECK (user_id ~ '^[A-Za-z0-9_-]{1,128}$'),
    email text UNIQUE NOT NULL CHECK (char_length(email) BETWEEN 3 AND 254),
    display_name text NOT NULL CHECK (char_length(display_name) BETWEEN 1 AND 64),
    password_salt bytea NOT NULL CHECK (octet_length(password_salt) = 16),
    password_hash bytea NOT NULL CHECK (octet_length(password_hash) = 32)
);
GRANT SELECT, INSERT ON accounts TO api;

CREATE TABLE web_sessions (
    session_id text PRIMARY KEY CHECK (session_id ~ '^[A-Za-z0-9_-]{1,128}$'),
    secret_hash bytea UNIQUE NOT NULL CHECK (octet_length(secret_hash) = 32),
    account_id text REFERENCES accounts(user_id) ON DELETE CASCADE,
    meeting_id text UNIQUE REFERENCES meetings(meeting_id) ON DELETE CASCADE,
    display_name text,
    expires_at timestamptz NOT NULL,
    CHECK (
        (account_id IS NOT NULL AND meeting_id IS NULL AND display_name IS NULL)
        OR (account_id IS NULL AND meeting_id IS NULL AND display_name IS NULL)
        OR (account_id IS NULL AND meeting_id IS NOT NULL AND display_name IS NOT NULL
            AND char_length(display_name) BETWEEN 1 AND 64)
    )
);
CREATE INDEX web_sessions_expiry ON web_sessions (expires_at);
GRANT SELECT, INSERT, DELETE, UPDATE (meeting_id, display_name, expires_at) ON web_sessions TO api;

CREATE TABLE web_limits (
    bucket text,
    subject bytea,
    window_start timestamptz,
    used integer NOT NULL CHECK (used > 0),
    PRIMARY KEY (bucket, subject, window_start)
);
CREATE INDEX web_limits_window ON web_limits (window_start);
GRANT SELECT, INSERT, UPDATE (used), DELETE ON web_limits TO api;

-- +goose Down
LOCK TABLE accounts, meetings IN ACCESS EXCLUSIVE MODE;
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM accounts)
        OR EXISTS (SELECT 1 FROM meetings WHERE owner_kind <> '') THEN
        RAISE EXCEPTION 'meeting accounts rollback requires a pre-cutover database';
    END IF;
END
$$;
-- +goose StatementEnd

DROP TABLE web_limits;
DROP TABLE web_sessions;
DROP TABLE accounts;
DROP INDEX meetings_anonymous_scheduled;
DROP INDEX meetings_live;
ALTER TABLE meetings
    DROP CONSTRAINT meetings_typed_owner,
    DROP COLUMN join_until,
    DROP COLUMN entry_version,
    DROP COLUMN owner_kind;
