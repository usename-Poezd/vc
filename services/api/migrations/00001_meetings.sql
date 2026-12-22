-- +goose Up
-- На томах первого стенда эти объекты уже существуют с той же структурой.
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS meetings (
    meeting_id text PRIMARY KEY CHECK (meeting_id ~ '^[A-Za-z0-9_-]{1,128}$'),
    title text NOT NULL CHECK (char_length(title) BETWEEN 1 AND 256),
    scenario text NOT NULL CHECK (scenario IN ('lecture', 'hr_interview')),
    created_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    ended_at timestamptz,
    duration_ms bigint CHECK (duration_ms >= 0),
    meeting_state text NOT NULL DEFAULT 'scheduled'
        CHECK (meeting_state IN ('scheduled', 'live', 'ended', 'cancelled')),
    recording_state text NOT NULL DEFAULT 'pending'
        CHECK (recording_state IN ('pending', 'recording', 'finalizing', 'recorded', 'processing', 'ready', 'failed')),
    transcription_state text NOT NULL DEFAULT 'pending'
        CHECK (transcription_state IN ('pending', 'processing', 'ready', 'failed')),
    analysis_state text NOT NULL DEFAULT 'pending'
        CHECK (analysis_state IN ('pending', 'processing', 'ready', 'failed_ai')),
    transcript_revision bigint CHECK (transcript_revision >= 1),
    manifest_key text CHECK (manifest_key = 'recordings/' || meeting_id || '/manifest.json'),
    media_key text CHECK (media_key = 'recordings/' || meeting_id || '/recording.webm'),
    CHECK (ended_at >= started_at)
);

CREATE TABLE IF NOT EXISTS transcript_segments (
    meeting_id text REFERENCES meetings ON DELETE CASCADE,
    segment_id text CHECK (segment_id ~ '^[A-Za-z0-9_-]{1,128}$'),
    user_id text NOT NULL CHECK (user_id ~ '^[A-Za-z0-9_-]{1,128}$'),
    display_name text NOT NULL CHECK (char_length(display_name) BETWEEN 1 AND 256),
    start_ms bigint NOT NULL CHECK (start_ms >= 0),
    end_ms bigint NOT NULL CHECK (end_ms >= start_ms),
    body text NOT NULL CHECK (body <> ''),
    PRIMARY KEY (meeting_id, segment_id)
);
CREATE INDEX IF NOT EXISTS transcript_page ON transcript_segments (meeting_id, start_ms, segment_id);
CREATE INDEX IF NOT EXISTS transcript_fts ON transcript_segments USING gin (to_tsvector('russian', body));
CREATE INDEX IF NOT EXISTS transcript_trgm ON transcript_segments USING gin (body gin_trgm_ops);

CREATE TABLE IF NOT EXISTS reports (
    meeting_id text PRIMARY KEY REFERENCES meetings ON DELETE CASCADE,
    revision bigint NOT NULL CHECK (revision >= 1),
    transcript_revision bigint NOT NULL CHECK (transcript_revision >= 1),
    report jsonb NOT NULL CHECK (jsonb_typeof(report) = 'object')
);

GRANT SELECT ON meetings, transcript_segments, reports TO api;
GRANT INSERT (meeting_id, title, scenario),
      UPDATE (started_at, ended_at, duration_ms, meeting_state, recording_state,
              transcription_state, transcript_revision, analysis_state, manifest_key, media_key)
      ON meetings TO api;
GRANT INSERT, UPDATE, DELETE ON transcript_segments TO api;
GRANT INSERT, UPDATE ON reports TO api;

-- +goose Down
DROP TABLE reports, transcript_segments, meetings;
