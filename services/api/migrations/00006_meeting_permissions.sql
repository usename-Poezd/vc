-- +goose Up
-- Coordinated v2 cutover only: stop new joins, drain the old stack (including
-- Recorder PubAck recovery), then stop writers. Back up PostgreSQL and spool
-- and retain the JetStream boundary before applying this migration. Old spool,
-- RustFS objects, events, DLQ history and completed recording journals remain
-- immutable v1 archives; never replay or republish them through the v2 stack.
LOCK TABLE meetings, meeting_participants, reports IN ACCESS EXCLUSIVE MODE;

-- +goose StatementBegin
DO $$
DECLARE
    projection jsonb;
    field text;
    element jsonb;
BEGIN
    IF EXISTS (SELECT 1 FROM meetings WHERE meeting_state = 'live'
        OR (recording_id IS NOT NULL AND recording_state IN ('pending', 'recording', 'finalizing'))) THEN
        RAISE EXCEPTION 'v2 cutover requires all live meetings and unfinished recordings to be drained by the old stack';
    END IF;

    -- Recognize the two documented v1 envelopes, or a v2 projection retained
    -- across a shape-only Down/Up. Missing legacy arrays project to [];
    -- explicit nulls, non-arrays and unknown forms must not be discarded.
    IF EXISTS (
        SELECT 1 FROM reports
        WHERE NOT (report ? 'version') AND (
            NOT (report ?& ARRAY['meeting_id', 'scenario', 'revision', 'transcript_revision', 'content'])
            OR report - ARRAY['meeting_id', 'scenario', 'revision', 'transcript_revision', 'content'] <> '{}'::jsonb
            OR jsonb_typeof(report->'meeting_id') IS DISTINCT FROM 'string'
            OR jsonb_typeof(report->'revision') IS DISTINCT FROM 'number'
            OR jsonb_typeof(report->'transcript_revision') IS DISTINCT FROM 'number'
            OR jsonb_typeof(report->'content') IS DISTINCT FROM 'object'
            OR (report->>'scenario') IS NULL
            OR report->>'scenario' NOT IN ('lecture', 'hr_interview')
            OR (report->>'scenario' = 'lecture'
                AND (report->'content') - ARRAY['topics', 'glossary', 'homework', 'questions'] <> '{}'::jsonb)
            OR (report->>'scenario' = 'hr_interview'
                AND (report->'content') - ARRAY['competencies', 'hard_skills', 'soft_skills', 'risks', 'candidate_quotes'] <> '{}'::jsonb)
        )
    ) THEN
        RAISE EXCEPTION 'unknown legacy report projection; preserve and inspect the backup before v2 cutover';
    END IF;

    IF EXISTS (
        SELECT 1 FROM reports
        WHERE report ? 'version' AND (
            report->'version' IS DISTINCT FROM '2'::jsonb
            OR NOT (report ?& ARRAY['version', 'meeting_id', 'revision', 'transcript_revision', 'content'])
            OR report - ARRAY['version', 'meeting_id', 'revision', 'transcript_revision', 'content'] <> '{}'::jsonb
            OR report->'meeting_id' IS DISTINCT FROM to_jsonb(meeting_id)
            OR report->'revision' IS DISTINCT FROM to_jsonb(revision)
            OR report->'transcript_revision' IS DISTINCT FROM to_jsonb(transcript_revision)
            OR jsonb_typeof(report->'content') IS DISTINCT FROM 'object'
            OR NOT (report->'content' ?& ARRAY['topics', 'questions', 'quotes'])
            OR (report->'content') - ARRAY['topics', 'questions', 'quotes'] <> '{}'::jsonb
        )
    ) THEN
        RAISE EXCEPTION 'unknown retained report projection; v2 cutover refused';
    END IF;

    IF EXISTS (
        SELECT 1 FROM reports r CROSS JOIN LATERAL jsonb_each(r.report->'content') AS item(key, value)
        WHERE jsonb_typeof(item.value) <> 'array'
    ) THEN
        RAISE EXCEPTION 'legacy report fields must be arrays; v2 cutover refused';
    END IF;

    -- Validate every element retained by the v2 projection, including reports
    -- already converted before a shape-only Down. Unknown shapes stay archived.
    FOR projection IN SELECT report FROM reports LOOP
        FOREACH field IN ARRAY ARRAY['topics', 'questions', 'candidate_quotes', 'quotes'] LOOP
            FOR element IN SELECT value FROM jsonb_array_elements(
                COALESCE(projection->'content'->field, '[]'::jsonb)
            ) LOOP
                IF jsonb_typeof(element) IS DISTINCT FROM 'object' THEN
                    RAISE EXCEPTION 'invalid report % element; v2 cutover refused', field;
                END IF;
                IF field = 'topics' THEN
                    IF NOT (element ?& ARRAY['title', 'summary', 'start_ms', 'end_ms'])
                        OR element - ARRAY['title', 'summary', 'start_ms', 'end_ms'] <> '{}'::jsonb
                        OR jsonb_typeof(element->'title') IS DISTINCT FROM 'string'
                        OR char_length(element->>'title') < 1
                        OR jsonb_typeof(element->'summary') IS DISTINCT FROM 'string'
                        OR char_length(element->>'summary') < 1 THEN
                        RAISE EXCEPTION 'invalid report topic; v2 cutover refused';
                    END IF;
                ELSE
                    IF NOT (element ?& ARRAY['user_id', 'start_ms', 'end_ms', 'text'])
                        OR element - ARRAY['user_id', 'start_ms', 'end_ms', 'text'] <> '{}'::jsonb
                        OR jsonb_typeof(element->'user_id') IS DISTINCT FROM 'string'
                        OR (element->>'user_id') !~ '^[A-Za-z0-9_-]{1,128}$'
                        OR jsonb_typeof(element->'text') IS DISTINCT FROM 'string'
                        OR char_length(element->>'text') < 1 THEN
                        RAISE EXCEPTION 'invalid report quote; v2 cutover refused';
                    END IF;
                END IF;
                IF jsonb_typeof(element->'start_ms') IS DISTINCT FROM 'number'
                    OR jsonb_typeof(element->'end_ms') IS DISTINCT FROM 'number' THEN
                    RAISE EXCEPTION 'invalid report timestamps; v2 cutover refused';
                END IF;
                IF (element->>'start_ms')::numeric < 0
                    OR (element->>'end_ms')::numeric < (element->>'start_ms')::numeric
                    OR trunc((element->>'start_ms')::numeric) <> (element->>'start_ms')::numeric
                    OR trunc((element->>'end_ms')::numeric) <> (element->>'end_ms')::numeric THEN
                    RAISE EXCEPTION 'invalid report timestamps; v2 cutover refused';
                END IF;
            END LOOP;
        END LOOP;
    END LOOP;
END
$$;
-- +goose StatementEnd

-- Convert only the SQL projection. Original v1 artifacts remain in the backup
-- and RustFS; no events are emitted on behalf of archived meetings.
UPDATE reports SET report = jsonb_build_object(
    'version', 2,
    'meeting_id', meeting_id,
    'revision', revision,
    'transcript_revision', transcript_revision,
    'content', jsonb_build_object(
        'topics', COALESCE(report->'content'->'topics', '[]'::jsonb),
        'questions', COALESCE(report->'content'->'questions', '[]'::jsonb),
        'quotes', COALESCE(report->'content'->'candidate_quotes', '[]'::jsonb)
    )
) WHERE NOT (report ? 'version');

ALTER TABLE meetings
    ADD COLUMN default_microphone boolean NOT NULL DEFAULT false,
    ADD COLUMN default_camera boolean NOT NULL DEFAULT false,
    ADD COLUMN default_screen boolean NOT NULL DEFAULT false,
    DROP COLUMN mode,
    DROP COLUMN scenario;

-- Old speaking approval is not permission for any capture source. Old node
-- assignments and raised hands cannot establish a v2 participant session.
UPDATE meeting_participants SET last_joined_node_id = NULL, hand_raised = false;
ALTER TABLE meeting_participants
    DROP COLUMN can_publish,
    ADD COLUMN microphone boolean,
    ADD COLUMN camera boolean,
    ADD COLUMN screen boolean,
    ADD COLUMN join_id text CHECK (join_id ~ '^[A-Za-z0-9_-]{1,128}$'),
    ADD COLUMN participant_sid text CHECK (participant_sid ~ '^PA_[A-Za-z0-9]{1,125}$'),
    ADD COLUMN last_seen_at timestamptz,
    ADD COLUMN permission_revision bigint NOT NULL DEFAULT 1 CHECK (permission_revision >= 1),
    ADD COLUMN applied_revision bigint NOT NULL DEFAULT 0,
    ADD CONSTRAINT meeting_participants_applied_revision CHECK (
        applied_revision >= 0 AND applied_revision <= permission_revision
    );

GRANT INSERT (default_microphone, default_camera, default_screen) ON meetings TO api;
GRANT INSERT (join_id, microphone, camera, screen),
    UPDATE (join_id, microphone, camera, screen, participant_sid, last_seen_at,
            permission_revision, applied_revision)
    ON meeting_participants TO api;

-- +goose Down
-- This restores the v1 table shape, not original classifications, approval or
-- report contents. Restore the pre-cutover backup to recover those values.
ALTER TABLE meetings
    ADD COLUMN scenario text NOT NULL DEFAULT 'lecture' CHECK (scenario IN ('lecture', 'hr_interview')),
    ADD COLUMN mode text NOT NULL DEFAULT 'webinar' CHECK (mode IN ('conference', 'webinar')),
    DROP COLUMN default_microphone,
    DROP COLUMN default_camera,
    DROP COLUMN default_screen;
ALTER TABLE meetings ALTER COLUMN scenario DROP DEFAULT;

ALTER TABLE meeting_participants
    ADD COLUMN can_publish boolean NOT NULL DEFAULT false,
    DROP CONSTRAINT meeting_participants_applied_revision,
    DROP COLUMN microphone,
    DROP COLUMN camera,
    DROP COLUMN screen,
    DROP COLUMN join_id,
    DROP COLUMN participant_sid,
    DROP COLUMN last_seen_at,
    DROP COLUMN permission_revision,
    DROP COLUMN applied_revision;

GRANT INSERT (scenario, mode) ON meetings TO api;
GRANT UPDATE (can_publish) ON meeting_participants TO api;
