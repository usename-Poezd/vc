-- +goose Up
ALTER TABLE meeting_participants ADD COLUMN display_name text
    CHECK (char_length(display_name) BETWEEN 1 AND 64);
GRANT INSERT (display_name), UPDATE (display_name) ON meeting_participants TO api;

-- +goose StatementBegin
CREATE FUNCTION notify_lobby_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        PERFORM pg_notify('vks_lobby', 'created:' || NEW.meeting_id);
    ELSIF OLD.meeting_state IS DISTINCT FROM NEW.meeting_state THEN
        PERFORM pg_notify('vks_lobby', 'state:' || NEW.meeting_id);
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER meetings_lobby_change
    AFTER INSERT OR UPDATE OF meeting_state ON meetings
    FOR EACH ROW EXECUTE FUNCTION notify_lobby_change();

-- +goose Down
DROP TRIGGER meetings_lobby_change ON meetings;
DROP FUNCTION notify_lobby_change();
ALTER TABLE meeting_participants DROP COLUMN display_name;
