-- +goose Up
-- API фиксирует event_id в той же транзакции, что и результат обработки.
CREATE TABLE processed_events (
    event_id uuid PRIMARY KEY,
    dlq jsonb CHECK (dlq IS NULL OR (dlq @> '{"type":"meetings.dlq"}' AND dlq ? 'error')),
    processed_at timestamptz NOT NULL DEFAULT now()
);
GRANT INSERT (event_id, dlq), SELECT ON processed_events TO api;

-- +goose Down
DROP TABLE processed_events;
