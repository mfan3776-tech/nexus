-- +goose Up
-- New writers store a versioned envelope. '{}' keeps legacy runs on the Go fallback path.
ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS execution_snapshot_json TEXT NOT NULL DEFAULT '{}';
ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS revision BIGINT NOT NULL DEFAULT 1;
ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS last_event_sequence BIGINT NOT NULL DEFAULT 0;

ALTER TABLE workflow_events ADD COLUMN IF NOT EXISTS event_sequence BIGINT NOT NULL DEFAULT 0;
ALTER TABLE workflow_events ADD COLUMN IF NOT EXISTS run_revision BIGINT NOT NULL DEFAULT 1;

WITH ranked_events AS (
    SELECT
        event_id,
        ROW_NUMBER() OVER (
            PARTITION BY run_id
            ORDER BY created_at ASC, event_id ASC
        ) AS event_sequence
    FROM workflow_events
)
UPDATE workflow_events AS target
SET
    event_sequence = ranked_events.event_sequence,
    run_revision = ranked_events.event_sequence
FROM ranked_events
WHERE ranked_events.event_id = target.event_id;

WITH run_watermarks AS (
    SELECT
        run_id,
        MAX(event_sequence) AS last_event_sequence
    FROM workflow_events
    GROUP BY run_id
)
UPDATE workflow_runs AS target
SET
    last_event_sequence = run_watermarks.last_event_sequence,
    revision = GREATEST(1, run_watermarks.last_event_sequence)
FROM run_watermarks
WHERE run_watermarks.run_id = target.run_id;

CREATE UNIQUE INDEX IF NOT EXISTS idx_workflow_events_run_sequence
    ON workflow_events (run_id, event_sequence);
CREATE INDEX IF NOT EXISTS idx_workflow_runs_resumable
    ON workflow_runs (status, updated_at, run_id);

-- +goose Down
DROP INDEX IF EXISTS idx_workflow_runs_resumable;
DROP INDEX IF EXISTS idx_workflow_events_run_sequence;

ALTER TABLE workflow_events DROP COLUMN IF EXISTS run_revision;
ALTER TABLE workflow_events DROP COLUMN IF EXISTS event_sequence;

ALTER TABLE workflow_runs DROP COLUMN IF EXISTS last_event_sequence;
ALTER TABLE workflow_runs DROP COLUMN IF EXISTS revision;
ALTER TABLE workflow_runs DROP COLUMN IF EXISTS execution_snapshot_json;
