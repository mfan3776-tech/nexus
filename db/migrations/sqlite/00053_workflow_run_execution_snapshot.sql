-- +goose Up
-- New writers store a versioned envelope. '{}' keeps legacy runs on the Go fallback path.
ALTER TABLE workflow_runs ADD COLUMN execution_snapshot_json TEXT NOT NULL DEFAULT '{}';
ALTER TABLE workflow_runs ADD COLUMN revision INTEGER NOT NULL DEFAULT 1;
ALTER TABLE workflow_runs ADD COLUMN last_event_sequence INTEGER NOT NULL DEFAULT 0;

ALTER TABLE workflow_events ADD COLUMN event_sequence INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workflow_events ADD COLUMN run_revision INTEGER NOT NULL DEFAULT 1;

WITH ranked_events AS (
    SELECT
        event_id,
        ROW_NUMBER() OVER (
            PARTITION BY run_id
            ORDER BY created_at ASC, event_id ASC
        ) AS event_sequence
    FROM workflow_events
)
UPDATE workflow_events
SET
    event_sequence = (
        SELECT ranked_events.event_sequence
        FROM ranked_events
        WHERE ranked_events.event_id = workflow_events.event_id
    ),
    run_revision = (
        SELECT ranked_events.event_sequence
        FROM ranked_events
        WHERE ranked_events.event_id = workflow_events.event_id
    );

UPDATE workflow_runs
SET last_event_sequence = COALESCE((
    SELECT MAX(workflow_events.event_sequence)
    FROM workflow_events
    WHERE workflow_events.run_id = workflow_runs.run_id
), 0);

UPDATE workflow_runs
SET revision = CASE
    WHEN last_event_sequence > 0 THEN last_event_sequence
    ELSE 1
END;

CREATE UNIQUE INDEX idx_workflow_events_run_sequence
    ON workflow_events (run_id, event_sequence);
CREATE INDEX idx_workflow_runs_resumable
    ON workflow_runs (status, updated_at, run_id);

-- +goose Down
DROP INDEX IF EXISTS idx_workflow_runs_resumable;
DROP INDEX IF EXISTS idx_workflow_events_run_sequence;

ALTER TABLE workflow_events DROP COLUMN run_revision;
ALTER TABLE workflow_events DROP COLUMN event_sequence;

ALTER TABLE workflow_runs DROP COLUMN last_event_sequence;
ALTER TABLE workflow_runs DROP COLUMN revision;
ALTER TABLE workflow_runs DROP COLUMN execution_snapshot_json;
