-- +goose Up
DROP INDEX IF EXISTS idx_workflow_runs_resumable;
CREATE INDEX IF NOT EXISTS idx_workflow_runs_resumable
    ON workflow_runs (status, created_at, run_id);

-- +goose Down
DROP INDEX IF EXISTS idx_workflow_runs_resumable;
CREATE INDEX IF NOT EXISTS idx_workflow_runs_resumable
    ON workflow_runs (status, updated_at, run_id);
