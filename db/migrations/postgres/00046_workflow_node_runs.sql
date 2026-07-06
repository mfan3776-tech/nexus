-- +goose Up
CREATE TABLE IF NOT EXISTS workflow_node_runs (
    node_run_id VARCHAR(64) PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL,
    node_id VARCHAR(64),
    node_key VARCHAR(128) NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 1,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    executor_type VARCHAR(32) NOT NULL DEFAULT 'agent',
    executor_ref TEXT,
    task_id VARCHAR(128),
    session_key TEXT,
    input_json TEXT NOT NULL DEFAULT '{}',
    output_json TEXT NOT NULL DEFAULT '{}',
    error TEXT NOT NULL DEFAULT '',
    started_at TIMESTAMP,
    finished_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    UNIQUE (run_id, node_key, attempt),
    FOREIGN KEY (run_id) REFERENCES workflow_runs(run_id) ON DELETE CASCADE,
    FOREIGN KEY (node_id) REFERENCES workflow_nodes(node_id) ON DELETE SET NULL
);

CREATE INDEX IF NOT EXISTS idx_workflow_node_runs_run ON workflow_node_runs (run_id, node_key, attempt);
CREATE INDEX IF NOT EXISTS idx_workflow_node_runs_task ON workflow_node_runs (task_id);

-- +goose Down
DROP INDEX IF EXISTS idx_workflow_node_runs_task;
DROP INDEX IF EXISTS idx_workflow_node_runs_run;
DROP TABLE IF EXISTS workflow_node_runs;
