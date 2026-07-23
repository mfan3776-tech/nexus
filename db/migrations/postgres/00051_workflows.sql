-- +goose Up
CREATE TABLE IF NOT EXISTS workflow_definitions (
    workflow_id VARCHAR(64) PRIMARY KEY,
    owner_user_id VARCHAR(64) NOT NULL,
    scope VARCHAR(32) NOT NULL DEFAULT 'user',
    room_id VARCHAR(64),
    name VARCHAR(128) NOT NULL,
    title VARCHAR(255) NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    command_name VARCHAR(128),
    command_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    script TEXT NOT NULL DEFAULT '',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    UNIQUE (owner_user_id, name),
    UNIQUE (owner_user_id, command_name)
);

CREATE TABLE IF NOT EXISTS workflow_nodes (
    node_id VARCHAR(64) PRIMARY KEY,
    workflow_id VARCHAR(64) NOT NULL,
    node_key VARCHAR(128) NOT NULL,
    title VARCHAR(255) NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    executor_type VARCHAR(32) NOT NULL DEFAULT 'agent',
    executor_ref TEXT,
    depends_on_json TEXT NOT NULL DEFAULT '[]',
    input_schema_json TEXT NOT NULL DEFAULT '{}',
    output_schema_json TEXT NOT NULL DEFAULT '{}',
    position_json TEXT NOT NULL DEFAULT '{}',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    UNIQUE (workflow_id, node_key),
    FOREIGN KEY (workflow_id) REFERENCES workflow_definitions(workflow_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS workflow_runs (
    run_id VARCHAR(64) PRIMARY KEY,
    workflow_id VARCHAR(64) NOT NULL,
    owner_user_id VARCHAR(64) NOT NULL,
    room_id VARCHAR(64),
    conversation_id VARCHAR(64),
    session_key TEXT,
    goal_id VARCHAR(64),
    goal_task_id VARCHAR(64),
    status VARCHAR(32) NOT NULL DEFAULT 'queued',
    input_json TEXT NOT NULL DEFAULT '{}',
    decision_json TEXT NOT NULL DEFAULT '{}',
    summary TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '',
    started_at TIMESTAMP,
    finished_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    FOREIGN KEY (workflow_id) REFERENCES workflow_definitions(workflow_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS workflow_events (
    event_id VARCHAR(64) PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    node_id VARCHAR(64),
    message TEXT NOT NULL DEFAULT '',
    payload_json TEXT NOT NULL DEFAULT '{}',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    FOREIGN KEY (run_id) REFERENCES workflow_runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS workflow_artifacts (
    artifact_id VARCHAR(64) PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL,
    node_id VARCHAR(64),
    kind VARCHAR(64) NOT NULL DEFAULT 'text',
    title VARCHAR(255) NOT NULL DEFAULT '',
    uri TEXT,
    content TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    FOREIGN KEY (run_id) REFERENCES workflow_runs(run_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_workflow_definitions_owner_room ON workflow_definitions (owner_user_id, room_id);
CREATE INDEX IF NOT EXISTS idx_workflow_definitions_owner_status ON workflow_definitions (owner_user_id, status);
CREATE INDEX IF NOT EXISTS idx_workflow_runs_owner_room ON workflow_runs (owner_user_id, room_id, created_at);
CREATE INDEX IF NOT EXISTS idx_workflow_runs_workflow ON workflow_runs (workflow_id, created_at);
CREATE INDEX IF NOT EXISTS idx_workflow_events_run ON workflow_events (run_id, created_at);
CREATE INDEX IF NOT EXISTS idx_workflow_artifacts_run ON workflow_artifacts (run_id, created_at);

-- +goose Down
DROP INDEX IF EXISTS idx_workflow_artifacts_run;
DROP INDEX IF EXISTS idx_workflow_events_run;
DROP INDEX IF EXISTS idx_workflow_runs_workflow;
DROP INDEX IF EXISTS idx_workflow_runs_owner_room;
DROP INDEX IF EXISTS idx_workflow_definitions_owner_status;
DROP INDEX IF EXISTS idx_workflow_definitions_owner_room;
DROP TABLE IF EXISTS workflow_artifacts;
DROP TABLE IF EXISTS workflow_events;
DROP TABLE IF EXISTS workflow_runs;
DROP TABLE IF EXISTS workflow_nodes;
DROP TABLE IF EXISTS workflow_definitions;
