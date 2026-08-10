-- +goose Up
CREATE TABLE IF NOT EXISTS workflow_dispatches (
    dispatch_id VARCHAR(64) PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL,
    node_run_id VARCHAR(64) NOT NULL,
    kind VARCHAR(32) NOT NULL,
    epoch INTEGER NOT NULL,
    idempotency_key VARCHAR(255) NOT NULL,
    request_fingerprint VARCHAR(128) NOT NULL,
    request_json TEXT NOT NULL DEFAULT '{}',
    status VARCHAR(32) NOT NULL DEFAULT 'planned',
    lease_owner VARCHAR(128),
    lease_expires_at TIMESTAMP,
    recovery_not_before TIMESTAMP,
    fencing_token BIGINT NOT NULL DEFAULT 0,
    attempt INTEGER NOT NULL DEFAULT 0,
    round_id VARCHAR(128),
    user_message_id VARCHAR(128),
    external_id VARCHAR(128),
    redispatch_source VARCHAR(64),
    receipt_json TEXT NOT NULL DEFAULT '{}',
    last_error TEXT NOT NULL DEFAULT '',
    accepted_at TIMESTAMP,
    settled_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    UNIQUE (node_run_id, epoch),
    UNIQUE (idempotency_key),
    CHECK (epoch > 0),
    CHECK (fencing_token >= 0),
    CHECK (attempt >= 0),
    CHECK (status IN ('planned', 'claimed', 'accepted', 'settled', 'ambiguous', 'failed')),
    FOREIGN KEY (run_id) REFERENCES workflow_runs(run_id) ON DELETE CASCADE,
    FOREIGN KEY (node_run_id) REFERENCES workflow_node_runs(node_run_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_workflow_dispatches_run
    ON workflow_dispatches (run_id, node_run_id, epoch DESC);
CREATE INDEX IF NOT EXISTS idx_workflow_dispatches_reclaim
    ON workflow_dispatches (status, recovery_not_before, lease_expires_at);
CREATE INDEX IF NOT EXISTS idx_workflow_dispatches_ambiguous_recovery
    ON workflow_dispatches (status, updated_at);

-- +goose Down
DROP INDEX IF EXISTS idx_workflow_dispatches_ambiguous_recovery;
DROP INDEX IF EXISTS idx_workflow_dispatches_reclaim;
DROP INDEX IF EXISTS idx_workflow_dispatches_run;
DROP TABLE IF EXISTS workflow_dispatches;
