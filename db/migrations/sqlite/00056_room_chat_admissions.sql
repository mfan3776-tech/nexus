-- +goose Up
CREATE TABLE room_chat_admissions (
    admission_id VARCHAR(64) NOT NULL PRIMARY KEY,
    owner_user_id VARCHAR(64) NOT NULL,
    conversation_id VARCHAR(64) NOT NULL,
    idempotency_key VARCHAR(255) NOT NULL,
    request_fingerprint VARCHAR(128) NOT NULL,
    state VARCHAR(32) NOT NULL DEFAULT 'accepted'
        CHECK (state IN ('accepted', 'launching', 'started', 'failed')),
    round_id VARCHAR(64) NOT NULL,
    user_message_id VARCHAR(64) NOT NULL,
    lease_owner VARCHAR(128),
    lease_expires_at DATETIME,
    fencing_token INTEGER NOT NULL DEFAULT 0,
    delivery_attempt INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    accepted_at DATETIME NOT NULL,
    started_at DATETIME,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    UNIQUE (owner_user_id, conversation_id, idempotency_key)
);

CREATE INDEX idx_room_chat_admissions_recovery
    ON room_chat_admissions (state, lease_expires_at, updated_at);

CREATE INDEX idx_room_chat_admissions_conversation
    ON room_chat_admissions (owner_user_id, conversation_id, created_at);

-- +goose Down
DROP INDEX IF EXISTS idx_room_chat_admissions_conversation;
DROP INDEX IF EXISTS idx_room_chat_admissions_recovery;
DROP TABLE IF EXISTS room_chat_admissions;
