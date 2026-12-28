CREATE TABLE eventlog.events (
    id CHAR(36) CHARACTER SET ascii NOT NULL,
    namespace VARCHAR(255) NOT NULL,
    action_id CHAR(36) CHARACTER SET ascii NOT NULL,
    action_name VARCHAR(255) NOT NULL,
    action_params LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL CHECK (JSON_VALID(action_params)),
    started_date DATETIME(6) NOT NULL,
    completion_date DATETIME(6) NOT NULL,
    model_id VARCHAR(255),
    model_type VARCHAR(255),
    event_type VARCHAR(255),
    payload LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin CHECK (JSON_VALID(payload)),
    event_date DATETIME(6) NOT NULL,
    delivered BOOLEAN NOT NULL,
    PRIMARY KEY (id)
);

CREATE INDEX idx_events_action_id ON eventlog.events(action_id);

CREATE INDEX events_pending_fanout ON eventlog.events (delivered, event_type, event_date);
