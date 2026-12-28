-- Create the dummies table
CREATE TABLE dummies (
    id CHAR(36) CHARACTER SET ascii NOT NULL,
    version BIGINT NOT NULL,
    state VARCHAR(24) NOT NULL,
    owner_id CHAR(36) CHARACTER SET ascii NOT NULL,
    currency CHAR(3) NOT NULL,
    balance DECIMAL(19, 4) NOT NULL,
    created_date DATETIME(6) NOT NULL,
    updated_date DATETIME(6) NOT NULL,
    -- Nullable non-text column. Exists so a batch write can carry a column that is NULL in every
    -- row, which is the shape that exposes an untyped NULL bind.
    reward_points INT,
    -- Converted column. Exists so a batch write carries a value whose Java type only reaches the
    -- database through a jOOQ Converter; binding from the runtime class instead discards it.
    aliases JSON,
    -- Nullable times with fractions of a second. A batch update in which one row leaves them NULL
    -- must still keep every other row's fractions.
    due_at DATETIME(6),
    alarm_time TIME(6),
    PRIMARY KEY (id),
    KEY idx_dummies_owner_id (owner_id)
);