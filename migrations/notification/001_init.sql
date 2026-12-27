CREATE TABLE IF NOT EXISTS notification_jobs (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    channel VARCHAR(16) NOT NULL CHECK (channel IN ('email', 'push', 'sms')),
    dedup_key TEXT NOT NULL UNIQUE,
    status VARCHAR(24) NOT NULL CHECK (status IN ('PENDING', 'RETRYING', 'DELIVERED', 'DEAD_LETTERED')),
    attempts INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 5,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error TEXT NOT NULL DEFAULT '',
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_notification_jobs_due
ON notification_jobs(next_attempt_at)
WHERE status IN ('PENDING', 'RETRYING');

CREATE INDEX IF NOT EXISTS idx_notification_jobs_order
ON notification_jobs(order_id, created_at DESC);

CREATE TABLE IF NOT EXISTS delivery_attempts (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES notification_jobs(id) ON DELETE CASCADE,
    attempt_number INT NOT NULL,
    provider TEXT NOT NULL,
    status VARCHAR(24) NOT NULL CHECK (status IN ('SUCCEEDED', 'FAILED')),
    error_detail TEXT NOT NULL DEFAULT '',
    attempted_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS processed_events (
    consumer_name TEXT NOT NULL,
    event_id TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (consumer_name, event_id)
);
