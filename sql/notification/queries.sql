-- name: InsertNotificationProcessedEvent :execrows
INSERT INTO processed_events (consumer_name, event_id)
VALUES ($1, $2)
ON CONFLICT (consumer_name, event_id) DO NOTHING;

-- name: CreateNotificationJob :execrows
INSERT INTO notification_jobs (
    id, order_id, user_id, channel, dedup_key, status, max_attempts, payload
) VALUES ($1, $2, $3, $4, $5, 'PENDING', $6, $7)
ON CONFLICT (dedup_key) DO NOTHING;

-- name: FetchDueNotificationJobsForUpdate :many
SELECT id, order_id, user_id, channel, dedup_key, status, attempts, max_attempts, next_attempt_at, last_error, payload, created_at, updated_at
FROM notification_jobs
WHERE status IN ('PENDING', 'RETRYING')
  AND next_attempt_at <= NOW()
ORDER BY next_attempt_at ASC
LIMIT $1
FOR UPDATE SKIP LOCKED;

-- name: MarkNotificationDelivered :exec
UPDATE notification_jobs
SET status = 'DELIVERED',
    attempts = attempts + 1,
    last_error = '',
    updated_at = NOW()
WHERE id = $1;

-- name: ScheduleNotificationRetry :exec
UPDATE notification_jobs
SET status = 'RETRYING',
    attempts = $2,
    next_attempt_at = NOW() + (sqlc.arg(delay_ms)::BIGINT * INTERVAL '1 millisecond'),
    last_error = $3,
    updated_at = NOW()
WHERE id = $1;

-- name: MarkNotificationDeadLetter :exec
UPDATE notification_jobs
SET status = 'DEAD_LETTERED',
    attempts = $2,
    last_error = $3,
    updated_at = NOW()
WHERE id = $1;

-- name: InsertDeliveryAttempt :exec
INSERT INTO delivery_attempts (id, job_id, attempt_number, provider, status, error_detail)
VALUES ($1, $2, $3, $4, $5, $6);

-- name: ListNotificationJobsByOrder :many
SELECT id, order_id, user_id, channel, dedup_key, status, attempts, max_attempts, next_attempt_at, last_error, payload, created_at, updated_at
FROM notification_jobs
WHERE order_id = $1
ORDER BY created_at ASC;
