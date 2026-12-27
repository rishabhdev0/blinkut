CREATE TABLE IF NOT EXISTS reservation_idempotency (
    user_id        TEXT NOT NULL,
    idem_key       TEXT NOT NULL,
    reservation_id TEXT NOT NULL REFERENCES reservations(id) ON DELETE CASCADE,
    PRIMARY KEY (user_id, idem_key)
);
