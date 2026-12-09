CREATE TABLE queue_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    last_user_id INTEGER
);

INSERT INTO queue_state(id, last_user_id) VALUES (1, NULL);

CREATE TABLE queue_claims (
    job_id TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    claimed_at INTEGER NOT NULL
);
