PRAGMA foreign_keys = ON;

CREATE TABLE users (
    telegram_user_id INTEGER PRIMARY KEY,
    default_settings_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE presets (
    id TEXT PRIMARY KEY,
    telegram_user_id INTEGER NOT NULL REFERENCES users(telegram_user_id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    settings_json TEXT NOT NULL,
    schema_version INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE (telegram_user_id, name)
);
CREATE INDEX presets_owner_idx ON presets(telegram_user_id);

CREATE TABLE drafts (
    id TEXT PRIMARY KEY,
    telegram_user_id INTEGER NOT NULL REFERENCES users(telegram_user_id) ON DELETE CASCADE,
    chat_id INTEGER NOT NULL,
    source_message_id INTEGER NOT NULL,
    telegram_file_id TEXT NOT NULL,
    telegram_file_unique_id TEXT,
    display_name TEXT NOT NULL,
    input_path TEXT,
    input_bytes INTEGER,
    probe_json TEXT,
    settings_json TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('ingesting','configuring','awaiting_size','queued','encoding','verifying','uploading','completed','cancelled','failed','interrupted','expired')),
    prompt_message_id INTEGER,
    revision INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    last_error_code TEXT
);
CREATE INDEX drafts_owner_active_idx ON drafts(telegram_user_id, status, updated_at DESC);
CREATE INDEX drafts_expiry_idx ON drafts(expires_at);
CREATE UNIQUE INDEX drafts_submission_once_idx ON drafts(telegram_user_id, source_message_id, telegram_file_unique_id);

CREATE TABLE jobs (
    id TEXT PRIMARY KEY REFERENCES drafts(id) ON DELETE CASCADE,
    telegram_user_id INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('queued','encoding','verifying','uploading','completed','cancelled','failed','interrupted','uncertain_delivery')),
    settings_snapshot_json TEXT NOT NULL,
    input_bytes INTEGER NOT NULL,
    output_bytes INTEGER,
    started_at INTEGER,
    finished_at INTEGER,
    processing_ms INTEGER,
    error_code TEXT,
    delivery_message_id INTEGER,
    delivery_file_id TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX jobs_owner_state_idx ON jobs(telegram_user_id, state, created_at DESC);

CREATE TABLE callback_tokens (
    token TEXT PRIMARY KEY,
    telegram_user_id INTEGER NOT NULL,
    chat_id INTEGER NOT NULL,
    draft_id TEXT NOT NULL REFERENCES drafts(id) ON DELETE CASCADE,
    revision INTEGER NOT NULL,
    action TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
);
CREATE INDEX callback_expiry_idx ON callback_tokens(expires_at);

CREATE TABLE processed_updates (
    update_id INTEGER PRIMARY KEY,
    processed_at INTEGER NOT NULL
);
