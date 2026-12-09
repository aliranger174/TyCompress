CREATE UNIQUE INDEX drafts_submission_message_once_idx ON drafts(telegram_user_id, source_message_id);
