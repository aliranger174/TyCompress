use std::{str::FromStr, time::Duration};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use sqlx::{
    Row, SqlitePool,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};
use uuid::Uuid;

use crate::domain::Settings;

#[derive(Clone)]
pub struct Store {
    pool: SqlitePool,
}

#[derive(Clone, Debug)]
pub struct Draft {
    pub id: String,
    pub owner_id: i64,
    pub chat_id: i64,
    pub source_message_id: i32,
    pub file_id: String,
    pub file_unique_id: Option<String>,
    pub display_name: String,
    pub input_path: Option<String>,
    pub input_bytes: Option<u64>,
    pub probe_json: Option<String>,
    pub settings: Settings,
    pub status: String,
    pub prompt_message_id: Option<i32>,
    pub revision: i64,
}

#[derive(Clone, Debug)]
pub struct CallbackAction {
    pub draft: Draft,
    pub action: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Preset {
    pub id: String,
    pub name: String,
    pub settings: Settings,
}

impl Store {
    pub async fn open(database_url: &str) -> Result<Self> {
        let options = SqliteConnectOptions::from_str(database_url)
            .with_context(|| format!("invalid SQLite DATABASE_URL: {database_url}"))?
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .context("SQLite migrations failed")?;
        Ok(Self { pool })
    }

    pub async fn ensure_user(&self, user_id: i64) -> Result<()> {
        let now = now();
        let defaults = serde_json::to_string(&Settings::default())?;
        sqlx::query("INSERT INTO users(telegram_user_id, default_settings_json, created_at, updated_at) VALUES(?, ?, ?, ?) ON CONFLICT(telegram_user_id) DO NOTHING")
            .bind(user_id).bind(defaults).bind(now).bind(now).execute(&self.pool).await?;
        Ok(())
    }

    pub async fn default_settings(&self, user_id: i64) -> Result<Settings> {
        self.ensure_user(user_id).await?;
        let raw: String = sqlx::query_scalar(
            "SELECT default_settings_json FROM users WHERE telegram_user_id = ?",
        )
        .bind(user_id)
        .fetch_one(&self.pool)
        .await?;
        serde_json::from_str(&raw).context("stored default settings are invalid")
    }

    pub async fn save_default_settings(&self, user_id: i64, settings: &Settings) -> Result<()> {
        self.ensure_user(user_id).await?;
        let raw = serde_json::to_string(settings)?;
        sqlx::query(
            "UPDATE users SET default_settings_json = ?, updated_at = ? WHERE telegram_user_id = ?",
        )
        .bind(raw)
        .bind(now())
        .bind(user_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_draft(
        &self,
        owner_id: i64,
        chat_id: i64,
        source_message_id: i32,
        file_id: &str,
        file_unique_id: Option<&str>,
        name: &str,
        expires_at: i64,
    ) -> Result<(Draft, bool)> {
        self.ensure_user(owner_id).await?;
        let defaults = self.default_settings(owner_id).await?;
        let now = now();
        let id = Uuid::new_v4().simple().to_string();
        let settings_json = serde_json::to_string(&defaults)?;
        let inserted = sqlx::query("INSERT INTO drafts(id, telegram_user_id, chat_id, source_message_id, telegram_file_id, telegram_file_unique_id, display_name, settings_json, status, created_at, updated_at, expires_at) VALUES(?, ?, ?, ?, ?, ?, ?, ?, 'ingesting', ?, ?, ?) ON CONFLICT(telegram_user_id, source_message_id) DO NOTHING")
            .bind(&id).bind(owner_id).bind(chat_id).bind(source_message_id).bind(file_id).bind(file_unique_id).bind(name).bind(settings_json).bind(now).bind(now).bind(expires_at).execute(&self.pool).await?;
        let was_created = inserted.rows_affected() == 1;
        let draft = self
            .get_draft_for_submission(owner_id, source_message_id)
            .await?
            .context("draft was not available after insert")?;
        Ok((draft, was_created))
    }

    async fn get_draft_for_submission(
        &self,
        owner_id: i64,
        message_id: i32,
    ) -> Result<Option<Draft>> {
        let row = sqlx::query(
            "SELECT * FROM drafts WHERE telegram_user_id = ? AND source_message_id = ?",
        )
        .bind(owner_id)
        .bind(message_id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(row_to_draft).transpose()
    }

    pub async fn set_ingested(
        &self,
        draft_id: &str,
        owner_id: i64,
        path: &str,
        bytes: u64,
        probe_json: &str,
    ) -> Result<()> {
        let result = sqlx::query("UPDATE drafts SET input_path = ?, input_bytes = ?, probe_json = ?, status = 'configuring', revision = revision + 1, updated_at = ? WHERE id = ? AND telegram_user_id = ? AND status = 'ingesting'")
            .bind(path).bind(i64::try_from(bytes)?).bind(probe_json).bind(now()).bind(draft_id).bind(owner_id).execute(&self.pool).await?;
        if result.rows_affected() != 1 {
            bail!("draft changed while ingestion was completing");
        }
        Ok(())
    }

    pub async fn set_failed(&self, draft_id: &str, owner_id: i64, code: &str) -> Result<()> {
        sqlx::query("UPDATE drafts SET status = 'failed', last_error_code = ?, updated_at = ? WHERE id = ? AND telegram_user_id = ? AND status NOT IN ('completed','cancelled','expired')")
            .bind(code).bind(now()).bind(draft_id).bind(owner_id).execute(&self.pool).await?;
        Ok(())
    }

    pub async fn get_draft(&self, id: &str, owner_id: i64) -> Result<Option<Draft>> {
        let row = sqlx::query("SELECT * FROM drafts WHERE id = ? AND telegram_user_id = ?")
            .bind(id)
            .bind(owner_id)
            .fetch_optional(&self.pool)
            .await?;
        row.map(row_to_draft).transpose()
    }

    pub async fn set_settings(
        &self,
        draft_id: &str,
        owner_id: i64,
        settings: &Settings,
    ) -> Result<Draft> {
        let raw = serde_json::to_string(settings)?;
        let result = sqlx::query("UPDATE drafts SET settings_json = ?, revision = revision + 1, status = 'configuring', updated_at = ? WHERE id = ? AND telegram_user_id = ? AND status IN ('configuring','awaiting_size')")
            .bind(raw).bind(now()).bind(draft_id).bind(owner_id).execute(&self.pool).await?;
        if result.rows_affected() != 1 {
            bail!("draft is not editable");
        }
        self.get_draft(draft_id, owner_id)
            .await?
            .context("draft disappeared after settings update")
    }

    pub async fn set_prompt(
        &self,
        draft_id: &str,
        owner_id: i64,
        status: &str,
        prompt_message_id: Option<i32>,
    ) -> Result<()> {
        let result = sqlx::query("UPDATE drafts SET status = ?, prompt_message_id = ?, revision = revision + 1, updated_at = ? WHERE id = ? AND telegram_user_id = ? AND status IN ('configuring','awaiting_size')")
            .bind(status).bind(prompt_message_id).bind(now()).bind(draft_id).bind(owner_id).execute(&self.pool).await?;
        if result.rows_affected() != 1 {
            bail!("draft is no longer accepting a prompt");
        }
        Ok(())
    }

    pub async fn create_callback(
        &self,
        draft: &Draft,
        action: &str,
        ttl: Duration,
    ) -> Result<String> {
        let token = Uuid::new_v4().simple().to_string();
        let expiry = now().saturating_add(i64::try_from(ttl.as_secs()).unwrap_or(i64::MAX));
        sqlx::query("INSERT INTO callback_tokens(token, telegram_user_id, chat_id, draft_id, revision, action, created_at, expires_at) VALUES(?, ?, ?, ?, ?, ?, ?, ?)")
            .bind(&token).bind(draft.owner_id).bind(draft.chat_id).bind(&draft.id).bind(draft.revision).bind(action).bind(now()).bind(expiry).execute(&self.pool).await?;
        Ok(token)
    }

    pub async fn create_user_action(
        &self,
        owner_id: i64,
        chat_id: i64,
        action: &str,
        ttl: Duration,
    ) -> Result<String> {
        self.ensure_user(owner_id).await?;
        let token = Uuid::new_v4().simple().to_string();
        let expiry = now().saturating_add(i64::try_from(ttl.as_secs()).unwrap_or(i64::MAX));
        sqlx::query("INSERT INTO user_action_tokens(token, telegram_user_id, chat_id, action, created_at, expires_at) VALUES(?, ?, ?, ?, ?, ?)")
            .bind(&token).bind(owner_id).bind(chat_id).bind(action).bind(now()).bind(expiry).execute(&self.pool).await?;
        Ok(token)
    }

    pub async fn consume_user_action(
        &self,
        token: &str,
        owner_id: i64,
        chat_id: i64,
    ) -> Result<Option<String>> {
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query("SELECT action, telegram_user_id, chat_id, expires_at FROM user_action_tokens WHERE token = ?")
            .bind(token).fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            tx.rollback().await?;
            return Ok(None);
        };
        let authorized = row.try_get::<i64, _>("telegram_user_id")? == owner_id
            && row.try_get::<i64, _>("chat_id")? == chat_id
            && row.try_get::<i64, _>("expires_at")? >= now();
        if !authorized {
            tx.rollback().await?;
            return Ok(None);
        }
        let action: String = row.try_get("action")?;
        sqlx::query("DELETE FROM user_action_tokens WHERE token = ?")
            .bind(token)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Some(action))
    }

    pub async fn consume_callback(
        &self,
        token: &str,
        owner_id: i64,
        chat_id: i64,
    ) -> Result<Option<CallbackAction>> {
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query("SELECT c.token, c.action, c.telegram_user_id AS callback_owner, c.chat_id AS callback_chat, c.draft_id, c.revision AS callback_revision, c.expires_at, d.* FROM callback_tokens c JOIN drafts d ON d.id = c.draft_id WHERE c.token = ?")
            .bind(token).fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            tx.rollback().await?;
            return Ok(None);
        };
        let authorized = row.try_get::<i64, _>("callback_owner")? == owner_id
            && row.try_get::<i64, _>("callback_chat")? == chat_id
            && row.try_get::<i64, _>("revision")? == row.try_get::<i64, _>("callback_revision")?
            && row.try_get::<i64, _>("expires_at")? >= now();
        if !authorized {
            tx.rollback().await?;
            return Ok(None);
        }
        let action = row.try_get::<String, _>("action")?;
        let draft = row_to_draft(row)?;
        sqlx::query("DELETE FROM callback_tokens WHERE token = ?")
            .bind(token)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Some(CallbackAction { draft, action }))
    }

    pub async fn queue_job(&self, draft: &Draft) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let update = sqlx::query("UPDATE drafts SET status = 'queued', revision = revision + 1, updated_at = ? WHERE id = ? AND telegram_user_id = ? AND status = 'configuring' AND revision = ? AND input_path IS NOT NULL AND probe_json IS NOT NULL")
            .bind(now()).bind(&draft.id).bind(draft.owner_id).bind(draft.revision).execute(&mut *tx).await?;
        if update.rows_affected() != 1 {
            tx.rollback().await?;
            return Ok(false);
        }
        let settings = serde_json::to_string(&draft.settings)?;
        let bytes = i64::try_from(draft.input_bytes.unwrap_or(0))?;
        sqlx::query("INSERT INTO jobs(id, telegram_user_id, state, settings_snapshot_json, input_bytes, created_at, updated_at) VALUES(?, ?, 'queued', ?, ?, ?, ?)")
            .bind(&draft.id).bind(draft.owner_id).bind(settings).bind(bytes).bind(now()).bind(now()).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(true)
    }

    pub async fn update_state(
        &self,
        id: &str,
        owner_id: i64,
        state: &str,
        error_code: Option<&str>,
    ) -> Result<()> {
        let draft_state = match state {
            "queued" | "encoding" | "verifying" | "uploading" | "completed" | "cancelled"
            | "failed" | "interrupted" => state,
            "uncertain_delivery" => "interrupted",
            _ => bail!("invalid state transition requested"),
        };
        let mut tx = self.pool.begin().await?;
        let now = now();
        sqlx::query("UPDATE drafts SET status = ?, last_error_code = ?, updated_at = ? WHERE id = ? AND telegram_user_id = ?")
            .bind(draft_state).bind(error_code).bind(now).bind(id).bind(owner_id).execute(&mut *tx).await?;
        sqlx::query("UPDATE jobs SET state = ?, error_code = ?, started_at = CASE WHEN ? = 'encoding' AND started_at IS NULL THEN ? ELSE started_at END, finished_at = CASE WHEN ? IN ('completed','cancelled','failed','interrupted','uncertain_delivery') THEN ? ELSE finished_at END, updated_at = ? WHERE id = ? AND telegram_user_id = ?")
            .bind(state).bind(error_code).bind(state).bind(now).bind(state).bind(now).bind(now).bind(id).bind(owner_id).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn record_delivery(
        &self,
        id: &str,
        owner_id: i64,
        output_bytes: u64,
        message_id: i32,
        file_id: Option<&str>,
        processing_ms: u64,
    ) -> Result<()> {
        sqlx::query("UPDATE jobs SET output_bytes = ?, delivery_message_id = ?, delivery_file_id = ?, processing_ms = ?, state = 'completed', finished_at = ?, updated_at = ? WHERE id = ? AND telegram_user_id = ?")
            .bind(i64::try_from(output_bytes)?).bind(message_id).bind(file_id).bind(i64::try_from(processing_ms)?).bind(now()).bind(now()).bind(id).bind(owner_id).execute(&self.pool).await?;
        sqlx::query("UPDATE drafts SET status = 'completed', updated_at = ? WHERE id = ? AND telegram_user_id = ?")
            .bind(now()).bind(id).bind(owner_id).execute(&self.pool).await?;
        Ok(())
    }

    pub async fn active_drafts(&self, owner_id: i64, max: i64) -> Result<Vec<Draft>> {
        let rows = sqlx::query("SELECT * FROM drafts WHERE telegram_user_id = ? AND status IN ('ingesting','configuring','awaiting_size','queued','encoding','verifying','uploading') ORDER BY created_at DESC LIMIT ?")
            .bind(owner_id).bind(max).fetch_all(&self.pool).await?;
        rows.into_iter().map(row_to_draft).collect()
    }

    pub async fn count_user_active_drafts(&self, owner_id: i64) -> Result<i64> {
        Ok(sqlx::query_scalar("SELECT COUNT(*) FROM drafts WHERE telegram_user_id = ? AND status IN ('ingesting','configuring','awaiting_size','queued','encoding','verifying','uploading')")
            .bind(owner_id).fetch_one(&self.pool).await?)
    }

    pub async fn count_global_active_drafts(&self) -> Result<i64> {
        Ok(sqlx::query_scalar("SELECT COUNT(*) FROM drafts WHERE status IN ('ingesting','configuring','awaiting_size','queued','encoding','verifying','uploading')")
            .fetch_one(&self.pool).await?)
    }

    pub async fn pending_size_draft(
        &self,
        owner_id: i64,
        chat_id: i64,
        reply_to: i32,
    ) -> Result<Option<Draft>> {
        let row = sqlx::query("SELECT * FROM drafts WHERE telegram_user_id = ? AND chat_id = ? AND prompt_message_id = ? AND status = 'awaiting_size'")
            .bind(owner_id).bind(chat_id).bind(reply_to).fetch_optional(&self.pool).await?;
        row.map(row_to_draft).transpose()
    }

    pub async fn delete_user_data(&self, owner_id: i64) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("UPDATE drafts SET status = 'cancelled', revision = revision + 1, updated_at = ? WHERE telegram_user_id = ? AND status IN ('ingesting','configuring','awaiting_size','queued')")
            .bind(now()).bind(owner_id).execute(&mut *tx).await?;
        sqlx::query("UPDATE jobs SET state = 'cancelled', updated_at = ?, finished_at = ? WHERE telegram_user_id = ? AND state = 'queued'")
            .bind(now()).bind(now()).bind(owner_id).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM users WHERE telegram_user_id = ?")
            .bind(owner_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn save_preset(&self, owner_id: i64, name: &str, settings: &Settings) -> Result<()> {
        let name = name.trim();
        if name.is_empty() || name.chars().count() > 32 || name.chars().any(char::is_control) {
            bail!("preset name must be 1–32 printable characters");
        }
        self.ensure_user(owner_id).await?;
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM presets WHERE telegram_user_id = ?")
                .bind(owner_id)
                .fetch_one(&self.pool)
                .await?;
        let existing: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM presets WHERE telegram_user_id = ? AND name = ?",
        )
        .bind(owner_id)
        .bind(name)
        .fetch_one(&self.pool)
        .await?;
        if existing == 0 && count >= 5 {
            bail!("you can save up to five presets");
        }
        let settings = serde_json::to_string(settings)?;
        sqlx::query("INSERT INTO presets(id, telegram_user_id, name, settings_json, schema_version, created_at, updated_at) VALUES(?, ?, ?, ?, 1, ?, ?) ON CONFLICT(telegram_user_id, name) DO UPDATE SET settings_json = excluded.settings_json, updated_at = excluded.updated_at")
            .bind(Uuid::new_v4().simple().to_string()).bind(owner_id).bind(name).bind(settings).bind(now()).bind(now()).execute(&self.pool).await?;
        Ok(())
    }

    pub async fn list_presets(&self, owner_id: i64) -> Result<Vec<Preset>> {
        let rows = sqlx::query("SELECT id, name, settings_json FROM presets WHERE telegram_user_id = ? ORDER BY name COLLATE NOCASE")
            .bind(owner_id).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| {
                Ok(Preset {
                    id: row.try_get("id")?,
                    name: row.try_get("name")?,
                    settings: serde_json::from_str(&row.try_get::<String, _>("settings_json")?)?,
                })
            })
            .collect()
    }

    pub async fn apply_preset(&self, owner_id: i64, preset_id: &str) -> Result<Option<Settings>> {
        let raw: Option<String> = sqlx::query_scalar(
            "SELECT settings_json FROM presets WHERE id = ? AND telegram_user_id = ?",
        )
        .bind(preset_id)
        .bind(owner_id)
        .fetch_optional(&self.pool)
        .await?;
        raw.map(|value| serde_json::from_str(&value).context("stored preset is invalid"))
            .transpose()
    }

    pub async fn rename_preset(&self, owner_id: i64, preset_id: &str, name: &str) -> Result<bool> {
        let name = name.trim();
        if name.is_empty() || name.chars().count() > 32 || name.chars().any(char::is_control) {
            bail!("preset name must be 1–32 printable characters");
        }
        let result = sqlx::query(
            "UPDATE presets SET name = ?, updated_at = ? WHERE id = ? AND telegram_user_id = ?",
        )
        .bind(name)
        .bind(now())
        .bind(preset_id)
        .bind(owner_id)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn delete_preset(&self, owner_id: i64, preset_id: &str) -> Result<bool> {
        let result = sqlx::query("DELETE FROM presets WHERE id = ? AND telegram_user_id = ?")
            .bind(preset_id)
            .bind(owner_id)
            .execute(&self.pool)
            .await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn recover_after_restart(&self) -> Result<()> {
        let now = now();
        sqlx::query("UPDATE jobs SET state = CASE WHEN state = 'uploading' THEN 'uncertain_delivery' ELSE 'interrupted' END, error_code = 'process_restart', finished_at = ?, updated_at = ? WHERE state IN ('encoding','verifying','uploading')")
            .bind(now).bind(now).execute(&self.pool).await?;
        sqlx::query("UPDATE drafts SET status = CASE WHEN status = 'uploading' THEN 'interrupted' ELSE 'interrupted' END, last_error_code = 'process_restart', updated_at = ? WHERE status IN ('encoding','verifying','uploading','queued')")
            .bind(now).execute(&self.pool).await?;
        Ok(())
    }

    pub async fn expire_old(&self, now_epoch: i64) -> Result<u64> {
        let result = sqlx::query("DELETE FROM drafts WHERE expires_at < ? AND status IN ('completed','failed','cancelled','interrupted','expired')")
            .bind(now_epoch).execute(&self.pool).await?;
        sqlx::query("DELETE FROM callback_tokens WHERE expires_at < ?")
            .bind(now_epoch)
            .execute(&self.pool)
            .await?;
        sqlx::query("DELETE FROM processed_updates WHERE processed_at < ?")
            .bind(now_epoch.saturating_sub(7 * 24 * 3600))
            .execute(&self.pool)
            .await?;
        Ok(result.rows_affected())
    }

    pub async fn queue_depth(&self) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COUNT(*) FROM jobs WHERE state = 'queued'")
                .fetch_one(&self.pool)
                .await?,
        )
    }

    pub async fn mark_update_seen(&self, update_id: i32) -> Result<bool> {
        let result = sqlx::query("INSERT INTO processed_updates(update_id, processed_at) VALUES(?, ?) ON CONFLICT(update_id) DO NOTHING")
            .bind(update_id).bind(now()).execute(&self.pool).await?;
        Ok(result.rows_affected() == 1)
    }
}

fn row_to_draft(row: sqlx::sqlite::SqliteRow) -> Result<Draft> {
    let settings_json: String = row.try_get("settings_json")?;
    Ok(Draft {
        id: row.try_get("id")?,
        owner_id: row.try_get("telegram_user_id")?,
        chat_id: row.try_get("chat_id")?,
        source_message_id: row.try_get("source_message_id")?,
        file_id: row.try_get("telegram_file_id")?,
        file_unique_id: row.try_get("telegram_file_unique_id")?,
        display_name: row.try_get("display_name")?,
        input_path: row.try_get("input_path")?,
        input_bytes: row
            .try_get::<Option<i64>, _>("input_bytes")?
            .map(u64::try_from)
            .transpose()?,
        probe_json: row.try_get("probe_json")?,
        settings: serde_json::from_str(&settings_json).context("draft settings are invalid")?,
        status: row.try_get("status")?,
        prompt_message_id: row.try_get("prompt_message_id")?,
        revision: row.try_get("revision")?,
    })
}

pub fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |value| {
            i64::try_from(value.as_secs()).unwrap_or(i64::MAX)
        })
}
