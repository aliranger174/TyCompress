use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use teloxide::{
    net::Download,
    prelude::*,
    types::{FileId, InputFile},
};
use tokio::{
    fs::{self, OpenOptions},
    io::AsyncWriteExt,
    sync::{Semaphore, watch},
    time::timeout,
};
use tracing::{info, warn};
use uuid::Uuid;

use crate::{
    config::Config,
    domain::{RateMode, Resolution, Settings},
    error::AppError,
    media::{self, Probe},
    storage::{Draft, Store},
};

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub bot_username: Arc<String>,
    pub store: Store,
    pub ingest_slots: Arc<Semaphore>,
    pub encode_slots: Arc<Semaphore>,
    pub cancellations: Arc<Mutex<HashMap<String, watch::Sender<bool>>>>,
}

impl AppState {
    pub fn new(config: Config, store: Store, bot_username: String) -> Self {
        Self {
            ingest_slots: Arc::new(Semaphore::new(config.ingest_concurrency)),
            encode_slots: Arc::new(Semaphore::new(config.encode_concurrency)),
            config: Arc::new(config),
            bot_username: Arc::new(bot_username),
            store,
            cancellations: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn cancellation_receiver(&self, id: &str) -> watch::Receiver<bool> {
        let mut registry = self
            .cancellations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let sender = registry
            .entry(id.to_owned())
            .or_insert_with(|| watch::channel(false).0);
        sender.subscribe()
    }

    pub fn cancel(&self, id: &str) -> bool {
        let registry = self
            .cancellations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        registry
            .get(id)
            .is_some_and(|sender| sender.send(true).is_ok())
    }

    pub fn finish(&self, id: &str) {
        self.cancellations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(id);
    }

    pub fn cancel_all(&self) {
        let registry = self
            .cancellations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for sender in registry.values() {
            let _ = sender.send(true);
        }
    }
}

pub async fn ingest(bot: Bot, state: AppState, draft: Draft) {
    let result = ingest_inner(&bot, &state, &draft).await;
    match result {
        Ok((path, bytes, probe)) => {
            let json = match serde_json::to_string(&probe) {
                Ok(value) => value,
                Err(error) => {
                    warn!(draft_id = %draft.id, %error, "could not save probe result");
                    fail_ingest(&bot, &state, &draft, AppError::InvalidMedia.user_message()).await;
                    return;
                }
            };
            if let Err(error) = state
                .store
                .set_ingested(
                    &draft.id,
                    draft.owner_id,
                    &path.to_string_lossy(),
                    bytes,
                    &json,
                )
                .await
            {
                warn!(draft_id = %draft.id, %error, "failed to persist ingestion result");
                fail_ingest(&bot, &state, &draft, AppError::Database.user_message()).await;
                let _ = fs::remove_dir_all(job_dir(&state.config.work_dir, &draft.id)).await;
                return;
            }
            let updated = match state.store.get_draft(&draft.id, draft.owner_id).await {
                Ok(Some(value)) => value,
                Ok(None) => return,
                Err(error) => {
                    warn!(draft_id = %draft.id, %error, "failed to reload ingested draft");
                    return;
                }
            };
            let summary = match probe.summary() {
                Ok(value) => value,
                Err(error) => {
                    warn!(draft_id = %draft.id, %error, "invalid probe summary");
                    fail_ingest(&bot, &state, &draft, AppError::InvalidMedia.user_message()).await;
                    return;
                }
            };
            let _ = bot.send_message(ChatId(draft.chat_id), format!("Video ready: {summary}.\nNo compression starts until you confirm. Choose a preset or edit settings below.")).await;
            if let Err(error) = crate::bot::send_draft_controls(&bot, &state, &updated).await {
                warn!(draft_id = %draft.id, %error, "could not send draft controls");
            }
            state.finish(&draft.id);
        }
        Err(error) => {
            let message = error.downcast_ref::<AppError>().map_or_else(
                || {
                    let text = error.to_string();
                    if text.contains("HDR") || text.contains("interlaced") {
                        text
                    } else {
                        AppError::InvalidMedia.user_message().to_owned()
                    }
                },
                |known| known.user_message().to_owned(),
            );
            warn!(draft_id = %draft.id, error = %error, "media ingestion failed");
            fail_ingest(&bot, &state, &draft, &message).await;
        }
    }
}

async fn ingest_inner(bot: &Bot, state: &AppState, draft: &Draft) -> Result<(PathBuf, u64, Probe)> {
    let mut cancel = state.cancellation_receiver(&draft.id);
    let _slot = tokio::select! {
        permit = timeout(Duration::from_secs(300), state.ingest_slots.acquire()) => permit.context("ingestion queue wait timed out")??,
        _ = cancel.changed() => bail!(AppError::Cancelled),
    };
    let directory = job_dir(&state.config.work_dir, &draft.id);
    fs::create_dir_all(&directory)
        .await
        .context("could not create private job directory")?;
    set_private_permissions(&directory).await?;
    let input = directory.join("source.bin");
    let file = bot
        .get_file(FileId(draft.file_id.clone()))
        .await
        .context("Telegram getFile failed")?;
    let mut stream = bot.download_file_stream(&file.path);
    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&input)
        .await
        .context("could not create private input file")?;
    let mut received = 0_u64;
    loop {
        let item = tokio::select! {
            item = stream.next() => item,
            changed = cancel.changed() => {
                if changed.is_ok() && *cancel.borrow() { bail!(AppError::Cancelled); }
                continue;
            }
        };
        let Some(chunk) = item else {
            break;
        };
        if *cancel.borrow() {
            bail!(AppError::Cancelled);
        }
        let chunk = chunk.context("Telegram download stream failed")?;
        received = received
            .checked_add(chunk.len() as u64)
            .ok_or(AppError::InputTooLarge)?;
        if received > state.config.max_input_bytes
            || received > state.config.telegram_download_limit_bytes
        {
            bail!(AppError::InputTooLarge);
        }
        output
            .write_all(&chunk)
            .await
            .context("could not write private input")?;
    }
    output.flush().await?;
    drop(output);
    if received == 0 {
        bail!(AppError::InvalidMedia);
    }
    let probe = media::probe_file(&state.config, &input).await?;
    Ok((input, received, probe))
}

async fn fail_ingest(bot: &Bot, state: &AppState, draft: &Draft, message: &str) {
    if let Err(error) = state
        .store
        .set_failed(&draft.id, draft.owner_id, "ingestion_failed")
        .await
    {
        warn!(draft_id = %draft.id, %error, "could not persist ingestion failure");
    }
    let _ = bot.send_message(ChatId(draft.chat_id), message).await;
    let _ = fs::remove_dir_all(job_dir(&state.config.work_dir, &draft.id)).await;
    state.finish(&draft.id);
}

pub async fn process_confirmed(bot: Bot, state: AppState, draft: Draft) {
    let started = Instant::now();
    let input = draft.input_path.as_ref().map(PathBuf::from);
    let directory = job_dir(&state.config.work_dir, &draft.id);
    let output = directory.join("compressed.mp4");
    let Some(input) = input else {
        let _ = state
            .store
            .update_state(&draft.id, draft.owner_id, "failed", Some("missing_input"))
            .await;
        let _ = bot
            .send_message(ChatId(draft.chat_id), AppError::InvalidMedia.user_message())
            .await;
        let _ = fs::remove_dir_all(&directory).await;
        state.finish(&draft.id);
        return;
    };
    let probe = match draft
        .probe_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Probe>(raw).ok())
    {
        Some(value) => value,
        None => {
            let _ = state
                .store
                .update_state(&draft.id, draft.owner_id, "failed", Some("missing_probe"))
                .await;
            let _ = bot
                .send_message(ChatId(draft.chat_id), AppError::InvalidMedia.user_message())
                .await;
            let _ = fs::remove_dir_all(&directory).await;
            state.finish(&draft.id);
            return;
        }
    };
    let mut cancel = state.cancellation_receiver(&draft.id);
    let result = process_inner(
        &bot,
        &state,
        &draft,
        &input,
        &output,
        &probe,
        &mut cancel,
        started,
    )
    .await;
    if let Err(error) = result {
        let known = error.downcast_ref::<AppError>();
        let is_cancelled = known.is_some_and(|value| matches!(value, AppError::Cancelled));
        let uncertain_upload = error.to_string().contains("upload_cancelled_uncertain");
        let user_message = if uncertain_upload {
            "Cancellation arrived during upload. Telegram may already have received the video; check the chat before retrying.".to_owned()
        } else {
            known.map_or_else(|| {
            let text = error.to_string();
            if text.contains("target-size output did not fit") {
                "This size limit wasn't achievable with the selected settings. Try a larger limit, lower resolution, shorter trim, or lower audio bitrate.".to_owned()
            } else { AppError::EncodeFailed.user_message().to_owned() }
        }, |value| value.user_message().to_owned())
        };
        let next = if uncertain_upload {
            "uncertain_delivery"
        } else if is_cancelled {
            "cancelled"
        } else {
            "failed"
        };
        let code = if uncertain_upload {
            "telegram_upload_cancelled_uncertain"
        } else if is_cancelled {
            "cancelled"
        } else {
            "processing_failed"
        };
        let _ = state
            .store
            .update_state(&draft.id, draft.owner_id, next, Some(code))
            .await;
        let _ = bot.send_message(ChatId(draft.chat_id), user_message).await;
        warn!(draft_id = %draft.id, error = %error, "job did not complete");
    }
    let _ = fs::remove_dir_all(&directory).await;
    state.finish(&draft.id);
}

#[allow(clippy::too_many_arguments)]
async fn process_inner(
    bot: &Bot,
    state: &AppState,
    draft: &Draft,
    input: &Path,
    output: &Path,
    probe: &Probe,
    cancel: &mut watch::Receiver<bool>,
    started: Instant,
) -> Result<()> {
    let _slot = tokio::select! {
        permit = timeout(Duration::from_secs(600), state.encode_slots.acquire()) => permit.context("encoding queue wait timed out")??,
        _ = cancel.changed() => bail!(AppError::Cancelled),
    };
    state
        .store
        .update_state(&draft.id, draft.owner_id, "encoding", None)
        .await?;
    let _ = bot
        .send_message(
            ChatId(draft.chat_id),
            "Queued. Compression is starting; use /cancel to stop this job.",
        )
        .await;
    let encode_result = timeout(
        state.config.max_process_time,
        media::encode(&state.config, input, output, probe, &draft.settings, cancel),
    )
    .await;
    match encode_result {
        Ok(result) => result?,
        Err(_) => bail!(AppError::Timeout),
    }
    if *cancel.borrow() {
        bail!(AppError::Cancelled);
    }
    state
        .store
        .update_state(&draft.id, draft.owner_id, "verifying", None)
        .await?;
    let bytes = media::verify_output(&state.config, output, probe, &draft.settings).await?;
    if *cancel.borrow() {
        bail!(AppError::Cancelled);
    }
    state
        .store
        .update_state(&draft.id, draft.owner_id, "uploading", None)
        .await?;
    let source_bytes = draft.input_bytes.unwrap_or(0);
    let duration = probe.duration_seconds().unwrap_or_default();
    let savings = source_bytes.saturating_sub(bytes);
    let saved_percent = savings
        .saturating_mul(100)
        .checked_div(source_bytes)
        .unwrap_or_default();
    let caption = format!(
        "{} → {} ({} → {}, {:.1}s)",
        human_bytes(source_bytes),
        human_bytes(bytes),
        probe.summary()?,
        settings_description(&draft.settings),
        duration
    );
    let caption = if bytes < source_bytes {
        format!("{caption}\nSaved {saved_percent}% of the original size.")
    } else {
        format!("{caption}\nThis output is larger than the original; no size saving is claimed.")
    };
    let delivery = tokio::select! {
        result = timeout(Duration::from_secs(900), async {
            let input_file = InputFile::file(output).file_name("tycompress.mp4");
            if draft.settings.delivery_as_document {
                bot.send_document(ChatId(draft.chat_id), input_file).caption(caption).await
            } else {
                bot.send_video(ChatId(draft.chat_id), input_file).caption(caption).supports_streaming(true).await
            }
        }) => result,
        changed = cancel.changed() => {
            if changed.is_ok() && *cancel.borrow() {
                state.store.update_state(&draft.id, draft.owner_id, "uncertain_delivery", Some("telegram_upload_cancelled_uncertain")).await?;
                bail!("upload_cancelled_uncertain");
            }
            bail!(AppError::Cancelled);
        }
    };
    let delivered = match delivery {
        Ok(Ok(message)) => message,
        Ok(Err(error)) => {
            state
                .store
                .update_state(
                    &draft.id,
                    draft.owner_id,
                    "uncertain_delivery",
                    Some("telegram_upload_uncertain"),
                )
                .await?;
            bail!("Telegram upload outcome is uncertain: {error}");
        }
        Err(_) => {
            state
                .store
                .update_state(
                    &draft.id,
                    draft.owner_id,
                    "uncertain_delivery",
                    Some("telegram_upload_timeout"),
                )
                .await?;
            bail!("Telegram upload timed out; delivery may have succeeded");
        }
    };
    state
        .store
        .record_delivery(
            &draft.id,
            draft.owner_id,
            bytes,
            delivered.id.0,
            None,
            started.elapsed().as_millis().min(u64::MAX as u128) as u64,
        )
        .await?;
    info!(draft_id = %draft.id, input_bytes = source_bytes, output_bytes = bytes, "verified output delivered");
    Ok(())
}

fn settings_description(settings: &Settings) -> String {
    let resolution = match settings.resolution {
        Resolution::Source => "source",
        Resolution::P1080 => "up to 1080p",
        Resolution::P720 => "up to 720p",
        Resolution::P480 => "up to 480p",
        Resolution::P360 => "up to 360p",
    };
    match settings.mode {
        RateMode::Quality => format!(
            "CRF {}, {}, {}",
            settings.crf,
            settings.speed.as_str(),
            resolution
        ),
        RateMode::TargetSize => format!(
            "max {} (estimate), {}, {}",
            human_bytes(settings.target_bytes.unwrap_or(0)),
            settings.speed.as_str(),
            resolution
        ),
    }
}

pub fn human_bytes(bytes: u64) -> String {
    if bytes >= 1_000_000 {
        format!("{:.1} MB", bytes as f64 / 1_000_000.0)
    } else if bytes >= 1_000 {
        format!("{:.1} KB", bytes as f64 / 1_000.0)
    } else {
        format!("{bytes} B")
    }
}

fn job_dir(work_dir: &Path, draft_id: &str) -> PathBuf {
    work_dir.join(draft_id)
}

async fn set_private_permissions(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).await?;
    }
    Ok(())
}

pub async fn verify_work_dir(path: &Path) -> Result<()> {
    fs::create_dir_all(path)
        .await
        .context("could not create WORK_DIR")?;
    let probe = path.join(".tycompress-write-check");
    fs::write(&probe, b"ok")
        .await
        .context("WORK_DIR is not writable")?;
    fs::remove_file(probe).await?;
    Ok(())
}

pub fn cleanup_orphan_directories(work_dir: &Path, live_ids: &[String]) -> Result<usize> {
    let mut removed = 0;
    if !work_dir.exists() {
        return Ok(removed);
    }
    for entry in std::fs::read_dir(work_dir).context("could not inspect WORK_DIR")? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        if !file_type.is_dir() || file_type.is_symlink() {
            continue;
        }
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if !live_ids.iter().any(|id| id == &name) && Uuid::parse_str(&name.replace('-', "")).is_ok()
        {
            std::fs::remove_dir_all(entry.path())
                .context("could not clean orphaned job directory")?;
            removed += 1;
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_format_uses_decimal_units() {
        assert_eq!(human_bytes(1_000_000), "1.0 MB");
        assert_eq!(human_bytes(512), "512 B");
    }
}
