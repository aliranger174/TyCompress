use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use teloxide::{
    RequestError,
    net::Download,
    prelude::*,
    types::{FileId, InputFile, MessageId},
};
use tokio::{
    fs::{self, OpenOptions},
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{Notify, Semaphore, watch},
    task::JoinSet,
    time::timeout,
};
use tracing::{info, warn};
use uuid::Uuid;

use crate::{
    config::{Config, TelegramApiMode},
    disk_quota::WorkDiskBudget,
    domain::{RateMode, Resolution, Settings},
    error::AppError,
    media::{self, Probe},
    storage::{Draft, Store},
    telegram::retry_after,
};

const PROGRESS_UPDATE_INTERVAL: Duration = Duration::from_secs(15);

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub bot_username: Arc<String>,
    pub store: Store,
    pub ingest_slots: Arc<Semaphore>,
    pub encode_slots: Arc<Semaphore>,
    pub upload_slots: Arc<Semaphore>,
    pub disk_budget: WorkDiskBudget,
    pub cancellations: Arc<Mutex<HashMap<String, watch::Sender<bool>>>>,
    queue_changed: Arc<Notify>,
    queue_shutdown: watch::Sender<bool>,
}

impl AppState {
    pub fn new(
        config: Config,
        store: Store,
        bot_username: String,
        disk_budget: WorkDiskBudget,
    ) -> Self {
        let (queue_shutdown, _) = watch::channel(false);
        Self {
            ingest_slots: Arc::new(Semaphore::new(config.ingest_concurrency)),
            encode_slots: Arc::new(Semaphore::new(config.encode_concurrency)),
            upload_slots: Arc::new(Semaphore::new(config.upload_concurrency)),
            config: Arc::new(config),
            bot_username: Arc::new(bot_username),
            store,
            disk_budget,
            cancellations: Arc::new(Mutex::new(HashMap::new())),
            queue_changed: Arc::new(Notify::new()),
            queue_shutdown,
        }
    }

    pub fn notify_queue(&self) {
        self.queue_changed.notify_one();
    }

    pub fn stop_queue(&self) {
        let _ = self.queue_shutdown.send(true);
        self.queue_changed.notify_waiters();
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

pub async fn run_queue_dispatcher(bot: Bot, state: AppState) -> Result<()> {
    let mut shutdown = state.queue_shutdown.subscribe();
    let mut workers = JoinSet::new();
    let mut worker_jobs = HashMap::<tokio::task::Id, (String, i64, i64)>::new();
    let max_claimed = state
        .config
        .encode_concurrency
        .checked_add(state.config.upload_concurrency)
        .context("combined encode and upload concurrency overflows")?;
    let mut maintenance = tokio::time::interval(Duration::from_secs(30));
    maintenance.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        if *shutdown.borrow() {
            break;
        }

        while workers.len() < max_claimed {
            let draft = match state.store.claim_next_job(max_claimed).await {
                Ok(Some(draft)) => draft,
                Ok(None) => break,
                Err(error) => {
                    warn!(%error, "could not claim queued job");
                    break;
                }
            };
            let cancel = state.cancellation_receiver(&draft.id);
            if !state
                .store
                .start_queued_job(&draft.id, draft.owner_id)
                .await?
            {
                state.store.release_job_claim(&draft.id).await?;
                state.finish(&draft.id);
                continue;
            }
            let worker_bot = bot.clone();
            let worker_state = state.clone();
            let job_id = draft.id.clone();
            let owner_id = draft.owner_id;
            let chat_id = draft.chat_id;
            let task_id = workers
                .spawn(async move {
                    process_confirmed(worker_bot, worker_state, draft, cancel).await;
                })
                .id();
            worker_jobs.insert(task_id, (job_id, owner_id, chat_id));
        }

        tokio::select! {
            _ = state.queue_changed.notified() => {}
            joined = workers.join_next_with_id(), if !workers.is_empty() => {
                match joined {
                    Some(Ok((task_id, _))) => { worker_jobs.remove(&task_id); }
                    Some(Err(error)) => {
                        let task_id = error.id();
                        warn!(%error, "job worker task panicked");
                        if let Some((job_id, owner_id, chat_id)) = worker_jobs.remove(&task_id) {
                            let recovered_state = match state.store.recover_worker_panic(&job_id, owner_id).await {
                                Ok(value) => value,
                                Err(store_error) => {
                                    warn!(draft_id = %job_id, %store_error, "could not persist recovery after worker panic");
                                    None
                                }
                            };
                            if let Err(cleanup_error) = cleanup_job_files(&state, &job_id).await {
                                if cleanup_error.kind() != std::io::ErrorKind::NotFound {
                                    warn!(draft_id = %job_id, %cleanup_error, "could not remove files after worker panic");
                                }
                            }
                            state.finish(&job_id);
                            let message = match recovered_state.as_deref() {
                                Some("completed") => "The job finished and Telegram accepted the video. Its working files were cleaned up.",
                                Some("uncertain_delivery") => "The job stopped during upload. Telegram may already have received the video, so check this chat before retrying. Its working files were cleaned up.",
                                Some("cancelled") => "The job was cancelled and its working files were removed.",
                                _ => "This job stopped unexpectedly. Its working files were removed; please send the video again to retry.",
                            };
                            let _ = bot.send_message(ChatId(chat_id), message).await;
                        }
                    }
                    None => {}
                }
            }
            _ = maintenance.tick() => {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs()
                    .min(i64::MAX as u64) as i64;
                match state.store.expire_old(now).await {
                    Ok(expired) => {
                        for id in expired {
                            if Uuid::parse_str(&id).is_ok() {
                                if let Err(error) = cleanup_job_files(&state, &id).await {
                                    if error.kind() != std::io::ErrorKind::NotFound {
                                        warn!(draft_id = %id, %error, "could not remove expired job files");
                                    }
                                }
                            }
                        }
                    }
                    Err(error) => warn!(%error, "could not expire old drafts and callback tokens"),
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }

    state.cancel_all();
    while let Some(joined) = workers.join_next().await {
        if let Err(error) = joined {
            warn!(%error, "job worker task failed during shutdown");
        }
    }
    Ok(())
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
                return;
            }
            let updated = match state.store.get_draft(&draft.id, draft.owner_id).await {
                Ok(Some(value)) => value,
                Ok(None) => {
                    if let Err(error) = cleanup_job_files(&state, &draft.id).await {
                        warn!(draft_id = %draft.id, %error, "could not remove files for deleted ingested draft");
                    }
                    state.finish(&draft.id);
                    return;
                }
                Err(error) => {
                    warn!(draft_id = %draft.id, %error, "failed to reload ingested draft");
                    if let Err(cleanup_error) = cleanup_job_files(&state, &draft.id).await {
                        warn!(draft_id = %draft.id, %cleanup_error, "could not remove files after ingestion state reload failed");
                    }
                    state.finish(&draft.id);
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
            warn!(draft_id = %draft.id, error = %redact_token(&format!("{error:#}"), &state.config.bot_token), "media ingestion failed");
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
    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&input)
        .await
        .context("could not create private input file")?;
    let received = match state.config.telegram_api_mode {
        TelegramApiMode::Local => {
            let root = state
                .config
                .telegram_local_file_root
                .as_deref()
                .context("local Bot API file root is not configured")?;
            let source = crate::local_api::open_file_beneath_root(root, Path::new(&file.path))?;
            let mut source = fs::File::from_std(source);
            let mut buffer = vec![0_u8; 64 * 1024];
            let mut received = 0_u64;
            loop {
                let count = tokio::select! {
                    result = source.read(&mut buffer) => result.context("could not read local Bot API file")?,
                    changed = cancel.changed() => {
                        if changed.is_ok() && *cancel.borrow() { bail!(AppError::Cancelled); }
                        continue;
                    }
                };
                if count == 0 {
                    break;
                }
                if *cancel.borrow() {
                    bail!(AppError::Cancelled);
                }
                received = received
                    .checked_add(count as u64)
                    .ok_or(AppError::InputTooLarge)?;
                if received > state.config.max_input_bytes
                    || received > state.config.telegram_download_limit_bytes
                {
                    bail!(AppError::InputTooLarge);
                }
                output
                    .write_all(&buffer[..count])
                    .await
                    .context("could not copy local Bot API file into private job storage")?;
            }
            received
        }
        TelegramApiMode::Cloud => {
            if Path::new(&file.path).is_absolute() {
                bail!("cloud Bot API returned an unexpected local file path");
            }
            let mut stream = bot.download_file_stream(&file.path);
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
            received
        }
    };
    output.flush().await?;
    drop(output);
    if received == 0 {
        bail!(AppError::InvalidMedia);
    }
    state
        .disk_budget
        .resize_job(&draft.id, received)
        .map_err(|error| {
            warn!(draft_id = %draft.id, %error, "could not reconcile downloaded input with work-disk budget");
            anyhow::anyhow!(AppError::WorkDiskFull)
        })?;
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
    if let Err(error) = cleanup_job_files(state, &draft.id).await {
        warn!(draft_id = %draft.id, %error, "could not remove failed ingestion files");
    }
    state.finish(&draft.id);
}

pub async fn process_confirmed(
    bot: Bot,
    state: AppState,
    draft: Draft,
    mut cancel: watch::Receiver<bool>,
) {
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
        if let Err(error) = cleanup_job_files(&state, &draft.id).await {
            warn!(draft_id = %draft.id, %error, "could not remove files for job with missing input");
        }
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
            if let Err(error) = cleanup_job_files(&state, &draft.id).await {
                warn!(draft_id = %draft.id, %error, "could not remove files for job with invalid probe data");
            }
            state.finish(&draft.id);
            return;
        }
    };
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
        let telegram_rejected = error.to_string().contains("telegram_rejected");
        let delivery_state_uncertain = error.to_string().contains("upload_cancelled_uncertain")
            || error.to_string().contains("delivery_recording_uncertain");
        let user_message = if error.to_string().contains("delivery_recording_uncertain") {
            "Telegram accepted the video, but I couldn't save its delivery record. Check this chat before retrying; the job may not appear as completed in /status.".to_owned()
        } else if error.to_string().contains("upload_cancelled_uncertain") {
            "Cancellation arrived during upload. Telegram may already have received the video; check the chat before retrying.".to_owned()
        } else if telegram_rejected {
            "Telegram rejected the upload. Check that the bot can still send to your chat, then try again later.".to_owned()
        } else {
            known.map_or_else(|| {
            let text = error.to_string();
            if text.contains("target-size output did not fit") {
                "This size limit wasn't achievable with the selected settings. Try a larger limit, lower resolution, shorter trim, or lower audio bitrate.".to_owned()
            } else { AppError::EncodeFailed.user_message().to_owned() }
        }, |value| value.user_message().to_owned())
        };
        let next = if delivery_state_uncertain {
            "uncertain_delivery"
        } else if is_cancelled {
            "cancelled"
        } else {
            "failed"
        };
        let code = if error.to_string().contains("delivery_recording_uncertain") {
            "telegram_delivery_record_uncertain"
        } else if error.to_string().contains("upload_cancelled_uncertain") {
            "telegram_upload_cancelled_uncertain"
        } else if telegram_rejected {
            "telegram_rejected"
        } else if known.is_some_and(|value| matches!(value, AppError::WorkDiskFull)) {
            "work_disk_full"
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
        warn!(draft_id = %draft.id, error = %redact_token(&format!("{error:#}"), &state.config.bot_token), "job did not complete");
    }
    if let Err(error) = cleanup_job_files(&state, &draft.id).await {
        warn!(draft_id = %draft.id, %error, "could not remove terminal job files");
    }
    state.finish(&draft.id);
}

struct JobProgress {
    phase: watch::Sender<String>,
    _task: tokio::task::JoinHandle<()>,
}

impl JobProgress {
    async fn start(bot: &Bot, chat_id: ChatId) -> Option<Self> {
        let initial_phase = "Compression is starting.".to_owned();
        let initial_text = progress_text(&initial_phase, Duration::ZERO);
        let message = match retry_after(|| async {
            bot.send_message(chat_id, initial_text.clone()).await
        })
        .await
        {
            Ok(message) => message,
            Err(error) => {
                warn!(%error, "could not create Telegram progress message; continuing without live updates");
                return None;
            }
        };
        let started = Instant::now();
        let (phase, updates) = watch::channel(initial_phase);
        let task_bot = bot.clone();
        let task = tokio::spawn(async move {
            run_progress_updates(task_bot, chat_id, message.id, updates, started).await;
        });
        Some(Self { phase, _task: task })
    }

    fn set_phase(&self, phase: &str) {
        self.phase.send_replace(phase.to_owned());
    }
}

fn progress_text(phase: &str, elapsed: Duration) -> String {
    let seconds = elapsed.as_secs();
    format!("{phase}\nElapsed: {:02}:{:02}", seconds / 60, seconds % 60)
}

async fn run_progress_updates(
    bot: Bot,
    chat_id: ChatId,
    message_id: MessageId,
    mut updates: watch::Receiver<String>,
    started: Instant,
) {
    let mut phase = updates.borrow().clone();
    let mut last_text = progress_text(&phase, Duration::ZERO);
    let mut interval = tokio::time::interval_at(
        tokio::time::Instant::now() + PROGRESS_UPDATE_INTERVAL,
        PROGRESS_UPDATE_INTERVAL,
    );
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            changed = updates.changed() => {
                if changed.is_err() {
                    break;
                }
                phase = updates.borrow().clone();
            }
            _ = interval.tick() => {}
        }
        let text = progress_text(&phase, started.elapsed());
        if text == last_text {
            continue;
        }
        match retry_after(|| async {
            bot.edit_message_text(chat_id, message_id, text.clone())
                .await
        })
        .await
        {
            Ok(_) => last_text = text,
            Err(error) => {
                warn!(%error, "could not update Telegram progress message");
                return;
            }
        }
    }
    let final_text = progress_text(&phase, started.elapsed());
    if final_text != last_text
        && let Err(error) = retry_after(|| async {
            bot.edit_message_text(chat_id, message_id, final_text.clone())
                .await
        })
        .await
    {
        warn!(%error, "could not finish Telegram progress message");
    }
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
    let encode_slot = tokio::select! {
        permit = timeout(Duration::from_secs(600), state.encode_slots.acquire()) => permit.context("encoding queue wait timed out")??,
        _ = cancel.changed() => bail!(AppError::Cancelled),
    };
    let output_limit = state
        .config
        .max_output_bytes
        .min(state.config.telegram_upload_limit_bytes);
    let scratch_reserve = if draft.settings.mode == RateMode::TargetSize {
        state.config.work_disk_encode_scratch_bytes
    } else {
        0
    };
    let reservation_bytes = output_limit
        .checked_add(scratch_reserve)
        .ok_or_else(|| anyhow::anyhow!(AppError::WorkDiskFull))?;
    let output_reservation = state
        .disk_budget
        .reserve_output(&draft.id, reservation_bytes)
        .map_err(|error| {
            warn!(draft_id = %draft.id, %error, "work-disk admission rejected output reservation");
            anyhow::anyhow!(AppError::WorkDiskFull)
        })?;
    state
        .store
        .update_state(&draft.id, draft.owner_id, "encoding", None)
        .await?;
    let progress = JobProgress::start(bot, ChatId(draft.chat_id)).await;
    if let Some(progress) = &progress {
        progress.set_phase("Compression is running; use /cancel to stop this job.");
    }
    let mut encode_cancel = cancel.clone();
    let encode = media::encode(
        &state.config,
        input,
        output,
        probe,
        &draft.settings,
        &mut encode_cancel,
    );
    tokio::pin!(encode);
    tokio::select! {
        biased;
        result = &mut encode => result?,
        _ = tokio::time::sleep(state.config.max_process_time) => {
            // Let run_ffmpeg observe cancellation and terminate/reap its entire process group.
            state.cancel(&draft.id);
            let _ = timeout(Duration::from_secs(5), &mut encode).await;
            bail!(AppError::Timeout);
        }
    }
    if *cancel.borrow() {
        bail!(AppError::Cancelled);
    }
    if let Some(progress) = &progress {
        progress.set_phase("Compression complete. Verifying the output.");
    }
    state
        .store
        .update_state(&draft.id, draft.owner_id, "verifying", None)
        .await?;
    let bytes = media::verify_output(&state.config, output, probe, &draft.settings).await?;
    if *cancel.borrow() {
        bail!(AppError::Cancelled);
    }
    output_reservation
        .commit_to_job(&draft.id, bytes)
        .map_err(|error| {
            warn!(draft_id = %draft.id, %error, "could not commit encoded output to work-disk accounting");
            anyhow::anyhow!(AppError::WorkDiskFull)
        })?;
    if let Some(progress) = &progress {
        progress.set_phase("Output verified. Waiting for an upload slot.");
    }
    drop(encode_slot);
    let _upload_slot = tokio::select! {
        permit = timeout(Duration::from_secs(600), state.upload_slots.acquire()) => permit.context("upload queue wait timed out")??,
        _ = cancel.changed() => bail!(AppError::Cancelled),
    };
    if *cancel.borrow() {
        bail!(AppError::Cancelled);
    }
    state
        .store
        .update_state(&draft.id, draft.owner_id, "uploading", None)
        .await?;
    if let Some(progress) = &progress {
        progress.set_phase("Output verified. Uploading to Telegram.");
    }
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
        result = timeout(
            Duration::from_secs(900),
            send_output_with_retry(
                bot,
                ChatId(draft.chat_id),
                output,
                &caption,
                draft.settings.delivery_as_document,
            ),
        ) => result,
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
        Ok(Err(error)) if is_telegram_rejection(&error) => {
            state
                .store
                .update_state(
                    &draft.id,
                    draft.owner_id,
                    "failed",
                    Some("telegram_rejected"),
                )
                .await?;
            bail!("telegram_rejected: {error}");
        }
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
    if let Err(error) = state
        .store
        .record_delivery(
            &draft.id,
            draft.owner_id,
            bytes,
            delivered.id.0,
            None,
            started.elapsed().as_millis().min(u64::MAX as u128) as u64,
        )
        .await
    {
        match state.store.job_state(&draft.id, draft.owner_id).await {
            Ok(Some(current)) if current == "completed" => {
                info!(draft_id = %draft.id, input_bytes = source_bytes, output_bytes = bytes, "Telegram accepted and the delivery record is complete");
                return Ok(());
            }
            _ => {
                let _ = state
                    .store
                    .update_state(
                        &draft.id,
                        draft.owner_id,
                        "uncertain_delivery",
                        Some("telegram_delivery_record_uncertain"),
                    )
                    .await;
                warn!(draft_id = %draft.id, error = %error, "Telegram accepted the output but its delivery record could not be saved");
                bail!("delivery_recording_uncertain");
            }
        }
    }
    info!(draft_id = %draft.id, input_bytes = source_bytes, output_bytes = bytes, "verified output delivered");
    if let Some(progress) = &progress {
        progress.set_phase("Delivery complete.");
    }
    Ok(())
}

async fn send_output_with_retry(
    bot: &Bot,
    chat_id: ChatId,
    output: &Path,
    caption: &str,
    as_document: bool,
) -> std::result::Result<Message, teloxide::RequestError> {
    if as_document {
        retry_after(|| async {
            bot.send_document(chat_id, InputFile::file(output).file_name("tycompress.mp4"))
                .caption(caption.to_owned())
                .await
        })
        .await
    } else {
        retry_after(|| async {
            bot.send_video(chat_id, InputFile::file(output).file_name("tycompress.mp4"))
                .caption(caption.to_owned())
                .supports_streaming(true)
                .await
        })
        .await
    }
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

pub async fn cleanup_job_files(state: &AppState, draft_id: &str) -> std::io::Result<()> {
    if Uuid::parse_str(draft_id).is_err() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "invalid job identifier for work-directory cleanup",
        ));
    }
    let directory = job_dir(&state.config.work_dir, draft_id);
    match fs::remove_dir_all(&directory).await {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            match media::directory_bytes(&directory).await {
                Ok(bytes) => {
                    if let Err(accounting_error) =
                        state.disk_budget.reconcile_job_usage(draft_id, bytes)
                    {
                        warn!(draft_id = %draft_id, %accounting_error, "could not account for files left after cleanup failure");
                    }
                }
                Err(accounting_error) => {
                    warn!(draft_id = %draft_id, %accounting_error, "could not measure files left after cleanup failure");
                }
            }
            return Err(error);
        }
    }
    state.disk_budget.release_job(draft_id);
    Ok(())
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

fn redact_token(error: &str, token: &str) -> String {
    if token.is_empty() {
        error.to_owned()
    } else {
        error.replace(token, "[REDACTED]")
    }
}

fn is_telegram_rejection(error: &RequestError) -> bool {
    matches!(
        error,
        RequestError::Api(_) | RequestError::MigrateToChatId(_) | RequestError::RetryAfter(_)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_format_uses_decimal_units() {
        assert_eq!(human_bytes(1_000_000), "1.0 MB");
        assert_eq!(human_bytes(512), "512 B");
    }

    #[test]
    fn progress_text_reports_phase_and_elapsed_time_without_claiming_percent_complete() {
        assert_eq!(
            progress_text("Uploading to Telegram.", Duration::from_secs(65)),
            "Uploading to Telegram.\nElapsed: 01:05"
        );
    }

    #[test]
    fn exhausted_retry_after_is_a_definite_telegram_rejection() {
        let error = RequestError::RetryAfter(teloxide::types::Seconds::from_seconds(0));
        assert!(is_telegram_rejection(&error));
    }
}
