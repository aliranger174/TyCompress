use std::{
    fs::{self, OpenOptions},
    path::Path,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use axum::{Router, routing::get};
use fs2::FileExt;
use teloxide::prelude::*;
use tokio::{net::TcpListener, signal};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use tycompress::{
    bot,
    config::{Config, TelegramApiMode},
    disk_quota::WorkDiskBudget,
    jobs::{self, AppState},
    media,
    storage::Store,
};

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();
    init_tracing()?;
    let config = Config::from_env()?;
    prepare_paths(&config)?;
    let _single_instance = acquire_lock(&config.lock_file)?;
    if config.telegram_api_mode == TelegramApiMode::Local {
        let root = config
            .telegram_local_file_root
            .as_deref()
            .context("TELEGRAM_LOCAL_FILE_ROOT is required in local API mode")?;
        tycompress::local_api::validate_file_root(root)?;
    }
    jobs::verify_work_dir(&config.work_dir).await?;
    media::check_capabilities(&config).await.context("required FFmpeg capabilities are unavailable; install FFmpeg with libx264, AAC, MP4 muxer, scale filter, and ffprobe")?;

    let store = Store::open(&config.database_url).await?;
    store.recover_after_restart().await?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .min(i64::MAX as u64) as i64;
    let expired = store.expire_old(now).await?;
    for id in expired {
        if uuid::Uuid::parse_str(&id).is_ok() {
            if let Err(error) = tokio::fs::remove_dir_all(config.work_dir.join(&id)).await {
                if error.kind() != std::io::ErrorKind::NotFound {
                    warn!(draft_id = %id, %error, "could not remove expired job files at startup");
                }
            }
        }
    }
    let live_work_ids = store.live_work_ids().await?;
    let orphan_count = jobs::cleanup_orphan_directories(&config.work_dir, &live_work_ids)?;
    if orphan_count > 0 {
        info!(
            orphan_count,
            "removed orphaned work directories during startup"
        );
    }
    let disk_budget = WorkDiskBudget::scan_with_safety_margin(
        &config.work_dir,
        config.work_disk_safety_margin_bytes,
    )?;
    info!(
        used_bytes = disk_budget.used_bytes(),
        limit_bytes = disk_budget.limit_bytes(),
        "work-disk budget initialized from retained files and available space"
    );

    let bot = Bot::new(config.bot_token.clone()).set_api_url(config.telegram_api_url.clone());
    let me = bot
        .get_me()
        .await
        .map_err(|_| anyhow::anyhow!("Telegram authentication/connectivity check failed"))?;
    let username = me.user.username.clone().unwrap_or_else(|| "bot".into());
    bot::register_commands(&bot)
        .await
        .map_err(|_| anyhow::anyhow!("Telegram could not register bot commands"))?;
    let state = AppState::new(config.clone(), store, username.clone(), disk_budget);

    let health_listener = TcpListener::bind(&config.health_addr)
        .await
        .context("could not bind health endpoint")?;
    let health = Router::new().route("/healthz", get(|| async { "ok" }));
    tokio::spawn(async move {
        if let Err(error) = axum::serve(health_listener, health).await {
            warn!(%error, "health endpoint stopped");
        }
    });

    info!(bot = %username, "TyCompress ready; polling Telegram updates");
    let mut dispatcher = Dispatcher::builder(bot.clone(), bot::schema())
        .dependencies(dptree::deps![state.clone()])
        .build();
    let dispatcher = dispatcher.dispatch();
    tokio::pin!(dispatcher);
    let mut queue_dispatcher = tokio::spawn(jobs::run_queue_dispatcher(bot.clone(), state.clone()));
    tokio::select! {
        _ = &mut dispatcher => info!("Telegram dispatcher stopped"),
        result = &mut queue_dispatcher => {
            match result {
                Ok(Ok(())) => warn!("job dispatcher stopped unexpectedly"),
                Ok(Err(error)) => warn!(%error, "job dispatcher stopped with an error"),
                Err(error) => warn!(%error, "job dispatcher task failed"),
            }
        }
        _ = shutdown_signal() => {
            info!("shutdown signal received; stopping new polling and signalling workers to cancel");
        }
    }
    state.stop_queue();
    state.cancel_all();
    if tokio::time::timeout(Duration::from_secs(10), &mut queue_dispatcher)
        .await
        .is_err()
    {
        warn!("job workers exceeded shutdown grace period; terminating remaining workers");
        queue_dispatcher.abort();
        let _ = queue_dispatcher.await;
    }
    Ok(())
}

fn init_tracing() -> Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .json()
        .try_init()
        .map_err(|error| anyhow::anyhow!("could not initialize structured logging: {error}"))?;
    Ok(())
}

fn prepare_paths(config: &Config) -> Result<()> {
    for path in [
        config.work_dir.as_path(),
        config.lock_file.parent().unwrap_or(Path::new(".")),
    ] {
        fs::create_dir_all(path)
            .with_context(|| format!("could not create directory {}", path.display()))?;
    }
    Ok(())
}

fn acquire_lock(path: &Path) -> Result<OpenOptionsLock> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .with_context(|| format!("could not open process lock {}", path.display()))?;
    if file.try_lock_exclusive().is_err() {
        bail!(
            "another TyCompress process appears to be using this database/work directory; only one instance may run per storage volume"
        );
    }
    Ok(OpenOptionsLock(file))
}

struct OpenOptionsLock(std::fs::File);

impl Drop for OpenOptionsLock {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.0);
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate = match signal::unix::signal(signal::unix::SignalKind::terminate()) {
            Ok(signal) => signal,
            Err(_) => return,
        };
        tokio::select! {
            _ = signal::ctrl_c() => {},
            _ = terminate.recv() => {},
        }
    }
    #[cfg(not(unix))]
    {
        let _ = signal::ctrl_c().await;
    }
}
