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
    config::Config,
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
    jobs::verify_work_dir(&config.work_dir).await?;
    media::check_capabilities(&config).await.context("required FFmpeg capabilities are unavailable; install FFmpeg with libx264, AAC, MP4 muxer, scale filter, and ffprobe")?;

    let store = Store::open(&config.database_url).await?;
    store.recover_after_restart().await?;
    let orphan_count = jobs::cleanup_orphan_directories(&config.work_dir, &[])?;
    if orphan_count > 0 {
        info!(
            orphan_count,
            "removed orphaned work directories during startup"
        );
    }

    let bot = Bot::new(config.bot_token.clone());
    let me = bot
        .get_me()
        .await
        .context("Telegram authentication/connectivity check failed")?;
    let username = me.user.username.clone().unwrap_or_else(|| "bot".into());
    bot::register_commands(&bot).await?;
    let state = AppState::new(config.clone(), store, username.clone());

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
    let mut dispatcher = Dispatcher::builder(bot, bot::schema())
        .dependencies(dptree::deps![state.clone()])
        .build();
    let dispatcher = dispatcher.dispatch();
    tokio::pin!(dispatcher);
    tokio::select! {
        _ = &mut dispatcher => { info!("Telegram dispatcher stopped"); }
        _ = shutdown_signal() => {
            info!("shutdown signal received; stopping new polling and signalling workers to cancel");
            state.cancel_all();
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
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
