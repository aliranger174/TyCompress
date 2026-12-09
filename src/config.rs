use std::{env, path::PathBuf, str::FromStr, time::Duration};

use anyhow::{Context, Result, bail};

#[derive(Clone, Debug)]
pub struct Config {
    pub bot_token: String,
    pub database_url: String,
    pub work_dir: PathBuf,
    pub lock_file: PathBuf,
    pub ffmpeg_bin: PathBuf,
    pub ffprobe_bin: PathBuf,
    pub telegram_download_limit_bytes: u64,
    pub telegram_upload_limit_bytes: u64,
    pub max_input_bytes: u64,
    pub max_output_bytes: u64,
    pub max_drafts_per_user: usize,
    pub max_queue: usize,
    pub ingest_concurrency: usize,
    pub encode_concurrency: usize,
    pub ffmpeg_threads: usize,
    pub max_duration: Duration,
    pub max_pixels: u64,
    pub max_process_time: Duration,
    pub draft_retention: Duration,
    pub result_retention: Duration,
    pub health_addr: String,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let bot_token = required("TELOXIDE_TOKEN")?;
        let config = Self {
            bot_token,
            database_url: value("DATABASE_URL", "sqlite://./data/tycompress.sqlite?mode=rwc")?,
            work_dir: PathBuf::from(value("WORK_DIR", "./work")?),
            lock_file: PathBuf::from(value("LOCK_FILE", "./data/tycompress.lock")?),
            ffmpeg_bin: PathBuf::from(value("FFMPEG_BIN", "ffmpeg")?),
            ffprobe_bin: PathBuf::from(value("FFPROBE_BIN", "ffprobe")?),
            telegram_download_limit_bytes: number("TELEGRAM_DOWNLOAD_LIMIT_BYTES", 20_000_000_u64)?,
            telegram_upload_limit_bytes: number("TELEGRAM_UPLOAD_LIMIT_BYTES", 50_000_000_u64)?,
            max_input_bytes: number("APP_MAX_INPUT_BYTES", 20_000_000_u64)?,
            max_output_bytes: number("APP_MAX_OUTPUT_BYTES", 50_000_000_u64)?,
            max_drafts_per_user: number("MAX_DRAFTS_PER_USER", 3_usize)?,
            max_queue: number("MAX_QUEUE", 8_usize)?,
            ingest_concurrency: number("INGEST_CONCURRENCY", 2_usize)?,
            encode_concurrency: number("ENCODE_CONCURRENCY", 1_usize)?,
            ffmpeg_threads: number("FFMPEG_THREADS", 2_usize)?,
            max_duration: Duration::from_secs(number("MAX_DURATION_SECONDS", 7200_u64)?),
            max_pixels: number("MAX_PIXELS", 33_177_600_u64)?,
            max_process_time: Duration::from_secs(number("MAX_PROCESS_SECONDS", 14_400_u64)?),
            draft_retention: Duration::from_secs(
                number("DRAFT_RETENTION_HOURS", 24_u64)?.saturating_mul(3600),
            ),
            result_retention: Duration::from_secs(
                number("RESULT_RETENTION_MINUTES", 30_u64)?.saturating_mul(60),
            ),
            health_addr: value("HEALTH_ADDR", "127.0.0.1:8080")?,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        if self.bot_token.trim().is_empty() || self.bot_token == "replace-me" {
            bail!("TELOXIDE_TOKEN must be set to a real BotFather token");
        }
        if self.max_input_bytes == 0 || self.max_output_bytes == 0 {
            bail!("application input and output byte limits must be positive");
        }
        if self.max_input_bytes > self.telegram_download_limit_bytes {
            bail!("APP_MAX_INPUT_BYTES cannot exceed TELEGRAM_DOWNLOAD_LIMIT_BYTES in cloud mode");
        }
        if self.max_output_bytes > self.telegram_upload_limit_bytes {
            bail!("APP_MAX_OUTPUT_BYTES cannot exceed TELEGRAM_UPLOAD_LIMIT_BYTES in cloud mode");
        }
        if self.telegram_download_limit_bytes > 20_000_000
            || self.telegram_upload_limit_bytes > 50_000_000
        {
            bail!(
                "this build supports only the cloud Bot API ceilings: at most 20,000,000 download bytes and 50,000,000 upload bytes"
            );
        }
        if self.max_drafts_per_user == 0
            || self.max_queue == 0
            || self.ingest_concurrency == 0
            || self.encode_concurrency == 0
        {
            bail!("draft, queue, and worker concurrency limits must be at least 1");
        }
        if self.ffmpeg_threads == 0
            || self.max_pixels == 0
            || self.max_duration.is_zero()
            || self.max_process_time.is_zero()
        {
            bail!("thread, pixel, duration, and process-time limits must be positive");
        }
        if self.draft_retention.is_zero() || self.result_retention.is_zero() {
            bail!("retention intervals must be positive");
        }
        self.health_addr
            .parse::<std::net::SocketAddr>()
            .context("HEALTH_ADDR must be a socket address such as 127.0.0.1:8080")?;
        Ok(())
    }
}

fn required(key: &str) -> Result<String> {
    env::var(key).with_context(|| format!("missing required environment variable {key}"))
}

fn value(key: &str, default: &str) -> Result<String> {
    Ok(env::var(key).unwrap_or_else(|_| default.to_owned()))
}

fn number<T: FromStr>(key: &str, default: T) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    match env::var(key) {
        Ok(raw) => raw
            .parse::<T>()
            .map_err(|error| anyhow::anyhow!("invalid {key}: {error}")),
        Err(_) => Ok(default),
    }
}
