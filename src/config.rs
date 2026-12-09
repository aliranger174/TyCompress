use std::{env, path::PathBuf, str::FromStr, time::Duration};

use anyhow::{Context, Result, bail};
use url::Url;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TelegramApiMode {
    Cloud,
    Local,
}

impl FromStr for TelegramApiMode {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "cloud" => Ok(Self::Cloud),
            "local" => Ok(Self::Local),
            _ => bail!("TELEGRAM_API_MODE must be either `cloud` or `local`"),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub bot_token: String,
    pub database_url: String,
    pub work_dir: PathBuf,
    pub work_disk_safety_margin_bytes: u64,
    pub work_disk_encode_scratch_bytes: u64,
    pub lock_file: PathBuf,
    pub ffmpeg_bin: PathBuf,
    pub ffprobe_bin: PathBuf,
    pub telegram_api_mode: TelegramApiMode,
    pub telegram_api_url: Url,
    pub telegram_local_file_root: Option<PathBuf>,
    pub telegram_download_limit_bytes: u64,
    pub telegram_upload_limit_bytes: u64,
    pub max_input_bytes: u64,
    pub max_output_bytes: u64,
    pub max_drafts_per_user: usize,
    pub max_queue: usize,
    pub ingest_concurrency: usize,
    pub encode_concurrency: usize,
    pub upload_concurrency: usize,
    pub ffmpeg_threads: usize,
    pub max_duration: Duration,
    pub max_pixels: u64,
    pub max_process_time: Duration,
    pub draft_retention: Duration,
    pub health_addr: String,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let bot_token = required("TELOXIDE_TOKEN")?;
        let telegram_api_mode = value("TELEGRAM_API_MODE", "cloud")?.parse::<TelegramApiMode>()?;
        let default_api_url = match telegram_api_mode {
            TelegramApiMode::Cloud => "https://api.telegram.org",
            TelegramApiMode::Local => "http://telegram-bot-api:8081",
        };
        let api_url_raw = value("TELEGRAM_API_URL", default_api_url)?;
        let telegram_api_url = Url::parse(api_url_raw.trim_end_matches('/'))
            .with_context(|| format!("invalid TELEGRAM_API_URL `{api_url_raw}`"))?;
        let telegram_local_file_root = env::var("TELEGRAM_LOCAL_FILE_ROOT")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .map(PathBuf::from);
        let (default_download_limit, default_upload_limit) = match telegram_api_mode {
            TelegramApiMode::Cloud => (20_000_000_u64, 50_000_000_u64),
            TelegramApiMode::Local => (u64::MAX, 2_000_000_000_u64),
        };
        let config = Self {
            bot_token,
            database_url: value("DATABASE_URL", "sqlite://./data/tycompress.sqlite?mode=rwc")?,
            work_dir: PathBuf::from(value("WORK_DIR", "./work")?),
            work_disk_safety_margin_bytes: number(
                "WORK_DISK_SAFETY_MARGIN_BYTES",
                crate::disk_quota::DEFAULT_FREE_SPACE_MARGIN_BYTES,
            )?,
            work_disk_encode_scratch_bytes: number(
                "WORK_DISK_ENCODE_SCRATCH_BYTES",
                64 * 1024 * 1024,
            )?,
            lock_file: PathBuf::from(value("LOCK_FILE", "./data/tycompress.lock")?),
            ffmpeg_bin: PathBuf::from(value("FFMPEG_BIN", "ffmpeg")?),
            ffprobe_bin: PathBuf::from(value("FFPROBE_BIN", "ffprobe")?),
            telegram_api_mode,
            telegram_api_url,
            telegram_local_file_root,
            telegram_download_limit_bytes: number(
                "TELEGRAM_DOWNLOAD_LIMIT_BYTES",
                default_download_limit,
            )?,
            telegram_upload_limit_bytes: number(
                "TELEGRAM_UPLOAD_LIMIT_BYTES",
                default_upload_limit,
            )?,
            max_input_bytes: number("APP_MAX_INPUT_BYTES", 20_000_000_u64)?,
            max_output_bytes: number("APP_MAX_OUTPUT_BYTES", 50_000_000_u64)?,
            max_drafts_per_user: number("MAX_DRAFTS_PER_USER", 3_usize)?,
            max_queue: number("MAX_QUEUE", 8_usize)?,
            ingest_concurrency: number("INGEST_CONCURRENCY", 2_usize)?,
            encode_concurrency: number("ENCODE_CONCURRENCY", 1_usize)?,
            upload_concurrency: number("UPLOAD_CONCURRENCY", 1_usize)?,
            ffmpeg_threads: number("FFMPEG_THREADS", 2_usize)?,
            max_duration: Duration::from_secs(number("MAX_DURATION_SECONDS", 7200_u64)?),
            max_pixels: number("MAX_PIXELS", 33_177_600_u64)?,
            max_process_time: Duration::from_secs(number("MAX_PROCESS_SECONDS", 14_400_u64)?),
            draft_retention: Duration::from_secs(
                number("DRAFT_RETENTION_HOURS", 24_u64)?.saturating_mul(3600),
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
        if !matches!(self.telegram_api_url.scheme(), "http" | "https")
            || self.telegram_api_url.host_str().is_none()
            || !self.telegram_api_url.username().is_empty()
            || self.telegram_api_url.password().is_some()
            || self.telegram_api_url.query().is_some()
            || self.telegram_api_url.fragment().is_some()
        {
            bail!(
                "TELEGRAM_API_URL must be an HTTP(S) base URL without credentials, query, or fragment"
            );
        }
        if self.max_input_bytes == 0 || self.max_output_bytes == 0 {
            bail!("application input and output byte limits must be positive");
        }
        if self
            .max_output_bytes
            .checked_add(self.work_disk_encode_scratch_bytes)
            .is_none()
        {
            bail!("work-disk output and encoder scratch reservation overflows bytes");
        }
        if self.telegram_download_limit_bytes == 0 || self.telegram_upload_limit_bytes == 0 {
            bail!("Telegram transport byte limits must be positive");
        }
        if self.max_input_bytes > self.telegram_download_limit_bytes {
            bail!(
                "APP_MAX_INPUT_BYTES cannot exceed TELEGRAM_DOWNLOAD_LIMIT_BYTES for the selected transport"
            );
        }
        if self.max_output_bytes > self.telegram_upload_limit_bytes {
            bail!(
                "APP_MAX_OUTPUT_BYTES cannot exceed TELEGRAM_UPLOAD_LIMIT_BYTES for the selected transport"
            );
        }
        match self.telegram_api_mode {
            TelegramApiMode::Cloud => {
                if self.telegram_download_limit_bytes > 20_000_000
                    || self.telegram_upload_limit_bytes > 50_000_000
                {
                    bail!(
                        "cloud Bot API caps cannot exceed 20,000,000 download bytes or 50,000,000 upload bytes"
                    );
                }
                if self.telegram_local_file_root.is_some() {
                    bail!("TELEGRAM_LOCAL_FILE_ROOT is only valid when TELEGRAM_API_MODE=local");
                }
            }
            TelegramApiMode::Local => {
                if self.telegram_upload_limit_bytes > 2_000_000_000 {
                    bail!(
                        "local Bot API upload cap cannot exceed the documented 2,000,000,000-byte limit"
                    );
                }
                let root = self.telegram_local_file_root.as_ref().ok_or_else(|| {
                    anyhow::anyhow!(
                        "TELEGRAM_LOCAL_FILE_ROOT is required when TELEGRAM_API_MODE=local"
                    )
                })?;
                if !root.is_absolute() {
                    bail!(
                        "TELEGRAM_LOCAL_FILE_ROOT must be an absolute path to the shared, read-only Bot API files mount"
                    );
                }
            }
        }
        if self.max_drafts_per_user == 0
            || self.max_queue == 0
            || self.ingest_concurrency == 0
            || self.encode_concurrency == 0
            || self.upload_concurrency == 0
        {
            bail!(
                "draft, queue, ingestion, encoding, and upload concurrency limits must be at least 1"
            );
        }
        if self.ffmpeg_threads == 0
            || self.max_pixels == 0
            || self.max_duration.is_zero()
            || self.max_process_time.is_zero()
        {
            bail!("thread, pixel, duration, and process-time limits must be positive");
        }
        if self.draft_retention.is_zero() {
            bail!("draft retention interval must be positive");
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn telegram_api_mode_parses_cloud_and_local() {
        assert_eq!(
            "cloud".parse::<TelegramApiMode>().unwrap(),
            TelegramApiMode::Cloud
        );
        assert_eq!(
            "LOCAL".parse::<TelegramApiMode>().unwrap(),
            TelegramApiMode::Local
        );
        assert!("remote".parse::<TelegramApiMode>().is_err());
    }
}
