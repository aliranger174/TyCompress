use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    sync::watch,
    time::timeout,
};
use tracing::{debug, warn};

use crate::{
    config::Config,
    domain::{RateMode, Settings, effective_target_bytes, plan_dimensions, target_video_bitrate},
    error::AppError,
};

const PROBE_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_DIAGNOSTIC_BYTES: usize = 8 * 1024;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Probe {
    #[serde(default)]
    pub streams: Vec<Stream>,
    #[serde(default)]
    pub format: Format,
}

#[derive(Clone, Debug, Deserialize, Serialize, Default)]
pub struct Format {
    pub format_name: Option<String>,
    pub duration: Option<String>,
    pub size: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Stream {
    pub index: i32,
    pub codec_type: Option<String>,
    pub codec_name: Option<String>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub pix_fmt: Option<String>,
    pub avg_frame_rate: Option<String>,
    pub sample_aspect_ratio: Option<String>,
    pub field_order: Option<String>,
    pub color_transfer: Option<String>,
    pub color_primaries: Option<String>,
    pub channels: Option<u32>,
    pub duration: Option<String>,
    #[serde(default)]
    pub disposition: Disposition,
}

#[derive(Clone, Debug, Deserialize, Serialize, Default)]
pub struct Disposition {
    #[serde(default)]
    pub attached_pic: i32,
}

impl Probe {
    pub fn video(&self) -> Result<&Stream> {
        self.streams
            .iter()
            .find(|stream| {
                stream.codec_type.as_deref() == Some("video")
                    && stream.disposition.attached_pic == 0
            })
            .ok_or_else(|| AppError::InvalidMedia.into())
    }

    pub fn duration_seconds(&self) -> Result<f64> {
        let raw = self
            .format
            .duration
            .as_deref()
            .or_else(|| self.video().ok()?.duration.as_deref())
            .ok_or_else(|| anyhow::anyhow!(AppError::InvalidMedia))?;
        let duration: f64 = raw.parse().context("invalid ffprobe duration")?;
        if !duration.is_finite() || duration <= 0.0 {
            bail!(AppError::InvalidMedia);
        }
        Ok(duration)
    }

    pub fn audio(&self) -> Option<&Stream> {
        self.streams
            .iter()
            .find(|stream| stream.codec_type.as_deref() == Some("audio"))
    }

    pub fn summary(&self) -> Result<String> {
        let video = self.video()?;
        let width = video.width.unwrap_or_default();
        let height = video.height.unwrap_or_default();
        let duration = self.duration_seconds()?;
        let format = self.format.format_name.as_deref().unwrap_or("unknown");
        Ok(format!(
            "{width}×{height}, {:.1} s, {}",
            duration,
            video.codec_name.as_deref().unwrap_or(format)
        ))
    }
}

pub async fn check_capabilities(config: &Config) -> Result<()> {
    let ffmpeg = command_output(
        &config.ffmpeg_bin,
        &["-hide_banner", "-encoders"],
        Duration::from_secs(20),
    )
    .await?;
    let encoders = String::from_utf8_lossy(&ffmpeg.stdout);
    let has_encoder = |name: &str| {
        encoders
            .lines()
            .any(|line| line.split_whitespace().nth(1) == Some(name))
    };
    if !ffmpeg.status.success() || !has_encoder("libx264") || !has_encoder("aac") {
        bail!(AppError::EncoderUnavailable);
    }
    let muxers = command_output(
        &config.ffmpeg_bin,
        &["-hide_banner", "-muxers"],
        Duration::from_secs(20),
    )
    .await?;
    if !String::from_utf8_lossy(&muxers.stdout)
        .lines()
        .any(|line| line.contains("mp4"))
    {
        bail!("FFmpeg MP4 muxer is not available");
    }
    let decoders = command_output(
        &config.ffmpeg_bin,
        &["-hide_banner", "-decoders"],
        Duration::from_secs(20),
    )
    .await?;
    if !decoders.status.success()
        || String::from_utf8_lossy(&decoders.stdout)
            .lines()
            .all(|line| line.starts_with(' '))
    {
        bail!("FFmpeg decoder listing was unavailable");
    }
    let filters = command_output(
        &config.ffmpeg_bin,
        &["-hide_banner", "-filters"],
        Duration::from_secs(20),
    )
    .await?;
    if !String::from_utf8_lossy(&filters.stdout).contains("scale") {
        bail!("FFmpeg scale filter is not available");
    }
    let _ = command_output(&config.ffprobe_bin, &["-version"], Duration::from_secs(10)).await?;
    Ok(())
}

async fn command_output(
    binary: &Path,
    args: &[&str],
    deadline: Duration,
) -> Result<std::process::Output> {
    let mut command = Command::new(binary);
    command
        .args(args)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    timeout(deadline, command.output())
        .await
        .context("capability command timed out")?
        .with_context(|| format!("failed to execute {}", binary.display()))
}

pub async fn probe_file(config: &Config, path: &Path) -> Result<Probe> {
    let mut command = Command::new(&config.ffprobe_bin);
    command.args([
        "-v", "error", "-show_format", "-show_streams", "-show_entries",
        "format=format_name,duration,size:stream=index,codec_type,codec_name,width,height,pix_fmt,avg_frame_rate,sample_aspect_ratio,field_order,color_transfer,color_primaries,channels,duration,disposition=attached_pic",
        "-of", "json",
    ]).arg(path).env_clear().stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped()).kill_on_drop(true);
    let output = timeout(PROBE_TIMEOUT, command.output())
        .await
        .context("ffprobe timed out")??;
    if !output.status.success() {
        debug!(stderr = %String::from_utf8_lossy(&output.stderr).chars().take(512).collect::<String>(), "ffprobe rejected input");
        bail!(AppError::InvalidMedia);
    }
    if output.stdout.len() > 2_000_000 {
        bail!(AppError::InvalidMedia);
    }
    let probe: Probe =
        serde_json::from_slice(&output.stdout).context("ffprobe returned malformed JSON")?;
    validate_probe(config, &probe)?;
    Ok(probe)
}

fn validate_probe(config: &Config, probe: &Probe) -> Result<()> {
    let formats = probe.format.format_name.as_deref().unwrap_or_default();
    let supported = ["mov", "mp4", "matroska", "webm", "avi"];
    if !supported
        .iter()
        .any(|allowed| formats.split(',').any(|format| format == *allowed))
    {
        bail!(AppError::UnsupportedInput);
    }
    let duration = probe.duration_seconds()?;
    if duration > config.max_duration.as_secs_f64() {
        bail!(AppError::ResourceLimit);
    }
    let video = probe.video()?;
    let width = video
        .width
        .filter(|dimension| *dimension > 0)
        .ok_or(AppError::InvalidMedia)?;
    let height = video
        .height
        .filter(|dimension| *dimension > 0)
        .ok_or(AppError::InvalidMedia)?;
    if u64::from(width)
        .checked_mul(u64::from(height))
        .is_none_or(|pixels| pixels > config.max_pixels)
    {
        bail!(AppError::ResourceLimit);
    }
    if video
        .sample_aspect_ratio
        .as_deref()
        .is_some_and(|ratio| !["1:1", "N/A"].contains(&ratio))
    {
        bail!(
            "non-square pixels are not supported in this release; convert to square pixels before sending"
        );
    }
    if video
        .field_order
        .as_deref()
        .is_some_and(|order| !["unknown", "progressive"].contains(&order))
    {
        bail!("interlaced video is not supported; deinterlace it before sending");
    }
    if probe
        .audio()
        .is_some_and(|audio| audio.channels.is_some_and(|channels| channels > 2))
    {
        bail!(
            "multichannel audio is not supported in this release; convert to mono or stereo before sending"
        );
    }
    if video
        .color_transfer
        .as_deref()
        .is_some_and(|transfer| ["smpte2084", "arib-std-b67"].contains(&transfer))
    {
        bail!(
            "HDR video is not converted in this release; send SDR video to avoid washed-out output"
        );
    }
    Ok(())
}

pub fn planned_dimensions(probe: &Probe, settings: &Settings) -> Result<(u32, u32)> {
    let video = probe.video()?;
    let width = video.width.ok_or(AppError::InvalidMedia)?;
    let height = video.height.ok_or(AppError::InvalidMedia)?;
    plan_dimensions(width, height, settings.resolution.bound()).map_err(Into::into)
}

pub async fn encode(
    config: &Config,
    input: &Path,
    output: &Path,
    probe: &Probe,
    settings: &Settings,
    cancel: &mut watch::Receiver<bool>,
) -> Result<()> {
    let video = probe.video()?;
    let (width, height) = planned_dimensions(probe, settings)?;
    let audio = probe.audio();
    let duration = selected_duration(probe, settings)?;
    let input_bytes = tokio::fs::metadata(input)
        .await
        .context("could not inspect input size for work-disk admission")?
        .len();
    let output_limit = config
        .max_output_bytes
        .min(config.telegram_upload_limit_bytes);
    let scratch_bytes = if settings.mode == RateMode::TargetSize {
        config.work_disk_encode_scratch_bytes
    } else {
        0
    };
    let max_work_bytes = input_bytes
        .checked_add(output_limit)
        .and_then(|bytes| bytes.checked_add(scratch_bytes))
        .ok_or(AppError::WorkDiskFull)?;
    let work_dir = output
        .parent()
        .context("output path has no job working directory")?;
    let video_rate = if settings.mode == RateMode::TargetSize {
        let target = settings
            .target_bytes
            .ok_or_else(|| anyhow::anyhow!("target size missing"))?;
        let target = effective_target_bytes(
            target,
            config.max_output_bytes,
            config.telegram_upload_limit_bytes,
        );
        let audio_bitrate = if audio.is_some() && settings.audio_bitrate_kbps.is_some() {
            u64::from(settings.audio_bitrate_kbps.unwrap_or(128)) * 1000
        } else {
            0
        };
        target_video_bitrate(
            target,
            duration,
            audio_bitrate,
            (target / 50).max(64 * 1024),
        )?
    } else {
        0
    };

    if settings.mode == RateMode::Quality {
        return build_and_run(
            config,
            input,
            output,
            video.index,
            audio.map(|stream| stream.index),
            settings,
            width,
            height,
            duration,
            work_dir,
            max_work_bytes,
            cancel,
        )
        .await;
    }
    let max = effective_target_bytes(
        settings.target_bytes.unwrap_or(0),
        config.max_output_bytes,
        config.telegram_upload_limit_bytes,
    );
    let mut last_size = 0_u64;
    for (attempt, factor) in [100_u64, 80, 64].into_iter().enumerate() {
        if *cancel.borrow() {
            bail!(AppError::Cancelled);
        }
        let rate = video_rate.saturating_mul(factor) / 100;
        if rate == 0 {
            break;
        }
        run_at_rate(
            config,
            input,
            output,
            video.index,
            audio.map(|stream| stream.index),
            settings,
            width,
            height,
            duration,
            rate,
            attempt,
            work_dir,
            max_work_bytes,
            cancel,
        )
        .await?;
        last_size = tokio::fs::metadata(output)
            .await
            .context("output file missing after encode")?
            .len();
        if last_size <= max {
            return Ok(());
        }
        warn!(
            attempt = attempt + 1,
            last_size, max, "target-size pass exceeded effective limit; retrying at lower bitrate"
        );
    }
    let _ = tokio::fs::remove_file(output).await;
    bail!("target-size output did not fit after bounded retries (last bytes: {last_size})")
}

pub fn selected_duration(probe: &Probe, settings: &Settings) -> Result<f64> {
    let total = probe.duration_seconds()?;
    match (settings.trim_start_ms, settings.trim_end_ms) {
        (Some(start), Some(end)) => {
            crate::domain::validate_trim(start, end, total).map_err(Into::into)
        }
        (None, None) => Ok(total),
        _ => bail!("trim needs both a start and end timestamp"),
    }
}

#[allow(clippy::too_many_arguments)]
async fn build_and_run(
    config: &Config,
    input: &Path,
    output: &Path,
    video_index: i32,
    audio_index: Option<i32>,
    settings: &Settings,
    width: u32,
    height: u32,
    duration: f64,
    work_dir: &Path,
    max_work_bytes: u64,
    cancel: &mut watch::Receiver<bool>,
) -> Result<()> {
    if settings.mode != RateMode::Quality {
        bail!("target-size mode must use the two-pass runner");
    }
    let mut args = base_args(
        config,
        input,
        video_index,
        audio_index,
        settings,
        width,
        height,
        duration,
    );
    args.extend([
        "-c:v".into(),
        "libx264".into(),
        "-preset".into(),
        settings.speed.as_str().into(),
        "-crf".into(),
        settings.crf.to_string(),
    ]);
    append_audio_args(&mut args, audio_index, settings);
    args.extend([
        "-movflags".into(),
        "+faststart".into(),
        "-metadata".into(),
        "location=".into(),
        "-metadata".into(),
        "comment=".into(),
        "-y".into(),
        output.to_string_lossy().into_owned(),
    ]);
    run_ffmpeg(
        config,
        &args,
        duration,
        Some(output),
        work_dir,
        max_work_bytes,
        cancel,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_at_rate(
    config: &Config,
    input: &Path,
    output: &Path,
    video_index: i32,
    audio_index: Option<i32>,
    settings: &Settings,
    width: u32,
    height: u32,
    duration: f64,
    rate: u64,
    attempt: usize,
    work_dir: &Path,
    max_work_bytes: u64,
    cancel: &mut watch::Receiver<bool>,
) -> Result<()> {
    let passlog = output.with_extension(format!("retry-{attempt}"));
    let mut first = base_args(
        config,
        input,
        video_index,
        None,
        settings,
        width,
        height,
        duration,
    );
    first.extend([
        "-c:v".into(),
        "libx264".into(),
        "-preset".into(),
        settings.speed.as_str().into(),
        "-b:v".into(),
        rate.to_string(),
        "-pass".into(),
        "1".into(),
        "-passlogfile".into(),
        passlog.to_string_lossy().into_owned(),
        "-an".into(),
        "-f".into(),
        "null".into(),
        "-y".into(),
        null_output().into(),
    ]);
    if let Err(error) = run_ffmpeg(
        config,
        &first,
        duration,
        None,
        work_dir,
        max_work_bytes,
        cancel,
    )
    .await
    {
        remove_passlogs(&passlog).await;
        return Err(error);
    }
    let mut second = base_args(
        config,
        input,
        video_index,
        audio_index,
        settings,
        width,
        height,
        duration,
    );
    second.extend([
        "-c:v".into(),
        "libx264".into(),
        "-preset".into(),
        settings.speed.as_str().into(),
        "-b:v".into(),
        rate.to_string(),
        "-pass".into(),
        "2".into(),
        "-passlogfile".into(),
        passlog.to_string_lossy().into_owned(),
    ]);
    append_audio_args(&mut second, audio_index, settings);
    second.extend([
        "-movflags".into(),
        "+faststart".into(),
        "-y".into(),
        output.to_string_lossy().into_owned(),
    ]);
    let result = run_ffmpeg(
        config,
        &second,
        duration,
        Some(output),
        work_dir,
        max_work_bytes,
        cancel,
    )
    .await;
    remove_passlogs(&passlog).await;
    result
}

async fn remove_passlogs(prefix: &Path) {
    for suffix in ["", ".mbtree"] {
        let mut path = prefix.as_os_str().to_owned();
        path.push(format!("-0.log{suffix}"));
        let _ = tokio::fs::remove_file(PathBuf::from(path)).await;
    }
}

#[allow(clippy::too_many_arguments)]
fn base_args(
    config: &Config,
    input: &Path,
    video_index: i32,
    audio_index: Option<i32>,
    settings: &Settings,
    width: u32,
    height: u32,
    duration: f64,
) -> Vec<String> {
    let mut args = vec![
        "-hide_banner".into(),
        "-nostdin".into(),
        "-loglevel".into(),
        "error".into(),
        "-progress".into(),
        "pipe:1".into(),
        "-stats_period".into(),
        "1".into(),
        "-threads".into(),
        config.ffmpeg_threads.to_string(),
        "-protocol_whitelist".into(),
        "file,pipe".into(),
        "-i".into(),
        input.to_string_lossy().into_owned(),
        "-map".into(),
        format!("0:{video_index}"),
    ];
    if let Some(audio) = audio_index {
        args.extend(["-map".into(), format!("0:{audio}")]);
    } else {
        args.push("-an".into());
    }
    args.extend(["-sn".into(), "-dn".into()]);
    if let Some(start) = settings.trim_start_ms {
        args.extend(["-ss".into(), format!("{:.3}", start as f64 / 1000.0)]);
    }
    if settings.trim_start_ms.is_some() || settings.trim_end_ms.is_some() {
        args.extend(["-t".into(), format!("{duration:.3}")]);
    }
    args.extend([
        "-vf".into(),
        video_filter(settings, width, height),
        "-pix_fmt".into(),
        "yuv420p".into(),
    ]);
    args
}

fn video_filter(settings: &Settings, width: u32, height: u32) -> String {
    let mut filter = format!(
        "scale={width}:{height}:force_original_aspect_ratio=decrease:force_divisible_by=2,setsar=1"
    );
    if let Some(frame_rate) = settings.frame_rate {
        filter.push_str(&format!(",fps={}", frame_rate.as_u32()));
    }
    filter
}

fn append_audio_args(args: &mut Vec<String>, audio_index: Option<i32>, settings: &Settings) {
    if audio_index.is_none() || settings.audio_bitrate_kbps.is_none() {
        args.extend(["-an".into()]);
        return;
    }
    let bitrate = settings.audio_bitrate_kbps.unwrap_or(128);
    args.extend([
        "-c:a".into(),
        "aac".into(),
        "-b:a".into(),
        format!("{bitrate}k"),
    ]);
}

fn null_output() -> &'static str {
    if cfg!(windows) { "NUL" } else { "/dev/null" }
}

async fn run_ffmpeg(
    config: &Config,
    args: &[String],
    duration: f64,
    output_path: Option<&Path>,
    work_dir: &Path,
    max_work_bytes: u64,
    cancel: &mut watch::Receiver<bool>,
) -> Result<()> {
    let mut command = Command::new(&config.ffmpeg_bin);
    command
        .args(args)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    crate::process_group::isolate_process_group(&mut command);
    let mut child = command.spawn().context("failed to start FFmpeg")?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow::anyhow!("FFmpeg stdout unavailable"))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| anyhow::anyhow!("FFmpeg stderr unavailable"))?;
    let stderr_task = tokio::spawn(async move {
        let mut reader = BufReader::new(stderr).lines();
        let mut kept = String::new();
        while let Ok(Some(line)) = reader.next_line().await {
            if kept.len() < MAX_DIAGNOSTIC_BYTES {
                kept.push_str(
                    &line
                        .chars()
                        .take(MAX_DIAGNOSTIC_BYTES - kept.len())
                        .collect::<String>(),
                );
                kept.push('\n');
            }
        }
        kept
    });
    let mut progress = BufReader::new(stdout).lines();
    let mut latest = 0.0_f64;
    let deadline = tokio::time::Instant::now() + config.max_process_time;
    let output_limit = config
        .max_output_bytes
        .min(config.telegram_upload_limit_bytes);
    let mut disk_check = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_millis(250),
        Duration::from_millis(250),
    );
    loop {
        tokio::select! {
            line = progress.next_line() => {
                match line {
                    Ok(Some(line)) if line.len() <= 4096 => {
                        if let Some(value) = line.strip_prefix("out_time=") {
                            if let Some(seconds) = parse_ffmpeg_time(value) { latest = seconds.min(duration); }
                        }
                        if line == "progress=end" { debug!(percent = (latest / duration * 100.0).clamp(0.0, 100.0), "ffmpeg progress end marker received"); }
                    }
                    Ok(Some(_)) => warn!("ignoring overlong FFmpeg progress line"),
                    Ok(None) => break,
                    Err(error) => { warn!(%error, "failed to read FFmpeg progress"); break; }
                }
            }
            changed = cancel.changed() => {
                if changed.is_ok() && *cancel.borrow() {
                    crate::process_group::terminate_process_group(&mut child, Duration::from_secs(2)).await;
                    let _ = stderr_task.await;
                    if let Some(path) = output_path { let _ = tokio::fs::remove_file(path).await; }
                    bail!(AppError::Cancelled);
                }
            }
            _ = tokio::time::sleep_until(deadline) => {
                crate::process_group::terminate_process_group(&mut child, Duration::from_secs(2)).await;
                let _ = stderr_task.await;
                if let Some(path) = output_path { let _ = tokio::fs::remove_file(path).await; }
                bail!(AppError::Timeout);
            }
            _ = disk_check.tick() => {
                match directory_bytes(work_dir).await {
                    Ok(bytes) if bytes > max_work_bytes => {
                        crate::process_group::terminate_process_group(&mut child, Duration::from_secs(2)).await;
                        let _ = stderr_task.await;
                        if let Some(path) = output_path { let _ = tokio::fs::remove_file(path).await; }
                        bail!(AppError::WorkDiskFull);
                    }
                    Ok(_) => {}
                    Err(error) => {
                        crate::process_group::terminate_process_group(&mut child, Duration::from_secs(2)).await;
                        let _ = stderr_task.await;
                        if let Some(path) = output_path { let _ = tokio::fs::remove_file(path).await; }
                        return Err(error).context("could not monitor job working-directory size");
                    }
                }
                if let Some(path) = output_path {
                    match tokio::fs::metadata(path).await {
                        Ok(metadata) if metadata.len() > output_limit => {
                            crate::process_group::terminate_process_group(&mut child, Duration::from_secs(2)).await;
                            let _ = stderr_task.await;
                            let _ = tokio::fs::remove_file(path).await;
                            bail!(AppError::OutputInvalid);
                        }
                        Ok(_) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => {
                            crate::process_group::terminate_process_group(&mut child, Duration::from_secs(2)).await;
                            let _ = stderr_task.await;
                            let _ = tokio::fs::remove_file(path).await;
                            return Err(error).context("could not monitor FFmpeg output size");
                        }
                    }
                }
            }
        }
    }
    let status = match timeout(Duration::from_secs(10), child.wait()).await {
        Ok(result) => result.context("could not wait for FFmpeg exit")?,
        Err(error) => {
            crate::process_group::terminate_process_group(&mut child, Duration::from_secs(2)).await;
            let _ = stderr_task.await;
            if let Some(path) = output_path {
                let _ = tokio::fs::remove_file(path).await;
            }
            return Err(error).context("timed out waiting for FFmpeg exit");
        }
    };
    let stderr_text = stderr_task.await.context("FFmpeg stderr reader failed")?;
    if let Some(path) = output_path {
        match tokio::fs::metadata(path).await {
            Ok(metadata) if metadata.len() > output_limit => {
                let _ = tokio::fs::remove_file(path).await;
                bail!(AppError::OutputInvalid);
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                let _ = tokio::fs::remove_file(path).await;
                return Err(error).context("could not inspect FFmpeg output size");
            }
        }
    }
    if !status.success() {
        debug!(diagnostic = %stderr_text, "FFmpeg failed");
        bail!(AppError::EncodeFailed);
    }
    match directory_bytes(work_dir).await {
        Ok(bytes) if bytes > max_work_bytes => {
            if let Some(path) = output_path {
                let _ = tokio::fs::remove_file(path).await;
            }
            bail!(AppError::WorkDiskFull);
        }
        Ok(_) => {}
        Err(error) => {
            if let Some(path) = output_path {
                let _ = tokio::fs::remove_file(path).await;
            }
            return Err(error).context("could not verify job working-directory size");
        }
    }
    Ok(())
}

pub(crate) async fn directory_bytes(root: &Path) -> std::io::Result<u64> {
    let mut pending = vec![root.to_path_buf()];
    let mut total = 0_u64;
    while let Some(directory) = pending.pop() {
        let mut entries = tokio::fs::read_dir(directory).await?;
        while let Some(entry) = entries.next_entry().await? {
            let file_type = entry.file_type().await?;
            if file_type.is_symlink() {
                continue;
            }
            if file_type.is_dir() {
                pending.push(entry.path());
            } else if file_type.is_file() {
                total = total
                    .checked_add(entry.metadata().await?.len())
                    .ok_or_else(|| std::io::Error::other("job working-directory size overflow"))?;
            }
        }
    }
    Ok(total)
}

fn parse_ffmpeg_time(value: &str) -> Option<f64> {
    let mut parts = value.split(':');
    let hours: f64 = parts.next()?.parse().ok()?;
    let minutes: f64 = parts.next()?.parse().ok()?;
    let seconds: f64 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || !hours.is_finite() || !minutes.is_finite() || !seconds.is_finite()
    {
        return None;
    }
    let result = hours * 3600.0 + minutes * 60.0 + seconds;
    result.is_finite().then_some(result)
}

fn parse_frame_rate(value: &str) -> Option<f64> {
    let (numerator, denominator) = value.split_once('/')?;
    let numerator = numerator.parse::<f64>().ok()?;
    let denominator = denominator.parse::<f64>().ok()?;
    if !numerator.is_finite() || !denominator.is_finite() || denominator <= 0.0 {
        return None;
    }
    let rate = numerator / denominator;
    (rate.is_finite() && rate > 0.0).then_some(rate)
}

pub async fn verify_output(
    config: &Config,
    path: &Path,
    probe: &Probe,
    settings: &Settings,
) -> Result<u64> {
    let metadata = tokio::fs::metadata(path)
        .await
        .context("output metadata unavailable")?;
    let bytes = metadata.len();
    if bytes == 0 || bytes > config.max_output_bytes || bytes > config.telegram_upload_limit_bytes {
        bail!(AppError::OutputInvalid);
    }
    if settings.mode == RateMode::TargetSize
        && bytes
            > settings
                .target_bytes
                .unwrap_or(0)
                .min(config.max_output_bytes)
                .min(config.telegram_upload_limit_bytes)
    {
        bail!(AppError::OutputInvalid);
    }
    let output_probe = probe_file(config, path).await?;
    let output_video = output_probe.video()?;
    if !output_probe
        .format
        .format_name
        .as_deref()
        .unwrap_or_default()
        .split(',')
        .any(|name| name == "mp4")
        || output_video.codec_name.as_deref() != Some("h264")
        || output_video.pix_fmt.as_deref() != Some("yuv420p")
    {
        bail!(AppError::OutputInvalid);
    }
    let (expected_width, expected_height) = planned_dimensions(probe, settings)?;
    if output_video.width != Some(expected_width) || output_video.height != Some(expected_height) {
        bail!(AppError::OutputInvalid);
    }
    if let Some(expected_fps) = settings.frame_rate {
        let actual_fps = output_video
            .avg_frame_rate
            .as_deref()
            .and_then(parse_frame_rate)
            .ok_or(AppError::OutputInvalid)?;
        if (actual_fps - f64::from(expected_fps.as_u32())).abs() > 0.05 {
            bail!(AppError::OutputInvalid);
        }
    }
    if probe.audio().is_some()
        && settings.audio_bitrate_kbps.is_some()
        && output_probe.audio().is_none()
    {
        bail!(AppError::OutputInvalid);
    }
    let actual_duration = output_probe.duration_seconds()?;
    let expected_duration = selected_duration(probe, settings)?;
    if (actual_duration - expected_duration).abs() > 1.25 {
        bail!(AppError::OutputInvalid);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ffmpeg_machine_progress_time() {
        assert_eq!(parse_ffmpeg_time("00:00:01.500"), Some(1.5));
        assert_eq!(parse_ffmpeg_time("N/A"), None);
        assert_eq!(parse_ffmpeg_time("00:00:01:extra"), None);
    }

    #[test]
    fn parses_rational_frame_rates_and_builds_optional_fps_filter() {
        assert_eq!(parse_frame_rate("30000/1001"), Some(29.97002997002997));
        assert_eq!(parse_frame_rate("0/0"), None);
        assert_eq!(parse_frame_rate("24"), None);
        let settings = Settings::default();
        assert_eq!(
            video_filter(&settings, 640, 360),
            "scale=640:360:force_original_aspect_ratio=decrease:force_divisible_by=2,setsar=1"
        );
        let settings = Settings {
            frame_rate: Some(crate::domain::FrameRate::Fps30),
            ..Settings::default()
        };
        assert_eq!(
            video_filter(&settings, 640, 360),
            "scale=640:360:force_original_aspect_ratio=decrease:force_divisible_by=2,setsar=1,fps=30"
        );
    }

    #[test]
    fn excludes_attached_picture_streams() {
        let probe = Probe {
            format: Format {
                format_name: Some("mov,mp4".into()),
                duration: Some("2".into()),
                size: None,
            },
            streams: vec![
                Stream {
                    index: 0,
                    codec_type: Some("video".into()),
                    codec_name: Some("mjpeg".into()),
                    width: Some(300),
                    height: Some(300),
                    pix_fmt: Some("yuvj420p".into()),
                    avg_frame_rate: None,
                    sample_aspect_ratio: None,
                    field_order: None,
                    color_transfer: None,
                    color_primaries: None,
                    channels: None,
                    duration: None,
                    disposition: Disposition { attached_pic: 1 },
                },
                Stream {
                    index: 1,
                    codec_type: Some("video".into()),
                    codec_name: Some("h264".into()),
                    width: Some(640),
                    height: Some(360),
                    pix_fmt: Some("yuv420p".into()),
                    avg_frame_rate: None,
                    sample_aspect_ratio: None,
                    field_order: None,
                    color_transfer: None,
                    color_primaries: None,
                    channels: None,
                    duration: None,
                    disposition: Disposition::default(),
                },
            ],
        };
        assert!(probe.video().is_ok_and(|stream| stream.index == 1));
    }

    #[tokio::test]
    async fn directory_size_monitor_counts_nested_regular_files() {
        let directory = tempfile::tempdir().expect("create temporary work directory");
        let nested = directory.path().join("logs");
        tokio::fs::create_dir(&nested)
            .await
            .expect("create nested scratch directory");
        tokio::fs::write(directory.path().join("source.bin"), [0_u8; 7])
            .await
            .expect("write input fixture");
        tokio::fs::write(nested.join("pass.log"), [0_u8; 5])
            .await
            .expect("write encoder log fixture");

        assert_eq!(
            directory_bytes(directory.path())
                .await
                .expect("measure directory"),
            12
        );
    }
}
