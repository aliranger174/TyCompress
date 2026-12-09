use std::{path::PathBuf, process::Stdio, time::Duration};

use tempfile::tempdir;
use tokio::{process::Command, sync::watch};
use tycompress::{config::Config, domain::Settings, media};

fn config() -> Config {
    Config {
        bot_token: "test-token-not-used".into(),
        database_url: "sqlite::memory:".into(),
        work_dir: PathBuf::from("."),
        lock_file: PathBuf::from("./lock"),
        ffmpeg_bin: PathBuf::from("ffmpeg"),
        ffprobe_bin: PathBuf::from("ffprobe"),
        telegram_download_limit_bytes: 20_000_000,
        telegram_upload_limit_bytes: 50_000_000,
        max_input_bytes: 20_000_000,
        max_output_bytes: 50_000_000,
        max_drafts_per_user: 3,
        max_queue: 8,
        ingest_concurrency: 1,
        encode_concurrency: 1,
        ffmpeg_threads: 2,
        max_duration: Duration::from_secs(30),
        max_pixels: 2_000_000,
        max_process_time: Duration::from_secs(120),
        draft_retention: Duration::from_secs(3600),
        result_retention: Duration::from_secs(60),
        health_addr: "127.0.0.1:8080".into(),
    }
}

#[tokio::test]
async fn real_target_size_output_fits_and_contains_h264_and_aac() {
    let dir = tempdir().expect("temporary directory");
    let source = dir.path().join("source.mp4");
    let output = dir.path().join("output.mp4");
    let fixture = Command::new("ffmpeg")
        .args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=640x360:rate=24:duration=8",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=1000:sample_rate=48000:duration=8",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-b:a",
            "128k",
            "-shortest",
            "-y",
        ])
        .arg(&source)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .await
        .expect("ffmpeg must be installed");
    assert!(
        fixture.status.success(),
        "fixture generation failed: {}",
        String::from_utf8_lossy(&fixture.stderr)
    );

    let config = config();
    let probe = media::probe_file(&config, &source)
        .await
        .expect("probe fixture");
    let settings = Settings::target(2_000_000);
    let (_tx, mut cancel) = watch::channel(false);
    media::encode(&config, &source, &output, &probe, &settings, &mut cancel)
        .await
        .expect("target-size encode");
    let bytes = media::verify_output(&config, &output, &probe, &settings)
        .await
        .expect("verified output");
    assert!(bytes <= 2_000_000, "actual output is {bytes} bytes");
    let output_probe = media::probe_file(&config, &output)
        .await
        .expect("probe output");
    assert_eq!(
        output_probe
            .video()
            .expect("video stream")
            .codec_name
            .as_deref(),
        Some("h264")
    );
    assert_eq!(
        output_probe
            .audio()
            .and_then(|stream| stream.codec_name.as_deref()),
        Some("aac")
    );
}
