# TyCompress
Hello!

TyCompress is a single-instance Rust Telegram bot that accepts videos in private chats, inspects them, and waits for explicit confirmation before encoding. It stores defaults, presets, drafts, and job state in SQLite; uses bounded Tokio workers; and transcodes supported files with FFmpeg to H.264/AAC MP4.

## Current scope

The implemented submission path accepts Telegram videos and video documents with MP4, MOV, MKV, WebM, or AVI hints; `ffprobe` validates downloaded media rather than trusting filenames or MIME types. The bot offers Fast, Balanced, and Smaller presets; quality (CRF) or maximum-size mode; resolution ceilings; AAC bitrate or mute; encoder speed; and video/document delivery. Output is checked for container, codecs, dimensions, duration, and byte limits before delivery. HDR, interlaced, non-square-pixel, and greater-than-stereo audio inputs are rejected. Subtitles and extra streams/metadata are omitted. Telegram cloud Bot API is the only supported transport in this build.

This is an initial operational baseline, not the full feature set from the build brief. Local Bot API mode, fixed frame rates and trimming, interactive per-video CRF selection, upload rate-limit retries, durable queue rehydration, periodic draft expiry, fair scheduling, progress-message updates, and a full mock Telegram API suite are not implemented. The local Bot API is **not** a supported way to raise limits here. Cancellation during upload can have an uncertain delivery outcome; a video already accepted by Telegram cannot be recalled. Do not deploy this as a public high-volume service without further hardening and end-to-end testing.

## Requirements and limits

- Linux host or Docker, with the Rust toolchain pinned in `rust-toolchain.toml` for local builds.
- FFmpeg and ffprobe built with `libx264`, AAC, MP4 muxer, and `scale` filter.
- A Telegram bot token from [@BotFather](https://t.me/BotFather).
- Persistent writable directories for SQLite and private work files.

The cloud Bot API currently documents a 20,000,000-byte `getFile` download limit and a 50,000,000-byte `sendVideo` upload limit. Defaults use those byte ceilings; operators may lower limits, not raise them beyond configured transport capability. `MB` is decimal megabytes; `MiB` is binary mebibytes. Recheck the linked API docs before changing limits. Version-sensitive source links and date are in [docs/sources.md](docs/sources.md).

## Run locally

```sh
cp .env.example .env
# Edit .env and set TELOXIDE_TOKEN; retain conservative limits.
mkdir -p data work
cargo run --release
```

The bot authenticates, registers commands, runs SQLite migrations, checks FFmpeg capabilities, and then long polls. A lock file prevents a second process using the same storage paths. The `/healthz` endpoint defaults to `127.0.0.1:8080/healthz`.

## Run with Docker Compose

```sh
cp .env.example .env
# Set TELOXIDE_TOKEN in .env
mkdir -p data work
# For rootless Docker, make these directories writable by UID 10001.
docker compose up --build -d && docker compose logs -f bot
```

Persistent bind mounts keep the database and temporary media across container replacement; videos are normally deleted after delivery or final failure/cancellation. Treat the work volume as sensitive and restrict host access. The health endpoint is bound inside the container and is not published by default. Configure CPU, memory, disk quota, and backups at host level; Compose CPU/memory constraints are included, while disk quotas are host-specific.

## Settings and operation

- Quality mode uses CRF 23 by default; CRF controls visual encoding quality, not exact size. Already-efficient sources can produce larger outputs.
- Target-size mode budgets audio and container reserve, uses two-pass H.264 encoding, and permits three bounded attempts. It only sends an output actually at or below the target and configured caps. Lowering resolution/audio or shortening a video remains the user's choice.
- Delivery is a playable video or document. Document delivery does not increase Telegram's upload limit.
- Use `/settings fast|balanced|smaller`, `/presets save NAME|apply ID|rename ID NAME|delete ID`, `/status`, `/cancel`, and `/privacy` in private chat.
- Saved preferences and up to five presets remain in SQLite until deleted. `/privacy` presents a delete-data action. Removing the server copy cannot remove copies in Telegram chats.

## Backup and recovery

Stop the bot before taking a consistent SQLite backup, or use SQLite's online backup mechanism. Do not copy a live DB file alone and assume consistency; coordinate WAL/SHM handling with the backup method. Store backups encrypted and access-controlled because records include Telegram file references and user preferences. A restart marks in-progress states interrupted or uncertain; it does not blindly retry uploads. Orphaned job directories are cleaned during startup. Restore the DB and work directory together to preserve drafts; otherwise ask users to resend source files.

## Tests and checks

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
cargo test --test media_smoke -- --nocapture
cargo build --release
```

The `media_smoke` test generates a short fixture with FFmpeg, performs a real target-size encode, and checks final bytes and streams; it requires FFmpeg with `libx264` and AAC. CI installs FFmpeg and runs this path. The test does not exercise a live Telegram account or remote Bot API.

## Configuration

See [.env.example](.env.example) for supported variables, units, and defaults. `TELOXIDE_TOKEN` is required. Keep `.env` out of version control. `DATABASE_URL` must be a local SQLite URL. Cloud transport caps and application caps are separate; validation rejects application caps above transport caps. Keep the health listener private. See [docs/sources.md](docs/sources.md) for authoritative Telegram and FFmpeg references.
