# TyCompress
Hello!

TyCompress is a single-instance Rust Telegram bot that accepts videos in private chats, inspects them, and waits for explicit confirmation before encoding. It stores defaults, presets, drafts, and job state in SQLite; uses bounded Tokio workers; and transcodes supported files with FFmpeg to H.264/AAC MP4.

## Current scope

The implemented submission path accepts Telegram videos and video documents with MP4, MOV, MKV, WebM, or AVI hints; `ffprobe` validates downloaded media rather than trusting filenames or MIME types. The bot offers Fast, Balanced, and Smaller presets; quality (CRF) or maximum-size mode; resolution ceilings; AAC bitrate or mute; encoder speed; and video/document delivery. Output is checked for container, codecs, dimensions, duration, and byte limits before delivery. HDR, interlaced, non-square-pixel, and greater-than-stereo audio inputs are rejected. Subtitles and extra streams/metadata are omitted. Cloud Bot API is the default; an optional local Bot API transport is supported when configured with a private shared file volume.

Per-video controls include fixed 24/30/60 fps and trim points, and the SQLite queue uses bounded round-robin claims with one active job per user. Safe queued jobs survive restart; interrupted encodes are marked interrupted, and an upload interrupted during restart is marked uncertain rather than blindly retried. Active jobs update one Telegram status message with their current phase and elapsed time. Explicit Telegram `retry_after` responses on progress-message requests and media delivery are retried at most twice, with each wait capped at 30 seconds; network failures and uncertain delivery outcomes are not replayed. Draft expiry and orphan cleanup run on startup and periodically. Work-disk admission reconstructs retained usage at startup, reserves the configured maximum input before downloading, and reserves the output cap plus two-pass scratch before encoding. This is an application-level budget, not an OS-enforced quota; host-level quotas and monitoring are still recommended. The implementation still lacks a general retry layer for every Bot API method. Cancellation during upload can have an uncertain delivery outcome; a video already accepted by Telegram cannot be recalled. Do not deploy this as a public high-volume service without further hardening and end-to-end testing.

## Requirements and limits

- Linux host or Docker, with the Rust toolchain pinned in `rust-toolchain.toml` for local builds.
- FFmpeg and ffprobe built with `libx264`, AAC, MP4 muxer, and `scale` filter.
- A Telegram bot token from [@BotFather](https://t.me/BotFather).
- Persistent writable directories for SQLite and private work files.

The cloud Bot API currently documents a 20,000,000-byte `getFile` download limit and a 50,000,000-byte `sendVideo` upload limit. The defaults use 20,000,000-byte input and 50,000,000-byte output caps; operators can lower them, and cloud mode rejects higher transport caps. The local Bot API documents downloads without a size limit and uploads up to 2,000 MB, but TyCompress still enforces its own application input/output caps. `MB` is decimal megabytes; `MiB` is binary mebibytes. Recheck the linked API docs before changing limits. Version-sensitive source links and date are in [docs/sources.md](docs/sources.md).

## Optional local Bot API server

The normal Compose deployment stays on Telegram's cloud API. To opt into local mode, first obtain `api_id` and `api_hash` from [my.telegram.org](https://my.telegram.org) and add `TELEGRAM_API_ID` and `TELEGRAM_API_HASH` to your private `.env` file. These are Telegram application credentials, separate from the BotFather bot token; never commit them.

Before switching a bot from the cloud API to a local Bot API server for the first time, follow Telegram's [official migration instructions](https://github.com/tdlib/telegram-bot-api#moving-a-bot-to-a-local-server) and call `logOut` on the cloud API. Only one API server should poll this bot at a time. The overlay uses the community-maintained `aiogram/telegram-bot-api:10.5` image, which packages Telegram's official `tdlib/telegram-bot-api` server; it binds only to the Compose network and publishes no host port.

```sh
# Add TELEGRAM_API_ID and TELEGRAM_API_HASH to .env first.
docker compose -f compose.yaml -f compose.local-api.yaml up -d telegram-bot-api
docker compose -f compose.yaml -f compose.local-api.yaml logs -f telegram-bot-api
# Once the local API server is ready, start TyCompress against it.
docker compose -f compose.yaml -f compose.local-api.yaml up --build -d bot
```

The API server stores received files under `/var/lib/telegram-bot-api`. Compose mounts that same named volume read-only into TyCompress at the same path. The bot validates each absolute `getFile` path beneath that configured root, opens it without following symlinks, and copies it into its private per-job directory under the regular app byte cap before probing. The container runs as UID 101 to match the file owner in the selected image. Keep the local API service private, protect the named volume, and allocate disk for the server's copy plus TyCompress's private input, output, and temporary encode files. The profile leaves TyCompress's 20 MB input and 50 MB output caps unchanged; raise `APP_MAX_INPUT_BYTES`, `APP_MAX_OUTPUT_BYTES`, and their matching `TELEGRAM_*_LIMIT_BYTES` values only after setting appropriate disk and processing budgets. Local mode requires Linux `openat2` support for the safe file open; startup validates the shared root and ingestion fails closed if the kernel cannot provide the required safe lookup.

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
# For rootless Docker, make these directories writable by UID 101.
docker compose up --build -d && docker compose logs -f bot
```

Persistent bind mounts keep the database and temporary media across container replacement; videos are normally deleted after delivery or final failure/cancellation. Treat the work volume as sensitive and restrict host access. The health endpoint is bound inside the container and is not published by default. The app computes its admission ceiling from retained work files plus currently available filesystem space, minus `WORK_DISK_SAFETY_MARGIN_BYTES`; it reserves `APP_MAX_INPUT_BYTES` for each admitted ingestion, and an output allowance plus `WORK_DISK_ENCODE_SCRATCH_BYTES` for target-size encodes. Input reservations shrink to actual bytes after download. Keep the work directory on a dedicated filesystem or use a host/container disk quota as well: other processes can consume free space after the startup calculation, and an application reservation is not a kernel-enforced quota. Compose CPU/memory constraints are included. The bot runs as UID 101 so the optional local Bot API profile can expose its shared media volume read-only without granting broader access.

## Settings and operation

- Quality mode uses CRF 23 by default; CRF controls visual encoding quality, not exact size. Already-efficient sources can produce larger outputs.
- Target-size mode budgets audio and container reserve, uses two-pass H.264 encoding, and permits three bounded attempts. It only sends an output actually at or below the target and configured caps. Lowering resolution/audio or shortening a video remains the user's choice.
- Delivery is a playable video or document. Document delivery does not increase Telegram's upload limit.
- Use `/settings fast|balanced|smaller`, `/presets save NAME|apply ID|rename ID NAME|delete ID`, `/status`, `/cancel`, and `/privacy` in private chat. See [per-video controls](docs/controls.md) for frame-rate and trim behavior.
- Saved preferences and up to five presets remain in SQLite until deleted. `/privacy` presents a delete-data action. Removing the server copy cannot remove copies in Telegram chats.

## Backup and recovery

Stop the bot before taking a consistent SQLite backup, or use SQLite's online backup mechanism. Do not copy a live DB file alone and assume consistency; coordinate WAL/SHM handling with the backup method. Store backups encrypted and access-controlled because records include Telegram file references and user preferences. A restart preserves unstarted queued jobs, marks interrupted work clearly, and never blindly retries an upload whose result may be uncertain. Orphaned job directories are reconciled at startup; periodic expiry removes stale drafts and metadata. Restore the DB and work directory together to preserve drafts; otherwise ask users to resend source files. See [queue, recovery, and retention](docs/reliability.md) for the exact behavior and remaining reliability gaps.

## Tests and checks

```sh
cargo fmt --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked
cargo test --locked --test media_smoke -- --nocapture
cargo test --locked --test telegram_api -- --nocapture
cargo build --locked --release
```

The `media_smoke` tests generate short fixtures with FFmpeg, exercise both target-size and quality encodes with trimming/frame-rate selection, and inspect the resulting files. The `telegram_api` integration suite also requires FFmpeg with `libx264` and AAC; it uses a local mock Bot API (no live Telegram account or credentials) to verify the confirmation-gated download/encode/multipart-upload flow, duplicate submissions, a foreign user's callback, and an expired file reference. CI installs FFmpeg and runs both integration suites.

## Configuration

See [.env.example](.env.example) for supported variables, units, and defaults. `TELOXIDE_TOKEN` is required. Keep `.env` out of version control. `DATABASE_URL` must be a local SQLite URL. `WORK_DISK_SAFETY_MARGIN_BYTES` is the free-space reserve (default 268,435,456 bytes); `WORK_DISK_ENCODE_SCRATCH_BYTES` is the extra two-pass encoder-log allowance (default 67,108,864 bytes). Cloud transport caps and application caps are separate; validation rejects application caps above transport caps. Keep the health listener private. See [docs/sources.md](docs/sources.md) for authoritative Telegram and FFmpeg references.
