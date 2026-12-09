# Implementation references

Version-sensitive checks for this implementation were made on 2026-12-09.

- [Telegram Bot API](https://core.telegram.org/bots/api) documents that the cloud Bot API's `getFile` download is currently limited to 20 MB. A local Bot API server removes the download-size limit and documents uploads up to 2,000 MB. The local-server mode is not implemented by this baseline.
- [Telegram `sendVideo`](https://core.telegram.org/bots/api/methods/sendvideo) documents a 50 MB upload maximum for video files and describes `supports_streaming`. The application defaults to a conservative 50,000,000-byte ceiling and exposes lower application caps.
- [Telegram `getFile`](https://core.telegram.org/bots/api/methods/getfile) states the 20 MB cloud download limit and that returned file paths remain valid for at least one hour.
- [teloxide 0.17.0](https://docs.rs/crate/teloxide/0.17.0) reports support for Bot API 9.1. The implementation uses teloxide's documented `Bot`, `download_file_stream`, dispatcher, callback, and request APIs. The exact crate version is pinned in `Cargo.toml` and resolved in `Cargo.lock`.
- [FFmpeg command documentation](https://ffmpeg.org/ffmpeg.html) documents `-progress` as periodic `key=value` output, ending with a `progress=continue` or `progress=end` marker, and documents `-nostdin`.
- [FFmpeg codec documentation](https://ffmpeg.org/ffmpeg-codecs.html) documents `libx264` and `-pass`/`-passlogfile` two-pass behavior. [FFmpeg all-options manual](https://ffmpeg.org/ffmpeg-all.html) describes using a null output for the first pass. TyCompress uses a conservative 2% (minimum 64 KiB) container reserve and bounded bitrate reductions; it then measures the complete MP4 and rejects any oversize result.
- [Rustup toolchain overrides](https://rust-lang.github.io/rustup/overrides.html) documents the checked-in `rust-toolchain.toml` mechanism. This repository pins the installed stable toolchain and includes `rustfmt` and `clippy` components.
- [SQLite WAL documentation](https://www.sqlite.org/wal.html) documents single-writer behavior, checkpointing, WAL sidecar files, and possible `SQLITE_BUSY` cases. The bot enables WAL and a five-second busy timeout, limits the pool to one connection, and ignores `-wal`/`-shm` sidecars in Git.

Telegram file-size numbers can change. Recheck the linked API pages before raising defaults or advertising larger cloud transfers. File upload/download limits are distinct from ordinary Telegram client limits and application quotas.
