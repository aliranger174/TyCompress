# Queue, recovery, and retention

TyCompress is a single-instance service. A filesystem lock prevents a second process using the same configured lock path from polling or dispatching jobs. Keep the SQLite database and work directory on persistent local storage, and back them up together when you need to preserve open drafts.

## Admission and queueing

An incoming supported video is admitted to SQLite in one transaction before TyCompress acknowledges it. The transaction checks the per-user and global active-draft limits and deduplicates repeated Telegram submissions by user and source message ID. Sending the same file again as a new Telegram message creates a new draft.

Pressing Compress stores an immutable settings snapshot and a queued job in the same transaction before the bot reports that the job was accepted. The bounded dispatcher uses persistent SQLite claims, schedules users round-robin, and allows at most one claimed job per user. `MAX_QUEUE` bounds both globally active drafts/jobs and waiting jobs; `ENCODE_CONCURRENCY` bounds simultaneous encodes. The default is one global encode at a time.

## Work-disk admission

At startup the app totals retained files under `WORK_DIR` and computes an application-level ceiling from that usage plus currently available filesystem space, less `WORK_DISK_SAFETY_MARGIN_BYTES` (default 256 MiB). Each incoming job reserves `APP_MAX_INPUT_BYTES` before `getFile`; after download, the reservation shrinks to actual input bytes. Before encoding, the job reserves the effective output cap and, for target-size mode, `WORK_DISK_ENCODE_SCRATCH_BYTES` (default 64 MiB). FFmpeg runs in a process group, and the worker checks the complete job directory against the reserved bound every 250 ms, stopping the group and deleting partial output if it grows past the cap. On cleanup, reservations are released only after files are removed; if removal fails, actual remaining usage is reconciled. Startup recovery rebuilds the budget from disk.

This is an application-level reservation, not an OS-enforced quota. Another process can consume filesystem space after startup, so use a dedicated filesystem or host/container quota and monitor free space. The safety margin protects capacity for SQLite, logs, and other host activity but cannot prevent external writes.

## Restart recovery

At startup TyCompress runs migrations and reconciles stored state before polling:

- Jobs that were queued but had not started remain queued and can be claimed again.
- Active encoding or verification work is marked interrupted. It is not silently re-encoded.
- A process restart during upload is marked uncertain delivery because Telegram may already have accepted the file. TyCompress never automatically resends that job.
- An ingestion that was interrupted is marked interrupted. A draft whose private input still exists remains available until its normal expiry; recoverable drafts are not treated as accepted queue jobs.
- Work directories that do not correspond to a live draft are removed. Local Bot API server files are never changed or deleted by TyCompress.

The polling framework acknowledges Telegram updates according to its long-polling behavior. Durable acceptance begins when TyCompress writes the submission or confirmed job to SQLite; an update that fails before that point may need to be resent.

## Expiry and cleanup

`DRAFT_RETENTION_HOURS` (default 24) is the lifetime for abandoned drafts and job records. Startup and periodic maintenance expire stale records and callback tokens, then remove their private working directories. User defaults and presets are stored separately and remain until the user deletes saved data.

Private input, output, and temporary encode files are removed after successful delivery, final failure, or cancellation. An upload interrupted after Telegram may have accepted it is reported as uncertain; its local files are still cleaned rather than retained for blind retry. Telegram copies already sent or received are outside TyCompress's deletion control.

## Live job progress and flood control

Once an encode starts, TyCompress creates one Telegram status message and edits it as the job moves through encoding, output verification, upload-slot wait, upload, and delivery. During encoding, the message refreshes elapsed time every 15 seconds; phase changes are shown immediately. This is an elapsed-time and phase indicator, not a percentage or completion-time estimate. If the progress message cannot be created or edited, the job continues and logs the notification failure.

For progress-message requests and media delivery, an explicit Telegram `retry_after` response is honored for at most two retries, and no individual wait exceeds 30 seconds. Other request errors are not automatically retried. In particular, network timeouts and ambiguous upload outcomes remain uncertain rather than being resent blindly. Other Bot API methods do not yet use a general retry layer.

## Shutdown and backups

SIGINT/SIGTERM stops new polling, signals active work to cancel, and allows up to ten seconds for the queue dispatcher and workers to finish. FFmpeg runs in its own process group; cancellation and per-job timeouts send TERM, wait two seconds, then send KILL and reap the child. A cancellation during Telegram upload can still leave delivery uncertain.

SQLite uses WAL mode and a five-second busy timeout. For a consistent backup, stop the bot first or use SQLite's online backup mechanism. Do not copy only the main database file while it is live and ignore its WAL sidecar. Encrypt and access-control backups because they can contain Telegram file references and saved preferences.

## Known operational gaps

This build does not yet provide a general retry layer for every Telegram method, update-ID deduplication beyond submission/callback idempotency, or a persistent user-facing retry action for failed uploads. The work-disk budget is not a kernel-enforced quota. Configure host/container disk capacity and CPU/memory limits, monitor disk use, and do not expose the bot as a high-volume public service without further hardening.
