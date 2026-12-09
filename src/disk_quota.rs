use std::{
    collections::HashMap,
    fs,
    path::Path,
    sync::{Arc, Mutex, PoisonError},
};

use thiserror::Error;

const UNTRACKED_FILES: &str = "__tycompress_untracked_root_files__";
const WORK_DIR_PROBE: &str = ".tycompress-write-check";
pub const DEFAULT_FREE_SPACE_MARGIN_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum DiskBudgetError {
    #[error("work-disk limit must be positive")]
    InvalidLimit,
    #[error(
        "work-disk limit exceeded: {used} bytes are reserved, requesting {requested} more, limit is {limit}"
    )]
    LimitExceeded {
        used: u64,
        requested: u64,
        limit: u64,
    },
    #[error("disk reservation already exists for job {0}")]
    AlreadyReserved(String),
    #[error("no disk reservation exists for job {0}")]
    ReservationMissing(String),
    #[error("work-disk byte count overflow")]
    Overflow,
    #[error("could not inspect work directory: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Clone)]
pub struct WorkDiskBudget {
    inner: Arc<BudgetInner>,
}

struct BudgetInner {
    limit_bytes: u64,
    state: Mutex<BudgetState>,
}

struct BudgetState {
    used_bytes: u64,
    job_bytes: HashMap<String, u64>,
}

/// A temporary disk reservation. Dropping it returns those bytes to the budget.
pub struct OutputReservation {
    inner: Arc<BudgetInner>,
    bytes: u64,
}

impl OutputReservation {
    /// Transfer a reservation from the encode phase to the job's persistent files.
    pub fn commit_to_job(mut self, job_id: &str, actual_bytes: u64) -> Result<(), DiskBudgetError> {
        if actual_bytes > self.bytes {
            return Err(DiskBudgetError::LimitExceeded {
                used: self.bytes,
                requested: actual_bytes - self.bytes,
                limit: self.bytes,
            });
        }
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let persistent = state
            .job_bytes
            .get(job_id)
            .copied()
            .ok_or_else(|| DiskBudgetError::ReservationMissing(job_id.to_owned()))?;
        let new_persistent = persistent
            .checked_add(actual_bytes)
            .ok_or(DiskBudgetError::Overflow)?;
        state.used_bytes -= self.bytes - actual_bytes;
        state.job_bytes.insert(job_id.to_owned(), new_persistent);
        self.bytes = 0;
        Ok(())
    }
}

impl WorkDiskBudget {
    pub fn new(limit_bytes: u64) -> Result<Self, DiskBudgetError> {
        Self::with_reservations(limit_bytes, HashMap::new())
    }

    /// Scan the work directory and reconstruct per-job reservations after restart.
    /// Symlinks are ignored and never followed.
    pub fn scan(work_dir: &Path, limit_bytes: u64) -> Result<Self, DiskBudgetError> {
        let reservations = scan_reservations(work_dir)?;
        Self::with_reservations(limit_bytes, reservations)
    }

    /// Rebuild usage after restart and set the ceiling from the filesystem's current free space,
    /// keeping a safety margin free for SQLite, logs, and unrelated host activity.
    pub fn scan_with_safety_margin(
        work_dir: &Path,
        safety_margin_bytes: u64,
    ) -> Result<Self, DiskBudgetError> {
        let reservations = scan_reservations(work_dir)?;
        let used_bytes = reservations
            .values()
            .try_fold(0_u64, |sum, bytes| sum.checked_add(*bytes))
            .ok_or(DiskBudgetError::Overflow)?;
        let available = fs2::available_space(work_dir)?;
        let capacity = used_bytes
            .checked_add(available.saturating_sub(safety_margin_bytes))
            .ok_or(DiskBudgetError::Overflow)?;
        Self::with_reservations(capacity, reservations)
    }

    fn with_reservations(
        limit_bytes: u64,
        job_bytes: HashMap<String, u64>,
    ) -> Result<Self, DiskBudgetError> {
        if limit_bytes == 0 {
            return Err(DiskBudgetError::InvalidLimit);
        }
        let used_bytes = job_bytes
            .values()
            .try_fold(0_u64, |sum, bytes| sum.checked_add(*bytes))
            .ok_or(DiskBudgetError::Overflow)?;
        if used_bytes > limit_bytes {
            return Err(DiskBudgetError::LimitExceeded {
                used: used_bytes,
                requested: 0,
                limit: limit_bytes,
            });
        }
        Ok(Self {
            inner: Arc::new(BudgetInner {
                limit_bytes,
                state: Mutex::new(BudgetState {
                    used_bytes,
                    job_bytes,
                }),
            }),
        })
    }

    pub fn limit_bytes(&self) -> u64 {
        self.inner.limit_bytes
    }

    pub fn used_bytes(&self) -> u64 {
        self.inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .used_bytes
    }

    pub fn try_reserve_job(&self, job_id: &str, bytes: u64) -> Result<(), DiskBudgetError> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if state.job_bytes.contains_key(job_id) {
            return Err(DiskBudgetError::AlreadyReserved(job_id.to_owned()));
        }
        let next = checked_usage(state.used_bytes, bytes, self.inner.limit_bytes)?;
        state.job_bytes.insert(job_id.to_owned(), bytes);
        state.used_bytes = next;
        Ok(())
    }

    /// Adjust a job's persistent reservation to its actual file usage.
    pub fn resize_job(&self, job_id: &str, bytes: u64) -> Result<(), DiskBudgetError> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let previous = state
            .job_bytes
            .get(job_id)
            .copied()
            .ok_or_else(|| DiskBudgetError::ReservationMissing(job_id.to_owned()))?;
        let next_used = if bytes > previous {
            checked_usage(state.used_bytes, bytes - previous, self.inner.limit_bytes)?
        } else {
            state.used_bytes - (previous - bytes)
        };
        state.job_bytes.insert(job_id.to_owned(), bytes);
        state.used_bytes = next_used;
        Ok(())
    }

    /// Record actual bytes left on disk after cleanup fails, even when usage is over the limit.
    /// New reservations remain blocked until usage falls back under the configured ceiling.
    pub fn reconcile_job_usage(
        &self,
        job_id: &str,
        actual_bytes: u64,
    ) -> Result<(), DiskBudgetError> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let previous = state
            .job_bytes
            .get(job_id)
            .copied()
            .ok_or_else(|| DiskBudgetError::ReservationMissing(job_id.to_owned()))?;
        let next_used = state
            .used_bytes
            .checked_sub(previous)
            .and_then(|used| used.checked_add(actual_bytes))
            .ok_or(DiskBudgetError::Overflow)?;
        state.job_bytes.insert(job_id.to_owned(), actual_bytes);
        state.used_bytes = next_used;
        Ok(())
    }

    pub fn release_job(&self, job_id: &str) -> Option<u64> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let released = state.job_bytes.remove(job_id)?;
        state.used_bytes -= released;
        Some(released)
    }

    /// Reserve the maximum possible encode output before starting FFmpeg.
    pub fn reserve_output(
        &self,
        job_id: &str,
        bytes: u64,
    ) -> Result<OutputReservation, DiskBudgetError> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !state.job_bytes.contains_key(job_id) {
            return Err(DiskBudgetError::ReservationMissing(job_id.to_owned()));
        }
        state.used_bytes = checked_usage(state.used_bytes, bytes, self.inner.limit_bytes)?;
        Ok(OutputReservation {
            inner: Arc::clone(&self.inner),
            bytes,
        })
    }
}

impl Drop for OutputReservation {
    fn drop(&mut self) {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.used_bytes -= self.bytes;
    }
}

fn checked_usage(used: u64, requested: u64, limit: u64) -> Result<u64, DiskBudgetError> {
    let next = used
        .checked_add(requested)
        .ok_or(DiskBudgetError::Overflow)?;
    if next > limit {
        return Err(DiskBudgetError::LimitExceeded {
            used,
            requested,
            limit,
        });
    }
    Ok(next)
}

fn scan_reservations(work_dir: &Path) -> Result<HashMap<String, u64>, DiskBudgetError> {
    let mut reservations = HashMap::new();
    let mut untracked = 0_u64;
    if work_dir.exists() {
        for entry in fs::read_dir(work_dir)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_symlink() {
                continue;
            }
            if kind.is_dir() {
                let id = entry.file_name().to_string_lossy().into_owned();
                let bytes = directory_bytes(&entry.path())?;
                if bytes > 0 {
                    reservations.insert(id, bytes);
                }
            } else if kind.is_file() && entry.file_name().to_str() != Some(WORK_DIR_PROBE) {
                untracked = untracked
                    .checked_add(entry.metadata()?.len())
                    .ok_or(DiskBudgetError::Overflow)?;
            }
        }
    }
    if untracked > 0 {
        reservations.insert(UNTRACKED_FILES.to_owned(), untracked);
    }
    Ok(reservations)
}

fn directory_bytes(path: &Path) -> Result<u64, DiskBudgetError> {
    let mut bytes = 0_u64;
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_symlink() {
            continue;
        }
        let size = if kind.is_dir() {
            directory_bytes(&entry.path())?
        } else if kind.is_file() {
            entry.metadata()?.len()
        } else {
            0
        };
        bytes = bytes.checked_add(size).ok_or(DiskBudgetError::Overflow)?;
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reservations_are_atomic_bounded_and_released() {
        let budget = WorkDiskBudget::new(100).expect("create budget");
        budget.try_reserve_job("job-a", 60).expect("reserve job");
        assert!(matches!(
            budget.try_reserve_job("job-b", 41),
            Err(DiskBudgetError::LimitExceeded { .. })
        ));
        assert_eq!(budget.used_bytes(), 60);
        assert!(matches!(
            budget.try_reserve_job("job-a", 1),
            Err(DiskBudgetError::AlreadyReserved(_))
        ));
        assert_eq!(budget.release_job("job-a"), Some(60));
        assert_eq!(budget.used_bytes(), 0);
        assert_eq!(budget.release_job("job-a"), None);
    }

    #[test]
    fn cleanup_reconciliation_records_actual_usage_even_over_limit() {
        let budget = WorkDiskBudget::new(100).expect("create budget");
        budget.try_reserve_job("job-a", 40).expect("reserve job");

        budget
            .reconcile_job_usage("job-a", 120)
            .expect("account files left after failed cleanup");
        assert_eq!(budget.used_bytes(), 120);
        assert!(matches!(
            budget.try_reserve_job("job-b", 1),
            Err(DiskBudgetError::LimitExceeded { .. })
        ));
        budget
            .reconcile_job_usage("job-a", 50)
            .expect("record smaller actual remainder after partial cleanup");
        assert_eq!(budget.used_bytes(), 50);
    }

    #[test]
    fn persistent_reservations_can_be_resized_and_output_reservation_is_temporary() {
        let budget = WorkDiskBudget::new(100).expect("create budget");
        budget.try_reserve_job("job-a", 40).expect("reserve input");
        budget.resize_job("job-a", 30).expect("shrink to actual");
        {
            let output = budget
                .reserve_output("job-a", 50)
                .expect("reserve encode output");
            assert_eq!(budget.used_bytes(), 80);
            output
                .commit_to_job("job-a", 30)
                .expect("keep actual output reserved after encoding");
        }
        assert_eq!(budget.used_bytes(), 60);
        assert_eq!(budget.release_job("job-a"), Some(60));
        assert_eq!(budget.used_bytes(), 0);

        budget
            .try_reserve_job("job-b", 30)
            .expect("reserve next job");
        assert!(matches!(
            budget.resize_job("job-b", 101),
            Err(DiskBudgetError::LimitExceeded { .. })
        ));
        assert_eq!(budget.used_bytes(), 30);
    }

    #[test]
    fn scan_rebuilds_job_usage_and_ignores_symlinks() {
        let directory = tempfile::tempdir().expect("temporary work dir");
        let job = directory.path().join("job-a");
        fs::create_dir(&job).expect("create job dir");
        fs::write(job.join("source.bin"), [0_u8; 7]).expect("write source");
        fs::create_dir(job.join("nested")).expect("create nested dir");
        fs::write(job.join("nested/output.mp4"), [0_u8; 5]).expect("write output");
        fs::write(directory.path().join(WORK_DIR_PROBE), [0_u8; 99]).expect("write probe");
        let budget = WorkDiskBudget::scan(directory.path(), 20).expect("scan directory");
        assert_eq!(budget.used_bytes(), 12);
        assert!(budget.reserve_output("job-a", 8).is_ok());
        assert!(matches!(
            budget.reserve_output("missing", 1),
            Err(DiskBudgetError::ReservationMissing(_))
        ));
    }

    #[test]
    fn safety_margin_can_close_admission_when_free_space_is_reserved() {
        let directory = tempfile::tempdir().expect("temporary work dir");
        let job = directory.path().join("job-a");
        fs::create_dir(&job).expect("create job dir");
        fs::write(job.join("source.bin"), [0_u8; 7]).expect("write source");

        let budget = WorkDiskBudget::scan_with_safety_margin(directory.path(), u64::MAX)
            .expect("scan directory with full free-space margin");
        assert_eq!(budget.used_bytes(), 7);
        assert_eq!(budget.limit_bytes(), 7);
        assert!(matches!(
            budget.try_reserve_job("job-b", 1),
            Err(DiskBudgetError::LimitExceeded { .. })
        ));
    }

    #[cfg(unix)]
    #[test]
    fn scan_does_not_follow_symlinks() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().expect("temporary work dir");
        let outside = tempfile::tempdir().expect("outside directory");
        fs::write(outside.path().join("secret"), [0_u8; 50]).expect("write outside file");
        symlink(outside.path(), directory.path().join("job-link")).expect("create symlink");
        let budget = WorkDiskBudget::scan(directory.path(), 1).expect("scan directory");
        assert_eq!(budget.used_bytes(), 0);
    }
}
