//! Atomic private (`0600`) JSON-file [`ScheduleStore`] backend.
//!
//! Reads via [`oms_platform_fs_safe::ConfinedRoot::read_file_bounded`] (zero symlink following,
//! bounded byte budget) and writes atomically via [`oms_platform_user::private::replace_file`]
//! (private `0600` temp file from birth, `sync_all`, handle drop before Windows rename, symlink
//! refusal, atomic rename, and parent directory fsync). Holds zero open OS file handles at rest.

use std::{
    collections::BTreeSet,
    fmt,
    path::{Path, PathBuf},
    sync::{Mutex, PoisonError},
};

use oms_contracts::SessionId;
use oms_platform_fs_safe::{ConfinedRoot, FsSafeError};
use oms_platform_user::private;
use serde::{Deserialize, Serialize};

use crate::{
    error::AsyncJobsError,
    ids::ScheduleId,
    schedule::{
        ClaimedSchedule, CoalesceReport, MAX_SCHEDULE_EXPRESSION_LABEL_BYTES,
        MAX_SCHEDULE_PROMPT_BYTES, MissedRunPolicy, ScheduleStatus, ScheduledPromptRecord,
        store::{
            MAX_SCHEDULE_STORE_BYTES, MAX_STORED_SCHEDULES, ScheduleStore,
            compute_claimed_transition, compute_coalesce_update, prepare_trusted_store_dir,
            sort_session_records,
        },
    },
};

/// Current JSON envelope schema version for [`JsonScheduleStore`].
pub const JSON_SCHEDULE_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct JsonScheduleFile {
    schema_version: u32,
    schedules: Vec<ScheduledPromptRecord>,
}

/// Atomic private (`0600`) JSON-file persistence backend for [`crate::schedule::Scheduler`].
pub struct JsonScheduleStore {
    file_path: PathBuf,
    parent_dir: PathBuf,
    file_name: String,
    io_lock: Mutex<()>,
}

impl fmt::Debug for JsonScheduleStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JsonScheduleStore")
            .field("file_path", &self.file_path)
            .finish_non_exhaustive()
    }
}

impl JsonScheduleStore {
    /// Open (or prepare) an atomic private JSON schedule store at `file_path`.
    ///
    /// Rejects symlinks, empty file names, and untrusted parent directories fail-closed (`CS-34`).
    pub fn open(file_path: impl AsRef<Path>) -> Result<Self, AsyncJobsError> {
        let path = file_path.as_ref();
        let file_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| !name.is_empty() && !name.contains('/') && !name.contains('\\'))
            .ok_or_else(|| {
                AsyncJobsError::Storage(format!(
                    "schedule JSON store path `{}` has no valid UTF-8 file name",
                    path.display()
                ))
            })?
            .to_owned();
        let parent_dir = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
            _ => PathBuf::from("."),
        };

        prepare_trusted_store_dir(&parent_dir)?;
        if path.is_symlink() {
            return Err(AsyncJobsError::Storage(format!(
                "refusing symlink schedule store `{}`",
                path.display()
            )));
        }

        let store = Self {
            file_path: path.to_path_buf(),
            parent_dir,
            file_name,
            io_lock: Mutex::new(()),
        };
        // Validate existing file fail-closed on open if already present.
        let _existing = store.read_records_locked()?;
        Ok(store)
    }

    /// Borrow the underlying JSON file path.
    pub fn path(&self) -> &Path {
        &self.file_path
    }

    fn read_records_locked(&self) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError> {
        let root = ConfinedRoot::open(&self.parent_dir).map_err(|error| {
            AsyncJobsError::Storage(format!(
                "failed to open confined schedule directory `{}`: {error}",
                self.parent_dir.display()
            ))
        })?;
        let bounded = match root.read_file_bounded(&self.file_name, MAX_SCHEDULE_STORE_BYTES) {
            Ok(read) => read,
            Err(FsSafeError::NotFound { .. }) => return Ok(Vec::new()),
            Err(error) => {
                return Err(AsyncJobsError::Storage(format!(
                    "failed to read schedule JSON `{}`: {error}",
                    self.file_path.display()
                )));
            }
        };
        if bounded.truncated {
            return Err(AsyncJobsError::Storage(format!(
                "schedule JSON `{}` exceeds max size {MAX_SCHEDULE_STORE_BYTES} bytes",
                self.file_path.display()
            )));
        }
        let parsed: JsonScheduleFile = serde_json::from_slice(&bounded.bytes).map_err(|error| {
            AsyncJobsError::Storage(format!(
                "corrupt schedule JSON `{}`: {error}",
                self.file_path.display()
            ))
        })?;
        if parsed.schema_version != JSON_SCHEDULE_SCHEMA_VERSION {
            return Err(AsyncJobsError::Storage(format!(
                "unsupported schedule JSON schema_version {} (expected {JSON_SCHEDULE_SCHEMA_VERSION})",
                parsed.schema_version
            )));
        }
        if parsed.schedules.len() > MAX_STORED_SCHEDULES {
            return Err(AsyncJobsError::Storage(format!(
                "schedule JSON exceeds max record count {MAX_STORED_SCHEDULES}"
            )));
        }
        let mut seen_ids = BTreeSet::new();
        for record in &parsed.schedules {
            if record.session_id.as_u64() == 0 {
                return Err(AsyncJobsError::Storage(format!(
                    "corrupt zero session_id for schedule `{}` in `{}`",
                    record.id,
                    self.file_path.display()
                )));
            }
            if !seen_ids.insert(&record.id) {
                return Err(AsyncJobsError::Storage(format!(
                    "duplicate schedule id `{}` in `{}`",
                    record.id,
                    self.file_path.display()
                )));
            }
            if record.prompt.len() > MAX_SCHEDULE_PROMPT_BYTES {
                return Err(AsyncJobsError::Storage(format!(
                    "corrupt oversized prompt for schedule `{}` in `{}`",
                    record.id,
                    self.file_path.display()
                )));
            }
            if record.expression_label.len() > MAX_SCHEDULE_EXPRESSION_LABEL_BYTES {
                return Err(AsyncJobsError::Storage(format!(
                    "corrupt oversized expression_label for schedule `{}` in `{}`",
                    record.id,
                    self.file_path.display()
                )));
            }
            record.trigger.validate()?;
        }
        Ok(parsed.schedules)
    }

    fn write_records_locked(
        &self,
        schedules: &[ScheduledPromptRecord],
    ) -> Result<(), AsyncJobsError> {
        let payload = JsonScheduleFile {
            schema_version: JSON_SCHEDULE_SCHEMA_VERSION,
            schedules: schedules.to_vec(),
        };
        let mut bytes = serde_json::to_vec_pretty(&payload).map_err(|error| {
            AsyncJobsError::Storage(format!("failed to serialize schedule JSON: {error}"))
        })?;
        bytes.push(b'\n');
        if bytes.len() > MAX_SCHEDULE_STORE_BYTES {
            return Err(AsyncJobsError::CapacityExceeded(format!(
                "serialized schedule store ({} bytes) exceeds max {MAX_SCHEDULE_STORE_BYTES}",
                bytes.len()
            )));
        }
        private::replace_file(&self.file_path, &bytes).map_err(|error| {
            AsyncJobsError::Storage(format!(
                "failed to atomically persist schedule JSON `{}`: {error}",
                self.file_path.display()
            ))
        })
    }

    fn insert_checked(
        &self,
        record: ScheduledPromptRecord,
        max_live_for_session: Option<usize>,
    ) -> Result<(), AsyncJobsError> {
        if record.session_id.as_u64() == 0 {
            return Err(AsyncJobsError::InvalidArgument(
                "schedule session_id must be non-zero".to_owned(),
            ));
        }
        let _guard = self.io_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut records = self.read_records_locked()?;
        if let Some(session_limit) = max_live_for_session {
            let live_count = records
                .iter()
                .filter(|existing| {
                    existing.session_id == record.session_id && existing.status.is_live()
                })
                .count();
            if live_count >= session_limit {
                return Err(AsyncJobsError::CapacityExceeded(format!(
                    "scheduled prompt limit reached ({live_count}/{session_limit}); cancel one first"
                )));
            }
        }
        if records.len() >= MAX_STORED_SCHEDULES {
            return Err(AsyncJobsError::CapacityExceeded(format!(
                "schedule store limit ({MAX_STORED_SCHEDULES}) reached"
            )));
        }
        if records.iter().any(|existing| existing.id == record.id) {
            return Err(AsyncJobsError::AlreadyExists(format!(
                "schedule `{}` already exists",
                record.id
            )));
        }
        records.push(record);
        self.write_records_locked(&records)
    }
}

impl ScheduleStore for JsonScheduleStore {
    fn load_all(&self) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError> {
        let _guard = self.io_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut records = self.read_records_locked()?;
        sort_session_records(&mut records);
        Ok(records)
    }

    fn list_for_session(
        &self,
        session_id: SessionId,
        include_inactive: bool,
    ) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError> {
        let _guard = self.io_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut records: Vec<ScheduledPromptRecord> = self
            .read_records_locked()?
            .into_iter()
            .filter(|rec| {
                rec.session_id == session_id && (include_inactive || rec.status.is_live())
            })
            .collect();
        sort_session_records(&mut records);
        Ok(records)
    }

    fn get(&self, id: &ScheduleId) -> Result<Option<ScheduledPromptRecord>, AsyncJobsError> {
        let _guard = self.io_lock.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(self
            .read_records_locked()?
            .into_iter()
            .find(|rec| rec.id == *id))
    }

    fn insert(&self, record: ScheduledPromptRecord) -> Result<(), AsyncJobsError> {
        self.insert_checked(record, None)
    }

    fn insert_with_session_limit(
        &self,
        record: ScheduledPromptRecord,
        max_live_for_session: usize,
    ) -> Result<(), AsyncJobsError> {
        self.insert_checked(record, Some(max_live_for_session))
    }

    fn update(&self, record: ScheduledPromptRecord) -> Result<(), AsyncJobsError> {
        let _guard = self.io_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut records = self.read_records_locked()?;
        let slot = records
            .iter_mut()
            .find(|existing| existing.id == record.id)
            .ok_or_else(|| {
                AsyncJobsError::NotFound(format!("schedule `{}` not found", record.id))
            })?;
        *slot = record;
        self.write_records_locked(&records)
    }

    fn claim_due(
        &self,
        session_id: SessionId,
        now_unix_ms: u64,
    ) -> Result<Vec<ClaimedSchedule>, AsyncJobsError> {
        let _guard = self.io_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut records = self.read_records_locked()?;
        let mut due_indices: Vec<(u64, u64, usize)> = records
            .iter()
            .enumerate()
            .filter_map(|(index, rec)| {
                if rec.session_id == session_id && rec.status == ScheduleStatus::Active {
                    if let Some(due_at) = rec.next_fire_at_unix_ms {
                        if due_at <= now_unix_ms {
                            return Some((due_at, rec.created_at_unix_ms, index));
                        }
                    }
                }
                None
            })
            .collect();
        due_indices.sort_unstable();

        if due_indices.is_empty() {
            return Ok(Vec::new());
        }

        let mut claimed = Vec::with_capacity(due_indices.len());
        for (_due_at, _created, index) in due_indices {
            if let Some(slot) = records.get_mut(index) {
                let transition = compute_claimed_transition(slot, now_unix_ms)?;
                *slot = transition.claimed.clone();
                claimed.push(transition);
            }
        }
        self.write_records_locked(&records)?;
        Ok(claimed)
    }

    fn restore_unclaimed(
        &self,
        previous: &ScheduledPromptRecord,
        now_unix_ms: u64,
    ) -> Result<bool, AsyncJobsError> {
        let _guard = self.io_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut records = self.read_records_locked()?;
        let Some(slot) = records.iter_mut().find(|rec| rec.id == previous.id) else {
            return Ok(false);
        };
        if matches!(
            slot.status,
            ScheduleStatus::Cancelled | ScheduleStatus::Paused
        ) {
            return Ok(false);
        }
        let mut restored = previous.clone();
        restored.updated_at_unix_ms = now_unix_ms;
        *slot = restored;
        self.write_records_locked(&records)?;
        Ok(true)
    }

    fn restore_claimed_if_unchanged(
        &self,
        claimed: &ClaimedSchedule,
        now_unix_ms: u64,
    ) -> Result<bool, AsyncJobsError> {
        let _guard = self.io_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut records = self.read_records_locked()?;
        let Some(slot) = records.iter_mut().find(|rec| rec.id == claimed.claimed.id) else {
            return Ok(false);
        };
        if *slot != claimed.claimed {
            return Ok(false);
        }
        let mut restored = claimed.previous.clone();
        restored.updated_at_unix_ms = now_unix_ms;
        *slot = restored;
        self.write_records_locked(&records)?;
        Ok(true)
    }

    fn record_delivery_error(
        &self,
        id: &ScheduleId,
        error_message: &str,
        now_unix_ms: u64,
    ) -> Result<(), AsyncJobsError> {
        let _guard = self.io_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut records = self.read_records_locked()?;
        let slot = records
            .iter_mut()
            .find(|rec| rec.id == *id)
            .ok_or_else(|| AsyncJobsError::NotFound(format!("schedule `{id}` not found")))?;
        slot.last_error = Some(error_message.to_owned());
        slot.updated_at_unix_ms = now_unix_ms;
        self.write_records_locked(&records)
    }

    fn next_fire_at(&self, session_id: SessionId) -> Result<Option<u64>, AsyncJobsError> {
        let _guard = self.io_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let records = self.read_records_locked()?;
        Ok(records
            .iter()
            .filter(|rec| rec.session_id == session_id && rec.status == ScheduleStatus::Active)
            .filter_map(|rec| rec.next_fire_at_unix_ms)
            .min())
    }

    fn coalesce_missed(
        &self,
        session_id: SessionId,
        now_unix_ms: u64,
        policy: MissedRunPolicy,
    ) -> Result<CoalesceReport, AsyncJobsError> {
        let _guard = self.io_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut records = self.read_records_locked()?;
        let mut report = CoalesceReport::default();
        for slot in &mut records {
            if slot.session_id != session_id {
                continue;
            }
            if let Some((updated, missed_slots, pending_late)) =
                compute_coalesce_update(slot, now_unix_ms, policy)?
            {
                *slot = updated;
                report.schedules_affected = report.schedules_affected.saturating_add(1);
                report.total_missed_slots_coalesced = report
                    .total_missed_slots_coalesced
                    .saturating_add(missed_slots);
                if pending_late {
                    report.pending_late_fires = report.pending_late_fires.saturating_add(1);
                } else {
                    report.skipped_or_expired = report.skipped_or_expired.saturating_add(1);
                }
            }
        }
        if report.schedules_affected > 0 {
            self.write_records_locked(&records)?;
        }
        Ok(report)
    }
}
