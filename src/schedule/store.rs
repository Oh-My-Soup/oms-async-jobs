//! Persistent schedule storage trait, shared crash-safe claim/coalesce semantics, and
//! built-in [`InMemoryScheduleStore`], [`JsonScheduleStore`], and [`SqliteScheduleStore`] backends.

mod json;
mod sqlite;

use std::{
    fs,
    io::ErrorKind,
    path::{Component, Path, PathBuf},
    sync::{Mutex, MutexGuard, PoisonError},
};

use oms_contracts::SessionId;
use oms_platform_user::private;

pub use self::{
    json::{JSON_SCHEDULE_SCHEMA_VERSION, JsonScheduleStore},
    sqlite::SqliteScheduleStore,
};
use crate::{
    error::AsyncJobsError,
    ids::ScheduleId,
    schedule::{
        ClaimedSchedule, CoalesceReport, MissedRunPolicy, ScheduleStatus, ScheduledPromptRecord,
    },
};

/// Hard maximum byte size accepted when loading a JSON schedule store file (`CS-37`).
pub const MAX_SCHEDULE_STORE_BYTES: usize = 4 * 1024 * 1024;
/// Hard maximum total schedule records persisted in a single store (`CS-37`).
pub const MAX_STORED_SCHEDULES: usize = 4_096;

/// Durable storage abstraction backing [`crate::schedule::Scheduler`].
pub trait ScheduleStore: Send + Sync {
    /// Load every persisted schedule across all sessions.
    fn load_all(&self) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError>;

    /// List schedules owned by `session_id`, sorted by soonest `next_fire_at_unix_ms`.
    ///
    /// When `include_inactive` is `false`, returns only `Active` and `Paused` schedules.
    fn list_for_session(
        &self,
        session_id: SessionId,
        include_inactive: bool,
    ) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError>;

    /// Fetch a single schedule by [`ScheduleId`].
    fn get(&self, id: &ScheduleId) -> Result<Option<ScheduledPromptRecord>, AsyncJobsError>;

    /// Persist a newly created schedule atomically (rejecting duplicate IDs).
    fn insert(&self, record: ScheduledPromptRecord) -> Result<(), AsyncJobsError>;

    /// Persist a newly created schedule atomically while enforcing that the owning session has
    /// strictly fewer than `max_live_for_session` live (`Active` + `Paused`) schedules (`CS-37`).
    fn insert_with_session_limit(
        &self,
        record: ScheduledPromptRecord,
        max_live_for_session: usize,
    ) -> Result<(), AsyncJobsError> {
        let live_count = self.list_for_session(record.session_id, false)?.len();
        if live_count >= max_live_for_session {
            return Err(AsyncJobsError::CapacityExceeded(format!(
                "scheduled prompt limit reached ({live_count}/{max_live_for_session}); cancel one first"
            )));
        }
        self.insert(record)
    }

    /// Atomically replace an existing schedule by [`ScheduleId`].
    fn update(&self, record: ScheduledPromptRecord) -> Result<(), AsyncJobsError>;

    /// Atomically claim every due `Active` schedule for `session_id` at `now_unix_ms`.
    ///
    /// Advances `next_fire_at_unix_ms` (or marks `Completed` for one-shot / rate-limit / capped
    /// schedules), increments `run_count` and `missed_runs_coalesced`, and **persists to durable
    /// storage BEFORE returning** so a crash never re-fires a claimed slot.
    fn claim_due(
        &self,
        session_id: SessionId,
        now_unix_ms: u64,
    ) -> Result<Vec<ClaimedSchedule>, AsyncJobsError>;

    /// Roll back a previously claimed schedule when the delivery host reported `Busy`.
    ///
    /// Leaves the schedule untouched if it was concurrently paused or cancelled.
    /// Returns `true` if the pre-claim state was restored.
    fn restore_unclaimed(
        &self,
        previous: &ScheduledPromptRecord,
        now_unix_ms: u64,
    ) -> Result<bool, AsyncJobsError>;

    /// Compare-and-swap rollback of a claimed schedule when the delivery host reported `Busy`.
    ///
    /// Restores `claimed.previous` only if the currently persisted row still equals
    /// `claimed.claimed`, preventing concurrent claims, completions, pauses/resumes, or
    /// cancellations from being clobbered. Returns `true` if the pre-claim state was restored.
    fn restore_claimed_if_unchanged(
        &self,
        claimed: &ClaimedSchedule,
        now_unix_ms: u64,
    ) -> Result<bool, AsyncJobsError> {
        if self.get(&claimed.claimed.id)?.as_ref() != Some(&claimed.claimed) {
            return Ok(false);
        }
        self.restore_unclaimed(&claimed.previous, now_unix_ms)
    }

    /// Persist a redacted delivery error on `id`.
    fn record_delivery_error(
        &self,
        id: &ScheduleId,
        error_message: &str,
        now_unix_ms: u64,
    ) -> Result<(), AsyncJobsError>;

    /// Return the earliest `next_fire_at_unix_ms` among `Active` schedules for `session_id`.
    fn next_fire_at(&self, session_id: SessionId) -> Result<Option<u64>, AsyncJobsError>;

    /// Apply restart missed-run coalescing across overdue `Active` schedules for `session_id`.
    fn coalesce_missed(
        &self,
        session_id: SessionId,
        now_unix_ms: u64,
        policy: MissedRunPolicy,
    ) -> Result<CoalesceReport, AsyncJobsError>;
}

/// Compute the post-claim transition for a single due schedule record.
///
/// Advances recurrences strictly from `now_unix_ms` so missed slots collapse into a single late
/// execution rather than replaying every missed interval.
pub(crate) fn compute_claimed_transition(
    record: &ScheduledPromptRecord,
    now_unix_ms: u64,
) -> Result<ClaimedSchedule, AsyncJobsError> {
    let due_at = record.next_fire_at_unix_ms.ok_or_else(|| {
        AsyncJobsError::InvalidTransition(format!(
            "schedule `{}` has no next_fire_at_unix_ms to claim",
            record.id
        ))
    })?;
    let extra_missed_slots = record
        .trigger
        .count_extra_missed_slots(due_at, now_unix_ms)?;
    let next_run_count = record
        .run_count
        .checked_add(1)
        .ok_or(AsyncJobsError::NumericOverflow { field: "run_count" })?;

    let reached_cap = record
        .max_iterations
        .is_some_and(|limit| next_run_count >= u64::from(limit.get()));

    let next_fire_at_unix_ms = if reached_cap {
        None
    } else {
        record.trigger.next_recurrence_after_unix_ms(now_unix_ms)?
    };
    let next_status = if next_fire_at_unix_ms.is_some() {
        ScheduleStatus::Active
    } else {
        ScheduleStatus::Completed
    };

    let claimed = ScheduledPromptRecord {
        status: next_status,
        run_count: next_run_count,
        missed_runs_coalesced: record
            .missed_runs_coalesced
            .saturating_add(extra_missed_slots),
        updated_at_unix_ms: now_unix_ms,
        next_fire_at_unix_ms,
        last_fired_at_unix_ms: Some(now_unix_ms),
        last_error: None,
        ..record.clone()
    };

    Ok(ClaimedSchedule {
        previous: record.clone(),
        claimed,
        extra_missed_slots,
    })
}

/// Compute the restart coalescing update for an overdue `Active` record under `policy`.
///
/// Returns `Ok(Some((updated_record, missed_slots_added, is_pending_late_fire)))` when the
/// record is overdue at `now_unix_ms`, or `Ok(None)` if not overdue.
pub(crate) fn compute_coalesce_update(
    record: &ScheduledPromptRecord,
    now_unix_ms: u64,
    policy: MissedRunPolicy,
) -> Result<Option<(ScheduledPromptRecord, u64, bool)>, AsyncJobsError> {
    if record.status != ScheduleStatus::Active {
        return Ok(None);
    }
    let Some(due_at) = record.next_fire_at_unix_ms else {
        return Ok(None);
    };
    if due_at > now_unix_ms {
        return Ok(None);
    }

    let extra_missed = record
        .trigger
        .count_extra_missed_slots(due_at, now_unix_ms)?;
    match policy {
        MissedRunPolicy::CoalesceSingleLateFire => {
            // Pin `next_fire_at_unix_ms` to `now_unix_ms` so the overdue schedule fires exactly
            // once immediately on the next poll without re-counting the already-coalesced gap.
            let mut updated = record.clone();
            updated.missed_runs_coalesced =
                updated.missed_runs_coalesced.saturating_add(extra_missed);
            updated.next_fire_at_unix_ms = Some(now_unix_ms);
            updated.updated_at_unix_ms = now_unix_ms;
            Ok(Some((updated, extra_missed, true)))
        }
        MissedRunPolicy::SkipMissedToNextFuture => {
            // Skipping the overdue due slot itself counts as 1 missed slot plus any extra ones.
            let total_skipped = extra_missed.saturating_add(1);
            let next_future = record.trigger.next_recurrence_after_unix_ms(now_unix_ms)?;
            let mut updated = record.clone();
            updated.missed_runs_coalesced =
                updated.missed_runs_coalesced.saturating_add(total_skipped);
            updated.next_fire_at_unix_ms = next_future;
            if next_future.is_none() {
                updated.status = ScheduleStatus::Completed;
            }
            updated.updated_at_unix_ms = now_unix_ms;
            Ok(Some((updated, total_skipped, false)))
        }
    }
}

pub(crate) fn sort_session_records(records: &mut [ScheduledPromptRecord]) {
    records.sort_by(|left, right| {
        left.next_fire_at_unix_ms
            .unwrap_or(u64::MAX)
            .cmp(&right.next_fire_at_unix_ms.unwrap_or(u64::MAX))
            .then_with(|| left.created_at_unix_ms.cmp(&right.created_at_unix_ms))
            .then_with(|| left.id.cmp(&right.id))
    });
}

/// Reject symbolic-link or non-directory ancestor paths, create missing subdirectories privately,
/// and enforce owner-only trusted permissions (stripping group-write bits on Unix, `CS-34`).
pub(crate) fn prepare_trusted_store_dir(parent_dir: &Path) -> Result<(), AsyncJobsError> {
    reject_symlink_ancestors(parent_dir, true)?;

    let mut acc = PathBuf::new();
    let mut depth_after_root = 0usize;
    let mut creating = false;
    for component in parent_dir.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => {
                acc.push(component.as_os_str());
            }
            Component::CurDir => {
                if acc.as_os_str().is_empty() {
                    acc.push(".");
                }
            }
            Component::ParentDir => {
                acc.push("..");
                depth_after_root = depth_after_root.saturating_add(1);
                if creating || !check_ancestor_dir(&acc, depth_after_root, true)? {
                    return Err(AsyncJobsError::Storage(format!(
                        "missing parent traversal component in schedule directory `{}`",
                        parent_dir.display()
                    )));
                }
            }
            Component::Normal(seg) => {
                acc.push(seg);
                depth_after_root = depth_after_root.saturating_add(1);
                if !creating && !check_ancestor_dir(&acc, depth_after_root, true)? {
                    creating = true;
                }
                if creating {
                    private::create_trusted_dir(&acc).map_err(|error| {
                        AsyncJobsError::Storage(format!(
                            "failed to create trusted schedule directory `{}`: {error}",
                            acc.display()
                        ))
                    })?;
                }
            }
        }
    }

    private::create_trusted_dir(parent_dir).map_err(|error| {
        AsyncJobsError::Storage(format!(
            "untrusted schedule directory `{}`: {error}",
            parent_dir.display()
        ))
    })?;
    reject_symlink_ancestors(parent_dir, false)?;
    Ok(())
}

pub(crate) fn reject_symlink_ancestors(
    dir: &Path,
    allow_missing_tail: bool,
) -> Result<(), AsyncJobsError> {
    let mut acc = PathBuf::new();
    let mut depth_after_root = 0usize;
    for component in dir.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => {
                acc.push(component.as_os_str());
            }
            Component::CurDir => {
                if acc.as_os_str().is_empty() {
                    acc.push(".");
                }
            }
            Component::ParentDir => {
                acc.push("..");
                depth_after_root = depth_after_root.saturating_add(1);
                if !check_ancestor_dir(&acc, depth_after_root, allow_missing_tail)? {
                    return Ok(());
                }
            }
            Component::Normal(seg) => {
                acc.push(seg);
                depth_after_root = depth_after_root.saturating_add(1);
                if !check_ancestor_dir(&acc, depth_after_root, allow_missing_tail)? {
                    return Ok(());
                }
            }
        }
    }
    Ok(())
}

fn check_ancestor_dir(
    path: &Path,
    depth_after_root: usize,
    allow_missing_tail: bool,
) -> Result<bool, AsyncJobsError> {
    #[cfg(target_os = "macos")]
    if depth_after_root == 1
        && (path == Path::new("/var") || path == Path::new("/tmp") || path == Path::new("/etc"))
    {
        return Ok(true);
    }
    let _ = depth_after_root;
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if allow_missing_tail && error.kind() == ErrorKind::NotFound => {
            return Ok(false);
        }
        Err(error) => {
            return Err(AsyncJobsError::Storage(format!(
                "failed to inspect schedule directory ancestor `{}`: {error}",
                path.display()
            )));
        }
    };
    if meta.file_type().is_symlink() {
        return Err(AsyncJobsError::Storage(format!(
            "refusing symlink ancestor schedule directory `{}`",
            path.display()
        )));
    }
    if !meta.file_type().is_dir() {
        return Err(AsyncJobsError::Storage(format!(
            "refusing non-directory ancestor schedule path `{}`",
            path.display()
        )));
    }
    Ok(true)
}

/// Thread-safe in-memory [`ScheduleStore`] for ephemeral sessions and deterministic tests.
#[derive(Debug, Default)]
pub struct InMemoryScheduleStore {
    records: Mutex<Vec<ScheduledPromptRecord>>,
}

impl InMemoryScheduleStore {
    /// Create an empty in-memory schedule store.
    pub const fn new() -> Self {
        Self {
            records: Mutex::new(Vec::new()),
        }
    }

    fn lock_records(&self) -> MutexGuard<'_, Vec<ScheduledPromptRecord>> {
        self.records.lock().unwrap_or_else(PoisonError::into_inner)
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
        let mut records = self.lock_records();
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
        Ok(())
    }
}

impl ScheduleStore for InMemoryScheduleStore {
    fn load_all(&self) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError> {
        let mut list = self.lock_records().clone();
        sort_session_records(&mut list);
        Ok(list)
    }

    fn list_for_session(
        &self,
        session_id: SessionId,
        include_inactive: bool,
    ) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError> {
        let mut list: Vec<ScheduledPromptRecord> = self
            .lock_records()
            .iter()
            .filter(|rec| {
                rec.session_id == session_id && (include_inactive || rec.status.is_live())
            })
            .cloned()
            .collect();
        sort_session_records(&mut list);
        Ok(list)
    }

    fn get(&self, id: &ScheduleId) -> Result<Option<ScheduledPromptRecord>, AsyncJobsError> {
        Ok(self
            .lock_records()
            .iter()
            .find(|rec| rec.id == *id)
            .cloned())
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
        let mut records = self.lock_records();
        let slot = records
            .iter_mut()
            .find(|existing| existing.id == record.id)
            .ok_or_else(|| {
                AsyncJobsError::NotFound(format!("schedule `{}` not found", record.id))
            })?;
        *slot = record;
        Ok(())
    }

    fn claim_due(
        &self,
        session_id: SessionId,
        now_unix_ms: u64,
    ) -> Result<Vec<ClaimedSchedule>, AsyncJobsError> {
        let mut records = self.lock_records();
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

        let mut claimed = Vec::with_capacity(due_indices.len());
        for (_due_at, _created, index) in due_indices {
            if let Some(slot) = records.get_mut(index) {
                let transition = compute_claimed_transition(slot, now_unix_ms)?;
                *slot = transition.claimed.clone();
                claimed.push(transition);
            }
        }
        Ok(claimed)
    }

    fn restore_unclaimed(
        &self,
        previous: &ScheduledPromptRecord,
        now_unix_ms: u64,
    ) -> Result<bool, AsyncJobsError> {
        let mut records = self.lock_records();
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
        Ok(true)
    }

    fn restore_claimed_if_unchanged(
        &self,
        claimed: &ClaimedSchedule,
        now_unix_ms: u64,
    ) -> Result<bool, AsyncJobsError> {
        let mut records = self.lock_records();
        let Some(slot) = records.iter_mut().find(|rec| rec.id == claimed.claimed.id) else {
            return Ok(false);
        };
        if *slot != claimed.claimed {
            return Ok(false);
        }
        let mut restored = claimed.previous.clone();
        restored.updated_at_unix_ms = now_unix_ms;
        *slot = restored;
        Ok(true)
    }

    fn record_delivery_error(
        &self,
        id: &ScheduleId,
        error_message: &str,
        now_unix_ms: u64,
    ) -> Result<(), AsyncJobsError> {
        let mut records = self.lock_records();
        let slot = records
            .iter_mut()
            .find(|rec| rec.id == *id)
            .ok_or_else(|| AsyncJobsError::NotFound(format!("schedule `{id}` not found")))?;
        slot.last_error = Some(error_message.to_owned());
        slot.updated_at_unix_ms = now_unix_ms;
        Ok(())
    }

    fn next_fire_at(&self, session_id: SessionId) -> Result<Option<u64>, AsyncJobsError> {
        let records = self.lock_records();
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
        let mut records = self.lock_records();
        let mut report = CoalesceReport::default();
        for slot in records.iter_mut() {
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
        Ok(report)
    }
}
