//! Hardened private (`0600`) SQLite WAL [`ScheduleStore`] backend.
//!
//! Rejects symlinks and non-regular files on both the database file and its `-wal`/`-shm`/
//! `-journal` sidecars, enforces WAL + `synchronous = FULL` + `BEGIN IMMEDIATE` transactional
//! claims, and drops the SQLite handle cleanly on `Drop` so Windows temporary directories can
//! always be removed cleanly after closing the store.

use std::{
    ffi::OsString,
    fmt, fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{Mutex, MutexGuard, PoisonError},
    thread,
    time::{Duration, Instant},
};

use oms_contracts::SessionId;
use oms_platform_user::{canonicalize as canonicalize_user_path, private};
use rusqlite::{
    Connection, ErrorCode, OpenFlags, OptionalExtension, Row, TransactionBehavior, params,
};

use crate::{
    error::AsyncJobsError,
    ids::ScheduleId,
    schedule::{
        ClaimedSchedule, CoalesceReport, MaxIterations, MissedRunPolicy, ScheduleDeliveryMode,
        ScheduleOrigin, ScheduleStatus, ScheduledPromptRecord, TriggerKind,
        store::{
            MAX_STORED_SCHEDULES, ScheduleStore, compute_claimed_transition,
            compute_coalesce_update, prepare_trusted_store_dir,
        },
    },
};

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const BUSY_PAUSE: Duration = Duration::from_millis(5);
const SQLITE_SIDECAR_SUFFIXES: &[&str] = &["-wal", "-shm", "-journal"];

// Process-wide mutex (`CS-21`): serializes initial private (`0600`) database file creation and
// symlink/sidecar verification across distinct `SqliteScheduleStore::open` calls targeting the
// same path in this process. Store creation is rare, and a single global lock avoids maintaining
// an unbounded per-path lock registry (`CS-37`).
static CREATE_LOCK: Mutex<()> = Mutex::new(());

/// Durable private (`0600`) SQLite WAL store for scheduled prompts and heartbeats.
pub struct SqliteScheduleStore {
    conn: Mutex<Connection>,
    path: Option<PathBuf>,
}

impl fmt::Debug for SqliteScheduleStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SqliteScheduleStore")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl SqliteScheduleStore {
    /// Open or create a private `0600` SQLite WAL schedule store at `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, AsyncJobsError> {
        let path = path.as_ref();
        let file_name = path.file_name().ok_or_else(|| {
            AsyncJobsError::Storage(format!(
                "schedule sqlite path `{}` has no valid file name",
                path.display()
            ))
        })?;
        let parent_dir = resolve_sqlite_parent_dir(path);
        prepare_trusted_store_dir(parent_dir)?;
        // Canonicalize the already-verified parent directory so OS-managed root symlinks such as
        // macOS `/var -> /private/var` do not trip `SQLITE_OPEN_NOFOLLOW`, while keeping the leaf
        // filename uncanonicalized so leaf and sidecar symlinks remain rejected fail-closed.
        let canonical_parent = canonicalize_user_path(parent_dir).map_err(|error| {
            AsyncJobsError::Storage(format!(
                "failed to canonicalize schedule sqlite directory `{}`: {error}",
                parent_dir.display()
            ))
        })?;
        let open_path = canonical_parent.join(file_name);

        let conn = {
            let _create_guard = CREATE_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
            prepare_private_sqlite_file_locked(&open_path)?;
            Connection::open_with_flags(
                &open_path,
                OpenFlags::SQLITE_OPEN_READ_WRITE
                    | OpenFlags::SQLITE_OPEN_CREATE
                    | OpenFlags::SQLITE_OPEN_NO_MUTEX
                    | OpenFlags::SQLITE_OPEN_NOFOLLOW,
            )
            .map_err(sqlite_err)?
        };

        configure_and_init(&conn, true)?;
        harden_sqlite_sidecars(&open_path)?;

        Ok(Self {
            conn: Mutex::new(conn),
            path: Some(open_path),
        })
    }

    /// Open an isolated in-memory SQLite schedule store for deterministic tests.
    pub fn open_in_memory() -> Result<Self, AsyncJobsError> {
        let conn = Connection::open_in_memory().map_err(sqlite_err)?;
        configure_and_init(&conn, false)?;
        Ok(Self {
            conn: Mutex::new(conn),
            path: None,
        })
    }

    /// Return the disk path if this store is file-backed.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    fn lock_conn(&self) -> MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn insert_checked(
        &self,
        record: &ScheduledPromptRecord,
        max_live_for_session: Option<usize>,
    ) -> Result<(), AsyncJobsError> {
        let mut conn = self.lock_conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sqlite_err)?;

        if let Some(session_limit) = max_live_for_session {
            let sid_i64 = u64_to_i64(record.session_id.as_u64(), "session_id")?;
            let live: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM scheduled_prompts
                     WHERE session_id = ?1 AND status IN ('active', 'paused')",
                    params![sid_i64],
                    |row| row.get(0),
                )
                .map_err(sqlite_err)?;
            let live_usize = usize::try_from(live).unwrap_or(usize::MAX);
            if live_usize >= session_limit {
                return Err(AsyncJobsError::CapacityExceeded(format!(
                    "scheduled prompt limit reached ({live_usize}/{session_limit}); cancel one first"
                )));
            }
        }

        let total: i64 = tx
            .query_row("SELECT COUNT(*) FROM scheduled_prompts", [], |row| {
                row.get(0)
            })
            .map_err(sqlite_err)?;
        let total_usize = usize::try_from(total).unwrap_or(usize::MAX);
        if total_usize >= MAX_STORED_SCHEDULES {
            return Err(AsyncJobsError::CapacityExceeded(format!(
                "schedule store limit ({MAX_STORED_SCHEDULES}) reached"
            )));
        }

        let exists: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM scheduled_prompts WHERE id = ?1",
                params![record.id.as_str()],
                |row| row.get(0),
            )
            .optional()
            .map_err(sqlite_err)?;
        if exists.is_some() {
            return Err(AsyncJobsError::AlreadyExists(format!(
                "schedule `{}` already exists",
                record.id
            )));
        }

        insert_record_tx(&tx, record)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(())
    }
}

impl ScheduleStore for SqliteScheduleStore {
    fn load_all(&self) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError> {
        let conn = self.lock_conn();
        let mut stmt = conn
            .prepare(
                "SELECT id, session_id, status, origin, delivery_mode, label, prompt,
                        trigger_json, expression_label, max_iterations, run_count,
                        missed_runs_coalesced, created_at_unix_ms, updated_at_unix_ms,
                        next_fire_at_unix_ms, last_fired_at_unix_ms, last_error
                 FROM scheduled_prompts
                 ORDER BY CASE WHEN next_fire_at_unix_ms IS NULL THEN 1 ELSE 0 END ASC,
                          next_fire_at_unix_ms ASC, created_at_unix_ms ASC, id ASC",
            )
            .map_err(sqlite_err)?;
        collect_rows(&mut stmt, [])
    }

    fn list_for_session(
        &self,
        session_id: SessionId,
        include_inactive: bool,
    ) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError> {
        let sid_i64 = u64_to_i64(session_id.as_u64(), "session_id")?;
        let conn = self.lock_conn();
        let sql = if include_inactive {
            "SELECT id, session_id, status, origin, delivery_mode, label, prompt,
                    trigger_json, expression_label, max_iterations, run_count,
                    missed_runs_coalesced, created_at_unix_ms, updated_at_unix_ms,
                    next_fire_at_unix_ms, last_fired_at_unix_ms, last_error
             FROM scheduled_prompts
             WHERE session_id = ?1
             ORDER BY CASE WHEN next_fire_at_unix_ms IS NULL THEN 1 ELSE 0 END ASC,
                      next_fire_at_unix_ms ASC, created_at_unix_ms ASC, id ASC"
        } else {
            "SELECT id, session_id, status, origin, delivery_mode, label, prompt,
                    trigger_json, expression_label, max_iterations, run_count,
                    missed_runs_coalesced, created_at_unix_ms, updated_at_unix_ms,
                    next_fire_at_unix_ms, last_fired_at_unix_ms, last_error
             FROM scheduled_prompts
             WHERE session_id = ?1 AND status IN ('active', 'paused')
             ORDER BY CASE WHEN next_fire_at_unix_ms IS NULL THEN 1 ELSE 0 END ASC,
                      next_fire_at_unix_ms ASC, created_at_unix_ms ASC, id ASC"
        };
        let mut stmt = conn.prepare(sql).map_err(sqlite_err)?;
        collect_rows(&mut stmt, params![sid_i64])
    }

    fn get(&self, id: &ScheduleId) -> Result<Option<ScheduledPromptRecord>, AsyncJobsError> {
        let conn = self.lock_conn();
        let mut stmt = conn
            .prepare(
                "SELECT id, session_id, status, origin, delivery_mode, label, prompt,
                        trigger_json, expression_label, max_iterations, run_count,
                        missed_runs_coalesced, created_at_unix_ms, updated_at_unix_ms,
                        next_fire_at_unix_ms, last_fired_at_unix_ms, last_error
                 FROM scheduled_prompts
                 WHERE id = ?1",
            )
            .map_err(sqlite_err)?;
        let rows = collect_rows(&mut stmt, params![id.as_str()])?;
        Ok(rows.into_iter().next())
    }

    fn insert(&self, record: ScheduledPromptRecord) -> Result<(), AsyncJobsError> {
        self.insert_checked(&record, None)
    }

    fn insert_with_session_limit(
        &self,
        record: ScheduledPromptRecord,
        max_live_for_session: usize,
    ) -> Result<(), AsyncJobsError> {
        self.insert_checked(&record, Some(max_live_for_session))
    }

    fn update(&self, record: ScheduledPromptRecord) -> Result<(), AsyncJobsError> {
        let mut conn = self.lock_conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sqlite_err)?;
        let updated_rows = update_record_tx(&tx, &record)?;
        if updated_rows == 0 {
            return Err(AsyncJobsError::NotFound(format!(
                "schedule `{}` not found",
                record.id
            )));
        }
        tx.commit().map_err(sqlite_err)?;
        Ok(())
    }

    fn claim_due(
        &self,
        session_id: SessionId,
        now_unix_ms: u64,
    ) -> Result<Vec<ClaimedSchedule>, AsyncJobsError> {
        let sid_i64 = u64_to_i64(session_id.as_u64(), "session_id")?;
        let now_i64 = u64_to_i64(now_unix_ms, "now_unix_ms")?;

        let mut conn = self.lock_conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sqlite_err)?;

        let due_records = {
            let mut stmt = tx
                .prepare(
                    "SELECT id, session_id, status, origin, delivery_mode, label, prompt,
                            trigger_json, expression_label, max_iterations, run_count,
                            missed_runs_coalesced, created_at_unix_ms, updated_at_unix_ms,
                            next_fire_at_unix_ms, last_fired_at_unix_ms, last_error
                     FROM scheduled_prompts
                     WHERE session_id = ?1
                       AND status = 'active'
                       AND next_fire_at_unix_ms IS NOT NULL
                       AND next_fire_at_unix_ms <= ?2
                     ORDER BY next_fire_at_unix_ms ASC, created_at_unix_ms ASC, id ASC",
                )
                .map_err(sqlite_err)?;
            collect_rows(&mut stmt, params![sid_i64, now_i64])?
        };

        let mut claimed = Vec::with_capacity(due_records.len());
        for record in due_records {
            let transition = compute_claimed_transition(&record, now_unix_ms)?;
            let _rows = update_record_tx(&tx, &transition.claimed)?;
            claimed.push(transition);
        }
        tx.commit().map_err(sqlite_err)?;
        Ok(claimed)
    }

    fn restore_unclaimed(
        &self,
        previous: &ScheduledPromptRecord,
        now_unix_ms: u64,
    ) -> Result<bool, AsyncJobsError> {
        let mut conn = self.lock_conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sqlite_err)?;

        let current_status: Option<String> = tx
            .query_row(
                "SELECT status FROM scheduled_prompts WHERE id = ?1",
                params![previous.id.as_str()],
                |row| row.get(0),
            )
            .optional()
            .map_err(sqlite_err)?;
        let Some(status_raw) = current_status else {
            return Ok(false);
        };
        let status = ScheduleStatus::parse_str(&status_raw)?;
        if matches!(status, ScheduleStatus::Cancelled | ScheduleStatus::Paused) {
            return Ok(false);
        }

        let mut restored = previous.clone();
        restored.updated_at_unix_ms = now_unix_ms;
        let _rows = update_record_tx(&tx, &restored)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(true)
    }

    fn restore_claimed_if_unchanged(
        &self,
        claimed: &ClaimedSchedule,
        now_unix_ms: u64,
    ) -> Result<bool, AsyncJobsError> {
        let mut conn = self.lock_conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sqlite_err)?;

        let current = {
            let mut stmt = tx
                .prepare(
                    "SELECT id, session_id, status, origin, delivery_mode, label, prompt,
                            trigger_json, expression_label, max_iterations, run_count,
                            missed_runs_coalesced, created_at_unix_ms, updated_at_unix_ms,
                            next_fire_at_unix_ms, last_fired_at_unix_ms, last_error
                     FROM scheduled_prompts
                     WHERE id = ?1",
                )
                .map_err(sqlite_err)?;
            collect_rows(&mut stmt, params![claimed.claimed.id.as_str()])?
                .into_iter()
                .next()
        };
        if current.as_ref() != Some(&claimed.claimed) {
            return Ok(false);
        }

        let mut restored = claimed.previous.clone();
        restored.updated_at_unix_ms = now_unix_ms;
        let _rows = update_record_tx(&tx, &restored)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(true)
    }

    fn record_delivery_error(
        &self,
        id: &ScheduleId,
        error_message: &str,
        now_unix_ms: u64,
    ) -> Result<(), AsyncJobsError> {
        let now_i64 = u64_to_i64(now_unix_ms, "now_unix_ms")?;
        let conn = self.lock_conn();
        let affected = conn
            .execute(
                "UPDATE scheduled_prompts
                 SET last_error = ?1, updated_at_unix_ms = ?2
                 WHERE id = ?3",
                params![error_message, now_i64, id.as_str()],
            )
            .map_err(sqlite_err)?;
        if affected == 0 {
            return Err(AsyncJobsError::NotFound(format!(
                "schedule `{id}` not found"
            )));
        }
        Ok(())
    }

    fn next_fire_at(&self, session_id: SessionId) -> Result<Option<u64>, AsyncJobsError> {
        let sid_i64 = u64_to_i64(session_id.as_u64(), "session_id")?;
        let conn = self.lock_conn();
        let earliest: Option<i64> = conn
            .query_row(
                "SELECT MIN(next_fire_at_unix_ms)
                 FROM scheduled_prompts
                 WHERE session_id = ?1
                   AND status = 'active'
                   AND next_fire_at_unix_ms IS NOT NULL",
                params![sid_i64],
                |row| row.get(0),
            )
            .map_err(sqlite_err)?;
        earliest
            .map(|raw| i64_to_u64(raw, "next_fire_at_unix_ms"))
            .transpose()
    }

    fn coalesce_missed(
        &self,
        session_id: SessionId,
        now_unix_ms: u64,
        policy: MissedRunPolicy,
    ) -> Result<CoalesceReport, AsyncJobsError> {
        let sid_i64 = u64_to_i64(session_id.as_u64(), "session_id")?;
        let now_i64 = u64_to_i64(now_unix_ms, "now_unix_ms")?;

        let mut conn = self.lock_conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sqlite_err)?;

        let overdue = {
            let mut stmt = tx
                .prepare(
                    "SELECT id, session_id, status, origin, delivery_mode, label, prompt,
                            trigger_json, expression_label, max_iterations, run_count,
                            missed_runs_coalesced, created_at_unix_ms, updated_at_unix_ms,
                            next_fire_at_unix_ms, last_fired_at_unix_ms, last_error
                     FROM scheduled_prompts
                     WHERE session_id = ?1
                       AND status = 'active'
                       AND next_fire_at_unix_ms IS NOT NULL
                       AND next_fire_at_unix_ms <= ?2
                     ORDER BY next_fire_at_unix_ms ASC, created_at_unix_ms ASC, id ASC",
                )
                .map_err(sqlite_err)?;
            collect_rows(&mut stmt, params![sid_i64, now_i64])?
        };

        let mut report = CoalesceReport::default();
        for record in overdue {
            if let Some((updated, missed_slots, pending_late)) =
                compute_coalesce_update(&record, now_unix_ms, policy)?
            {
                let _rows = update_record_tx(&tx, &updated)?;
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
        tx.commit().map_err(sqlite_err)?;
        Ok(report)
    }
}

fn insert_record_tx(
    tx: &rusqlite::Transaction<'_>,
    record: &ScheduledPromptRecord,
) -> Result<(), AsyncJobsError> {
    let trigger_json = serde_json::to_string(&record.trigger).map_err(|error| {
        AsyncJobsError::Storage(format!("failed to serialize trigger: {error}"))
    })?;
    let sid_i64 = u64_to_i64(record.session_id.as_u64(), "session_id")?;
    let max_iter_i64 = record.max_iterations.map(|limit| i64::from(limit.get()));
    let run_count_i64 = u64_to_i64(record.run_count, "run_count")?;
    let missed_i64 = u64_to_i64(record.missed_runs_coalesced, "missed_runs_coalesced")?;
    let created_i64 = u64_to_i64(record.created_at_unix_ms, "created_at_unix_ms")?;
    let updated_i64 = u64_to_i64(record.updated_at_unix_ms, "updated_at_unix_ms")?;
    let next_fire_i64 = record
        .next_fire_at_unix_ms
        .map(|val| u64_to_i64(val, "next_fire_at_unix_ms"))
        .transpose()?;
    let last_fired_i64 = record
        .last_fired_at_unix_ms
        .map(|val| u64_to_i64(val, "last_fired_at_unix_ms"))
        .transpose()?;

    tx.execute(
        "INSERT INTO scheduled_prompts (
             id, session_id, status, origin, delivery_mode, label, prompt,
             trigger_json, expression_label, max_iterations, run_count,
             missed_runs_coalesced, created_at_unix_ms, updated_at_unix_ms,
             next_fire_at_unix_ms, last_fired_at_unix_ms, last_error
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
        params![
            record.id.as_str(),
            sid_i64,
            record.status.as_str(),
            record.origin.as_str(),
            record.delivery_mode.as_str(),
            record.label,
            record.prompt,
            trigger_json,
            record.expression_label,
            max_iter_i64,
            run_count_i64,
            missed_i64,
            created_i64,
            updated_i64,
            next_fire_i64,
            last_fired_i64,
            record.last_error,
        ],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

fn update_record_tx(
    tx: &rusqlite::Transaction<'_>,
    record: &ScheduledPromptRecord,
) -> Result<usize, AsyncJobsError> {
    let trigger_json = serde_json::to_string(&record.trigger).map_err(|error| {
        AsyncJobsError::Storage(format!("failed to serialize trigger: {error}"))
    })?;
    let max_iter_i64 = record.max_iterations.map(|limit| i64::from(limit.get()));
    let run_count_i64 = u64_to_i64(record.run_count, "run_count")?;
    let missed_i64 = u64_to_i64(record.missed_runs_coalesced, "missed_runs_coalesced")?;
    let updated_i64 = u64_to_i64(record.updated_at_unix_ms, "updated_at_unix_ms")?;
    let next_fire_i64 = record
        .next_fire_at_unix_ms
        .map(|val| u64_to_i64(val, "next_fire_at_unix_ms"))
        .transpose()?;
    let last_fired_i64 = record
        .last_fired_at_unix_ms
        .map(|val| u64_to_i64(val, "last_fired_at_unix_ms"))
        .transpose()?;

    tx.execute(
        "UPDATE scheduled_prompts
         SET status = ?1,
             origin = ?2,
             delivery_mode = ?3,
             label = ?4,
             prompt = ?5,
             trigger_json = ?6,
             expression_label = ?7,
             max_iterations = ?8,
             run_count = ?9,
             missed_runs_coalesced = ?10,
             updated_at_unix_ms = ?11,
             next_fire_at_unix_ms = ?12,
             last_fired_at_unix_ms = ?13,
             last_error = ?14
         WHERE id = ?15",
        params![
            record.status.as_str(),
            record.origin.as_str(),
            record.delivery_mode.as_str(),
            record.label,
            record.prompt,
            trigger_json,
            record.expression_label,
            max_iter_i64,
            run_count_i64,
            missed_i64,
            updated_i64,
            next_fire_i64,
            last_fired_i64,
            record.last_error,
            record.id.as_str(),
        ],
    )
    .map_err(sqlite_err)
}

fn collect_rows<P: rusqlite::Params>(
    stmt: &mut rusqlite::Statement<'_>,
    query_params: P,
) -> Result<Vec<ScheduledPromptRecord>, AsyncJobsError> {
    let mapped = stmt
        .query_map(query_params, extract_raw_row)
        .map_err(sqlite_err)?;
    let mut out = Vec::new();
    for item in mapped {
        let raw = item.map_err(sqlite_err)?;
        out.push(decode_raw_row(raw)?);
    }
    Ok(out)
}

struct RawRow {
    id: String,
    session_id: i64,
    status: String,
    origin: String,
    delivery_mode: String,
    label: Option<String>,
    prompt: String,
    trigger_json: String,
    expression_label: String,
    max_iterations: Option<i64>,
    run_count: i64,
    missed_runs_coalesced: i64,
    created_at_unix_ms: i64,
    updated_at_unix_ms: i64,
    next_fire_at_unix_ms: Option<i64>,
    last_fired_at_unix_ms: Option<i64>,
    last_error: Option<String>,
}

fn extract_raw_row(row: &Row<'_>) -> rusqlite::Result<RawRow> {
    Ok(RawRow {
        id: row.get(0)?,
        session_id: row.get(1)?,
        status: row.get(2)?,
        origin: row.get(3)?,
        delivery_mode: row.get(4)?,
        label: row.get(5)?,
        prompt: row.get(6)?,
        trigger_json: row.get(7)?,
        expression_label: row.get(8)?,
        max_iterations: row.get(9)?,
        run_count: row.get(10)?,
        missed_runs_coalesced: row.get(11)?,
        created_at_unix_ms: row.get(12)?,
        updated_at_unix_ms: row.get(13)?,
        next_fire_at_unix_ms: row.get(14)?,
        last_fired_at_unix_ms: row.get(15)?,
        last_error: row.get(16)?,
    })
}

fn decode_raw_row(raw: RawRow) -> Result<ScheduledPromptRecord, AsyncJobsError> {
    let id = ScheduleId::new(raw.id)
        .map_err(|error| AsyncJobsError::Storage(format!("corrupt schedule id: {error}")))?;
    let session_u64 = i64_to_u64(raw.session_id, "session_id")?;
    if session_u64 == 0 {
        return Err(AsyncJobsError::Storage(
            "corrupt zero session_id in scheduled_prompts".to_owned(),
        ));
    }
    let status = ScheduleStatus::parse_str(&raw.status)?;
    let origin = ScheduleOrigin::parse_str(&raw.origin)?;
    let delivery_mode = ScheduleDeliveryMode::parse_str(&raw.delivery_mode)?;
    let trigger: TriggerKind = serde_json::from_str(&raw.trigger_json).map_err(|error| {
        AsyncJobsError::Storage(format!(
            "corrupt trigger_json in scheduled_prompts: {error}"
        ))
    })?;
    trigger.validate()?;
    let max_iterations = match raw.max_iterations {
        Some(raw_limit) => {
            let parsed_limit = u32::try_from(raw_limit).map_err(|_err| {
                AsyncJobsError::Storage(format!("corrupt max_iterations `{raw_limit}`"))
            })?;
            Some(MaxIterations::new(parsed_limit)?)
        }
        None => None,
    };

    Ok(ScheduledPromptRecord {
        id,
        session_id: SessionId::new(session_u64),
        status,
        origin,
        delivery_mode,
        label: raw.label,
        prompt: raw.prompt,
        trigger,
        expression_label: raw.expression_label,
        max_iterations,
        run_count: i64_to_u64(raw.run_count, "run_count")?,
        missed_runs_coalesced: i64_to_u64(raw.missed_runs_coalesced, "missed_runs_coalesced")?,
        created_at_unix_ms: i64_to_u64(raw.created_at_unix_ms, "created_at_unix_ms")?,
        updated_at_unix_ms: i64_to_u64(raw.updated_at_unix_ms, "updated_at_unix_ms")?,
        next_fire_at_unix_ms: raw
            .next_fire_at_unix_ms
            .map(|val| i64_to_u64(val, "next_fire_at_unix_ms"))
            .transpose()?,
        last_fired_at_unix_ms: raw
            .last_fired_at_unix_ms
            .map(|val| i64_to_u64(val, "last_fired_at_unix_ms"))
            .transpose()?,
        last_error: raw.last_error,
    })
}

fn sidecar_path(base: &Path, suffix: &str) -> PathBuf {
    let mut os = OsString::from(base.as_os_str());
    os.push(suffix);
    PathBuf::from(os)
}

fn check_optional_regular_sqlite_path(path: &Path, label: &str) -> Result<bool, AsyncJobsError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(AsyncJobsError::Storage(format!(
                    "refusing symlink {label} `{}`",
                    path.display()
                )));
            }
            if !meta.file_type().is_file() {
                return Err(AsyncJobsError::Storage(format!(
                    "refusing non-regular {label} `{}`",
                    path.display()
                )));
            }
            Ok(true)
        }
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(AsyncJobsError::Storage(format!(
            "failed to inspect {label} `{}`: {error}",
            path.display()
        ))),
    }
}

fn prepare_private_sqlite_file_locked(path: &Path) -> Result<(), AsyncJobsError> {
    let _existing = check_optional_regular_sqlite_path(path, "schedule sqlite database")?;
    for suffix in SQLITE_SIDECAR_SUFFIXES {
        let sidecar = sidecar_path(path, suffix);
        let _sidecar_exists =
            check_optional_regular_sqlite_path(&sidecar, "schedule sqlite sidecar")?;
    }
    match private::create_new_file(path) {
        Ok(file) => {
            drop(file);
            Ok(())
        }
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {
            let _exists = check_optional_regular_sqlite_path(path, "schedule sqlite database")?;
            private::restrict_existing(path).map_err(|err| {
                AsyncJobsError::Storage(format!(
                    "failed to enforce 0600 on schedule sqlite database `{}`: {err}",
                    path.display()
                ))
            })
        }
        Err(error) => Err(AsyncJobsError::Storage(format!(
            "failed to create schedule sqlite database `{}`: {error}",
            path.display()
        ))),
    }
}

fn harden_sqlite_sidecars(path: &Path) -> Result<(), AsyncJobsError> {
    let _regular = check_optional_regular_sqlite_path(path, "schedule sqlite database")?;
    private::restrict_existing(path).map_err(|error| {
        AsyncJobsError::Storage(format!(
            "failed to enforce 0600 on schedule sqlite database `{}`: {error}",
            path.display()
        ))
    })?;
    for suffix in SQLITE_SIDECAR_SUFFIXES {
        let sidecar = sidecar_path(path, suffix);
        harden_sqlite_sidecar_with(&sidecar, private::restrict_existing)?;
    }
    Ok(())
}

fn harden_sqlite_sidecar_with<F>(sidecar: &Path, restrict_fn: F) -> Result<(), AsyncJobsError>
where
    F: FnOnce(&Path) -> std::io::Result<()>,
{
    if check_optional_regular_sqlite_path(sidecar, "schedule sqlite sidecar")? {
        match restrict_fn(sidecar) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                return Err(AsyncJobsError::Storage(format!(
                    "failed to enforce 0600 on schedule sqlite sidecar `{}`: {error}",
                    sidecar.display()
                )));
            }
        }
    }
    Ok(())
}

fn enable_wal(conn: &Connection) -> rusqlite::Result<String> {
    let start = Instant::now();
    loop {
        match conn.query_row("PRAGMA journal_mode = WAL;", [], |row| row.get(0)) {
            Err(error) if is_locked(&error) && start.elapsed() < BUSY_TIMEOUT => {
                thread::sleep(BUSY_PAUSE);
            }
            switched => return switched,
        }
    }
}

fn is_locked(error: &rusqlite::Error) -> bool {
    matches!(
        error.sqlite_error_code(),
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
    )
}

fn configure_and_init(conn: &Connection, expect_wal: bool) -> Result<(), AsyncJobsError> {
    let mode = enable_wal(conn).map_err(sqlite_err)?;
    if expect_wal && !mode.eq_ignore_ascii_case("wal") {
        return Err(AsyncJobsError::Storage(format!(
            "failed to enable WAL mode for schedule sqlite store; got `{mode}`"
        )));
    }
    conn.execute_batch(
        "PRAGMA synchronous = FULL;
         PRAGMA fullfsync = ON;
         PRAGMA checkpoint_fullfsync = ON;
         PRAGMA foreign_keys = ON;
         PRAGMA secure_delete = ON;
         PRAGMA busy_timeout = 5000;

         BEGIN IMMEDIATE;

         CREATE TABLE IF NOT EXISTS scheduled_prompts (
             id                    TEXT PRIMARY KEY,
             session_id            INTEGER NOT NULL CHECK (session_id >= 1),
             status                TEXT NOT NULL CHECK (status IN ('active', 'paused', 'completed', 'cancelled')),
             origin                TEXT NOT NULL CHECK (origin IN ('heartbeat', 'schedule')),
             delivery_mode         TEXT NOT NULL CHECK (delivery_mode IN ('follow_up', 'steer')),
             label                 TEXT,
             prompt                TEXT NOT NULL,
             trigger_json          TEXT NOT NULL,
             expression_label      TEXT NOT NULL,
             max_iterations        INTEGER CHECK (max_iterations IS NULL OR max_iterations >= 1),
             run_count             INTEGER NOT NULL DEFAULT 0 CHECK (run_count >= 0),
             missed_runs_coalesced INTEGER NOT NULL DEFAULT 0 CHECK (missed_runs_coalesced >= 0),
             created_at_unix_ms    INTEGER NOT NULL CHECK (created_at_unix_ms >= 0),
             updated_at_unix_ms    INTEGER NOT NULL CHECK (updated_at_unix_ms >= 0),
             next_fire_at_unix_ms  INTEGER CHECK (next_fire_at_unix_ms IS NULL OR next_fire_at_unix_ms >= 0),
             last_fired_at_unix_ms INTEGER CHECK (last_fired_at_unix_ms IS NULL OR last_fired_at_unix_ms >= 0),
             last_error            TEXT
         );

         CREATE INDEX IF NOT EXISTS idx_scheduled_prompts_session_due
             ON scheduled_prompts (session_id, status, next_fire_at_unix_ms ASC);

         COMMIT;",
    )
    .map_err(sqlite_err)?;
    Ok(())
}

fn u64_to_i64(value: u64, field: &str) -> Result<i64, AsyncJobsError> {
    i64::try_from(value).map_err(|_err| {
        AsyncJobsError::InvalidArgument(format!("field `{field}` value {value} exceeds i64::MAX"))
    })
}

fn i64_to_u64(value: i64, field: &str) -> Result<u64, AsyncJobsError> {
    u64::try_from(value).map_err(|_err| {
        AsyncJobsError::Storage(format!("corrupt negative `{field}` value {value}"))
    })
}

fn resolve_sqlite_parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

fn sqlite_err<E: fmt::Display>(error: E) -> AsyncJobsError {
    AsyncJobsError::Storage(format!("schedule sqlite error: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bare_relative_sqlite_filename_resolves_parent_to_current_directory() {
        assert_eq!(
            resolve_sqlite_parent_dir(Path::new("schedules.sqlite3")),
            Path::new(".")
        );
        assert_eq!(
            resolve_sqlite_parent_dir(Path::new("nested/schedules.sqlite3")),
            Path::new("nested")
        );
    }

    #[test]
    fn sidecar_hardening_ignores_transient_not_found_while_failing_on_permission_errors() {
        let dir = tempfile::TempDir::new().unwrap();
        let sidecar = dir.path().join("schedules.sqlite3-journal");
        fs::write(&sidecar, b"hot-journal").unwrap();

        harden_sqlite_sidecar_with(&sidecar, |_| {
            Err(std::io::Error::new(
                ErrorKind::NotFound,
                "unlinked concurrently",
            ))
        })
        .unwrap();

        let perm_err = harden_sqlite_sidecar_with(&sidecar, |_| {
            Err(std::io::Error::new(
                ErrorKind::PermissionDenied,
                "foreign owner",
            ))
        })
        .unwrap_err();
        assert!(matches!(perm_err, AsyncJobsError::Storage(_)));
    }

    #[test]
    fn open_canonicalizes_verified_parent_and_rejects_paths_without_filename() {
        let dir = tempfile::TempDir::new().unwrap();
        let nested = dir.path().join("sub");
        let store = SqliteScheduleStore::open(nested.join("schedules.sqlite3")).unwrap();
        let expected = canonicalize_user_path(&nested)
            .unwrap()
            .join("schedules.sqlite3");
        assert_eq!(store.path(), Some(expected.as_path()));

        let no_name_err = SqliteScheduleStore::open(dir.path().join("..")).unwrap_err();
        assert!(matches!(no_name_err, AsyncJobsError::Storage(_)));
    }
}
