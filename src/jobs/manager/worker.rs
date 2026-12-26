//! Spawned worker execution wrapper with panic/abort unwind settlement guard (`CS-35`).

use std::future::Future;

use crate::{
    ids::{JobGeneration, JobId},
    jobs::{
        AsyncJobManager, JobCancellationToken, JobOutcome, JobRunContext, MAX_JOB_ERROR_BYTES,
        MAX_JOB_RESULT_BYTES,
    },
    redaction::truncate_utf8_bytes,
};

struct WorkerSettlementGuard {
    manager: AsyncJobManager,
    job_id: JobId,
    generation: JobGeneration,
    settled: bool,
}

impl WorkerSettlementGuard {
    fn settle(mut self, outcome: JobOutcome) {
        self.settled = true;
        let _applied =
            self.manager
                .try_settle_for_generation(&self.job_id, self.generation, outcome);
    }
}

impl Drop for WorkerSettlementGuard {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let outcome = if std::thread::panicking() {
            JobOutcome::Failed {
                error: "background job worker panicked".to_owned(),
                exit_code: None,
            }
        } else {
            JobOutcome::Cancelled {
                reason: Some("background job worker aborted".to_owned()),
            }
        };
        let _applied =
            self.manager
                .try_settle_for_generation(&self.job_id, self.generation, outcome);
    }
}

pub(super) fn spawn_worker_task<F, Fut>(
    manager: AsyncJobManager,
    job_id: JobId,
    generation: JobGeneration,
    cancel_token: JobCancellationToken,
    work: F,
) where
    F: FnOnce(JobRunContext) -> Fut + Send + 'static,
    Fut: Future<Output = JobOutcome> + Send + 'static,
{
    let ctx = JobRunContext {
        manager: manager.clone(),
        job_id: job_id.clone(),
        generation,
        cancel_token,
    };
    let _worker_handle = tokio::spawn(async move {
        let guard = WorkerSettlementGuard {
            manager: manager.clone(),
            job_id,
            generation,
            settled: false,
        };
        let outcome = work(ctx).await;
        let sanitized_outcome = sanitize_worker_outcome(&manager, outcome);
        guard.settle(sanitized_outcome);
    });
}

fn sanitize_worker_outcome(manager: &AsyncJobManager, outcome: JobOutcome) -> JobOutcome {
    let redactor = &manager.config().redactor;
    match outcome {
        JobOutcome::Completed { summary, exit_code } => {
            let cleaned = redactor.sanitize_and_redact(&summary);
            let (bounded, _) = truncate_utf8_bytes(&cleaned, MAX_JOB_RESULT_BYTES);
            JobOutcome::Completed {
                summary: bounded,
                exit_code,
            }
        }
        JobOutcome::Failed { error, exit_code } => {
            let cleaned = redactor.sanitize_and_redact(&error);
            let (bounded, _) = truncate_utf8_bytes(&cleaned, MAX_JOB_ERROR_BYTES);
            JobOutcome::Failed {
                error: bounded,
                exit_code,
            }
        }
        JobOutcome::Cancelled { reason } => JobOutcome::Cancelled {
            reason: reason.map(|text| {
                let cleaned = redactor.sanitize_and_redact(&text);
                truncate_utf8_bytes(&cleaned, MAX_JOB_ERROR_BYTES).0
            }),
        },
    }
}

#[cfg(test)]
mod tests {
    use oms_contracts::SessionId;

    use super::*;
    use crate::jobs::{AsyncJobManagerConfig, JobKind, JobSpec, JobStatus};

    #[test]
    fn worker_guard_settles_job_cancelled_and_frees_slot_when_dropped_without_panic() {
        let manager = AsyncJobManager::new(AsyncJobManagerConfig {
            max_running_jobs: 1,
            ..AsyncJobManagerConfig::default()
        })
        .unwrap();
        let session = SessionId::initial();
        let (snap, _token) = manager
            .register_external_job(JobSpec::new(session, JobKind::Bash, "aborted worker"))
            .unwrap();
        assert_eq!(manager.available_slots(), 0);

        {
            let _guard = WorkerSettlementGuard {
                manager: manager.clone(),
                job_id: snap.id.clone(),
                generation: snap.generation,
                settled: false,
            };
        }

        let after = manager.get_job(&snap.id, None).unwrap();
        assert_eq!(after.status, JobStatus::Cancelled);
        assert_eq!(
            after.cancel_reason.as_deref(),
            Some("background job worker aborted")
        );
        assert_eq!(manager.available_slots(), 1);
    }
}
