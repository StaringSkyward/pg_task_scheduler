/// A scheduler's overall state, as reported by [`Scheduler::health`](crate::Scheduler::health).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthStatus {
    /// No claim cycle has finished yet.
    Starting,
    /// No error is standing: the last claim cycle, the last reap pass and (with `cron`) the
    /// materializer's last run all succeeded.
    Healthy,
    /// The last claim cycle failed, the last reap pass failed, or the materializer's last run
    /// failed. A reap failure stays until a reap pass succeeds, whatever the claims do.
    Degraded,
    /// `run_until_shutdown` returned, or its future was dropped.
    Stopped,
}

/// A snapshot of a scheduler's health.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerHealth {
    /// The overall state.
    pub status: HealthStatus,
    /// Failures since health was last [`Healthy`](HealthStatus::Healthy). Each failed reap pass
    /// counts once from the cumulative snapshot delta, even if snapshots coalesce or a later pass
    /// succeeds before health is next published. A failed claim cycle and a failed materializer
    /// run reported together count as one. Reset to 0 only when no error is standing.
    pub consecutive_failures: u64,
    /// The message of the failure reported as the cause (the claim's, else the materializer's,
    /// else the reaper's), cleared when no error is standing.
    pub last_error: Option<String>,
}

impl Default for WorkerHealth {
    fn default() -> Self {
        Self {
            status: HealthStatus::Starting,
            consecutive_failures: 0,
            last_error: None,
        }
    }
}
