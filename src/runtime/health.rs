/// A scheduler's overall state, as reported by [`Scheduler::health`](crate::Scheduler::health).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthStatus {
    /// Not every input has reported success yet: the first claim cycle, the first reap pass
    /// and (with `cron`) the first materializer run. Any failure makes it
    /// [`Degraded`](HealthStatus::Degraded) at once, even before the others report.
    Starting,
    /// No error is standing: the last claim cycle, the last reap pass and (with `cron`) the
    /// materializer's last run all succeeded.
    Healthy,
    /// The last claim cycle failed, the last reap pass failed, the materializer's last run
    /// failed, or a reaper or materializer loop exited unexpectedly. A reap failure stays until
    /// a reap pass succeeds, whatever the claims do.
    Degraded,
    /// The future of `run_until_shutdown` finished or was dropped, even before its first poll.
    Stopped,
}

/// A snapshot of a scheduler's health.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerHealth {
    /// The overall state.
    pub status: HealthStatus,
    /// Failures since no error was last standing. Each failed claim cycle counts once, and so does
    /// each failed reap pass, materializer run, or unexpected reaper or materializer loop exit,
    /// however they interleave with claims: every pass publishes what the receiver observes, not a
    /// coalesced snapshot. Reset to 0 once every input has recovered: `Failed -> Succeeded ->
    /// Failed` on one loop leaves 1, not 2.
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
