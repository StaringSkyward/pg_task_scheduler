use std::num::NonZeroU32;
use std::num::NonZeroUsize;
use std::time::Duration;

use crate::error::RegisterError;
use crate::error::SchedulerError;
use crate::error::TaskError;
use crate::ids::IdentifierError;
use crate::ids::QueueName;
use crate::ids::TaskName;
use crate::ids::WorkerId;
use crate::models::LeaseDuration;
use crate::models::MAX_DURATION;
use crate::models::Retention;
use crate::pool::SchedulerPool;
use crate::queue::Task;
use crate::runtime::context::TaskContext;
use crate::runtime::health::WorkerHealth;
use crate::runtime::registry::Registry;

const SIXTEEN: NonZeroUsize = NonZeroUsize::new(16).unwrap();
const CLAIM_BATCH: NonZeroU32 = NonZeroU32::new(16).unwrap();
const REAPER_BATCH: NonZeroU32 = NonZeroU32::new(100).unwrap();

pub(crate) struct Config {
    pub worker_id: WorkerId,
    /// Served queues and their handler limits, in configuration order.
    pub queues: Vec<(QueueName, NonZeroUsize)>,
    pub claim_batch_size: NonZeroU32,
    /// Set from the builder's unchecked setting by `build()`.
    pub lease_duration: LeaseDuration,
    pub heartbeat_interval: Duration,
    pub max_poll_interval: Duration,
    pub base_retry_delay: Duration,
    pub max_retry_delay: Duration,
    pub retry_jitter: Duration,
    pub reaper_interval: Duration,
    pub reaper_batch_size: NonZeroU32,
    pub crash_retry_delay: Duration,
    pub retention: Retention,
    pub shutdown_timeout: Duration,
    pub registry_interval: Duration,
    pub stall_timeout: Duration,
    /// Shown in the worker registry; the worker id stands in when `None`.
    pub label: Option<String>,
}

/// Configures a [`Scheduler`]. Made by [`Scheduler::builder`]; every setting has a
/// default, and [`build`](Self::build) checks them together.
pub struct SchedulerBuilder<P: SchedulerPool> {
    pool: P,
    registry: Registry,
    config: Config,
    /// The unchecked `lease_duration` setting; `build()` checks it into `config`.
    lease_duration: Duration,
    /// `(T::NAME, T::QUEUE)` of typed registrations, for the unserved-queue warning.
    typed_queues: Vec<(&'static str, QueueName)>,
}

macro_rules! setters {
    ($($(#[$doc:meta])* $name:ident: $ty:ty;)+) => {
        $(
            $(#[$doc])*
            pub fn $name(mut self, value: $ty) -> Self {
                self.config.$name = value;
                self
            }
        )+
    };
}

impl<P: SchedulerPool> SchedulerBuilder<P> {
    setters! {
        /// Most tasks taken per claim statement, per queue (default 16).
        claim_batch_size: NonZeroU32;
        /// Heartbeat period; at most a third of `lease_duration` (default 20 s).
        heartbeat_interval: Duration;
        /// Longest idle wait between polls (default 1 s).
        max_poll_interval: Duration;
        /// Retry delay after the first attempt, doubling per attempt (default 1 s).
        base_retry_delay: Duration;
        /// Cap on the exponential retry delay, before jitter (default 5 min).
        max_retry_delay: Duration;
        /// Upper bound of the uniform random delay added to each retry (default 1 s).
        retry_jitter: Duration;
        /// Period of the reaper and retention cleanup (default 20 s).
        reaper_interval: Duration;
        /// Expired leases recovered per reaper statement (default 100).
        reaper_batch_size: NonZeroU32;
        /// Delay before a reaped task is due again (default 10 s).
        crash_retry_delay: Duration;
        /// Retention of terminal rows (default [`Retention::default`]).
        retention: Retention;
        /// Shutdown cancels every handler's `ctx.cancellation`, then waits this long for handlers
        /// to return; those still running are released, for up to 5 s more, then aborted
        /// (default 25 s).
        shutdown_timeout: Duration;
        /// Period of the worker's registry row refresh; the row reads as lost after 3 × this
        /// (default 15 s).
        registry_interval: Duration;
        /// Longest one background database wait may take before it counts as failed: a pool
        /// acquire, or a lock wait, statement or idle gap in one of the runtime's transactions
        /// (default 30 s).
        stall_timeout: Duration;
    }

    /// Lease granted by each claim and heartbeat, in PostgreSQL time; from 1 microsecond to
    /// 5 years (default 60 s).
    pub fn lease_duration(mut self, value: Duration) -> Self {
        self.lease_duration = value;
        self
    }

    /// The worker's name in the registry (default: the `HOSTNAME` environment variable when
    /// set and non-empty; otherwise none, and the worker id is shown).
    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.config.label = Some(label.into());
        self
    }

    /// Serve `name`, running at most `limit` of its handlers at once. Configuring any queue
    /// replaces the implicit `default` queue (limit 16). Add `.queue("default", n)` to keep
    /// serving it.
    pub fn queue(
        mut self,
        name: impl TryInto<QueueName, Error: Into<IdentifierError>>,
        limit: NonZeroUsize,
    ) -> Result<Self, IdentifierError> {
        let name = name.try_into().map_err(Into::into)?;
        match self.config.queues.iter_mut().find(|(q, _)| *q == name) {
            Some(entry) => entry.1 = limit,
            None => self.config.queues.push((name, limit)),
        }
        Ok(self)
    }

    /// Register a handler for `name`; the payload is deserialized into `A`.
    pub fn register<A, F, Fut>(
        mut self,
        name: impl TryInto<TaskName, Error: Into<IdentifierError>>,
        handler: F,
    ) -> Result<Self, RegisterError>
    where
        A: serde::de::DeserializeOwned + Send + 'static,
        F: Fn(TaskContext, A) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        let name = name.try_into().map_err(Into::into)?;
        self.registry.register(name, handler)?;
        Ok(self)
    }

    /// Register a handler for `T::NAME` taking `T::Args`.
    pub fn register_task<T, F, Fut>(mut self, handler: F) -> Result<Self, RegisterError>
    where
        T: Task,
        F: Fn(TaskContext, T::Args) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        let queue = QueueName::try_from(T::QUEUE)?;
        self = self.register::<T::Args, _, _>(T::NAME, handler)?;
        self.typed_queues.push((T::NAME, queue));
        Ok(self)
    }

    /// Checks the configuration and makes the scheduler. Fails with
    /// [`SchedulerError::Config`] if no handler is registered, a duration is over 5 years,
    /// an interval is under 1 microsecond, a queue limit exceeds
    /// [`tokio::sync::Semaphore::MAX_PERMITS`], `heartbeat_interval` is over a third of `lease_duration`,
    /// or `base_retry_delay` exceeds `max_retry_delay`. Logs a warning for each registered
    /// [`Task`] whose `QUEUE` this worker does not serve.
    pub fn build(mut self) -> Result<Scheduler<P>, SchedulerError> {
        if self.config.queues.is_empty() {
            self.config.queues.push((QueueName::default(), SIXTEEN));
        }
        for (task_name, queue) in &self.typed_queues {
            if !self.config.queues.iter().any(|(q, _)| q == queue) {
                tracing::warn!(
                    task_name,
                    queue = queue.as_str(),
                    "task's default queue is not served by this worker; tasks enqueued with the default queue will not run here"
                );
            }
        }
        let lease = LeaseDuration::try_from(self.lease_duration)
            .map_err(|e| SchedulerError::Config(e.to_string()))?;
        let c = &self.config;
        let durations = [
            c.heartbeat_interval,
            c.max_poll_interval,
            c.base_retry_delay,
            c.max_retry_delay,
            c.retry_jitter,
            c.reaper_interval,
            c.crash_retry_delay,
            c.shutdown_timeout,
            c.registry_interval,
            c.stall_timeout,
        ];
        c.retention.check()?;
        let invalid = if self.registry.is_empty() {
            Some("at least one handler must be registered")
        } else if durations.iter().any(|d| *d > MAX_DURATION) {
            Some("every duration must be at most 5 years")
        } else if [
            c.heartbeat_interval,
            c.max_poll_interval,
            c.reaper_interval,
            c.registry_interval,
            c.stall_timeout,
        ]
        .iter()
        .any(|d| d.as_micros() == 0)
        {
            Some(
                "heartbeat, poll, reaper and registry intervals and stall_timeout must be at least 1 microsecond",
            )
        } else if c
            .queues
            .iter()
            .any(|(_, limit)| limit.get() > tokio::sync::Semaphore::MAX_PERMITS)
        {
            Some("a queue limit must be at most tokio::sync::Semaphore::MAX_PERMITS")
        } else if c.heartbeat_interval.saturating_mul(3) > lease.get() {
            Some("heartbeat_interval must be at most a third of lease_duration")
        } else if c.base_retry_delay > c.max_retry_delay {
            Some("base_retry_delay must not exceed max_retry_delay")
        } else {
            None
        };
        if let Some(message) = invalid {
            return Err(SchedulerError::Config(message.into()));
        }
        self.config.lease_duration = lease;
        let (health_tx, _) = tokio::sync::watch::channel(WorkerHealth::default());
        Ok(Scheduler {
            pool: self.pool,
            registry: self.registry,
            config: self.config,
            health_tx,
        })
    }
}

/// A worker: it claims due tasks for its registered names from the queues it serves,
/// runs their handlers, and does maintenance. Start it with
/// [`run_until_shutdown`](Self::run_until_shutdown).
pub struct Scheduler<P: SchedulerPool> {
    pub(crate) pool: P,
    pub(crate) registry: Registry,
    pub(crate) config: Config,
    pub(crate) health_tx: tokio::sync::watch::Sender<WorkerHealth>,
}

impl<P: SchedulerPool> Scheduler<P> {
    /// A builder with the documented defaults and a fresh UUID worker id.
    pub fn builder(pool: P) -> SchedulerBuilder<P> {
        SchedulerBuilder {
            pool,
            registry: Registry::new(),
            typed_queues: Vec::new(),
            lease_duration: LeaseDuration::DEFAULT.get(),
            config: Config {
                worker_id: WorkerId::generate(),
                queues: Vec::new(),
                claim_batch_size: CLAIM_BATCH,
                lease_duration: LeaseDuration::DEFAULT,
                heartbeat_interval: Duration::from_secs(20),
                max_poll_interval: Duration::from_secs(1),
                base_retry_delay: Duration::from_secs(1),
                max_retry_delay: Duration::from_secs(300),
                retry_jitter: Duration::from_secs(1),
                reaper_interval: Duration::from_secs(20),
                reaper_batch_size: REAPER_BATCH,
                crash_retry_delay: Duration::from_secs(10),
                retention: Retention::default(),
                shutdown_timeout: Duration::from_secs(25),
                registry_interval: Duration::from_secs(15),
                stall_timeout: Duration::from_secs(30),
                label: std::env::var("HOSTNAME").ok().filter(|h| !h.is_empty()),
            },
        }
    }

    /// This worker's id, as stored in `locked_by` and the worker registry.
    pub fn worker_id(&self) -> &WorkerId {
        &self.config.worker_id
    }

    /// A receiver of this worker's health, updated after each claim cycle and, with `cron`, each
    /// materializer run.
    pub fn health(&self) -> tokio::sync::watch::Receiver<WorkerHealth> {
        self.health_tx.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Satisfies `SchedulerPool` at the type level only; `build()` never acquires.
    #[derive(Clone)]
    struct FakePool;

    impl SchedulerPool for FakePool {
        type Conn = Box<diesel_async::AsyncPgConnection>;

        async fn acquire(&self) -> Result<Self::Conn, crate::pool::PoolError> {
            panic!("FakePool::acquire must never be called in this test")
        }
    }

    fn builder() -> SchedulerBuilder<FakePool> {
        Scheduler::builder(FakePool)
            .register::<serde_json::Value, _, _>("t", |_c, _a| async { Ok(()) })
            .unwrap()
    }

    /// A run that ends before its first poll (a `select!` that resolved first, an aborted
    /// `JoinHandle`, a runtime shutting down) ran none of its body, and is stopped all the same.
    #[tokio::test]
    async fn a_run_future_dropped_before_its_first_poll_is_stopped() {
        use crate::runtime::health::HealthStatus;
        let cancel = tokio_util::sync::CancellationToken::new();

        let scheduler = builder().build().unwrap();
        let health = scheduler.health();
        let run = scheduler.run_until_shutdown(cancel.clone());
        assert_eq!(health.borrow().status, HealthStatus::Starting);
        drop(run);
        assert_eq!(health.borrow().status, HealthStatus::Stopped);

        // The test's runtime has one thread, so the spawned task has not been polled yet.
        let scheduler = builder().build().unwrap();
        let mut health = scheduler.health();
        let handle = tokio::spawn(scheduler.run_until_shutdown(cancel));
        handle.abort();
        assert!(handle.await.unwrap_err().is_cancelled());
        assert_eq!(health.borrow_and_update().status, HealthStatus::Stopped);
        // Nothing is left to report over it: the last sender is gone.
        assert!(health.changed().await.is_err());
        assert_eq!(health.borrow().status, HealthStatus::Stopped);
    }

    fn rejected(b: SchedulerBuilder<FakePool>) -> bool {
        matches!(b.build(), Err(SchedulerError::Config(_)))
    }

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn n(v: usize) -> NonZeroUsize {
        NonZeroUsize::new(v).unwrap()
    }

    #[test]
    fn default_queue_when_none_configured() {
        let s = builder().build().unwrap();
        assert_eq!(s.config.queues, vec![(QueueName::default(), SIXTEEN)]);
    }

    #[test]
    fn configured_queue_replaces_default_and_last_limit_wins() {
        let s = builder()
            .queue("bulk", n(2))
            .unwrap()
            .queue("bulk", n(3))
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            s.config.queues,
            vec![(QueueName::try_from("bulk").unwrap(), n(3))]
        );
    }

    #[test]
    fn queue_rejects_invalid_name() {
        assert!(matches!(
            builder().queue("", n(1)),
            Err(IdentifierError::Empty)
        ));
    }

    #[test]
    fn build_errors_on_empty_registry() {
        assert!(rejected(Scheduler::builder(FakePool)));
    }

    #[test]
    fn defaults_build() {
        assert!(builder().build().is_ok());
    }

    #[test]
    fn builder_rejects_duplicate_registration() {
        let err = builder()
            .register::<serde_json::Value, _, _>("t", |_c, _a| async { Ok(()) })
            .err()
            .unwrap();
        assert!(matches!(err, RegisterError::Duplicate(_)), "got {err:?}");
    }

    #[test]
    fn builder_rejects_invalid_name() {
        let err = Scheduler::builder(FakePool)
            .register::<serde_json::Value, _, _>("", |_c, _a| async { Ok(()) })
            .err()
            .unwrap();
        assert!(
            matches!(err, RegisterError::Name(IdentifierError::Empty)),
            "got {err:?}"
        );
    }

    #[test]
    fn register_task_rejects_invalid_task_queue() {
        struct BadQueue;
        impl Task for BadQueue {
            const NAME: &'static str = "bad_queue";
            const QUEUE: &'static str = "";
            type Args = serde_json::Value;
        }
        let err = Scheduler::builder(FakePool)
            .register_task::<BadQueue, _, _>(|_c, _a| async { Ok(()) })
            .err()
            .unwrap();
        assert!(
            matches!(err, RegisterError::Name(IdentifierError::Empty)),
            "got {err:?}"
        );
    }

    /// Guards the `impl TryInto<TaskName, Error: Into<IdentifierError>>` signature.
    #[test]
    fn builder_accepts_prebuilt_task_name() {
        let name = TaskName::try_from("built").unwrap();
        let result = Scheduler::builder(FakePool)
            .register::<serde_json::Value, _, _>(name, |_c, _a| async { Ok(()) });
        assert!(result.is_ok());
    }

    #[test]
    fn build_rejects_heartbeat_not_below_a_third_of_lease() {
        let lease = || builder().lease_duration(secs(60));
        assert!(rejected(lease().heartbeat_interval(secs(21))));
        assert!(lease().heartbeat_interval(secs(20)).build().is_ok());
    }

    #[test]
    fn build_stores_the_checked_lease() {
        let s = builder().lease_duration(secs(90)).build().unwrap();
        assert_eq!(s.config.lease_duration.get(), secs(90));
    }

    #[test]
    fn build_rejects_base_retry_above_max() {
        assert!(rejected(
            builder()
                .base_retry_delay(secs(10))
                .max_retry_delay(secs(5))
        ));
    }

    #[test]
    fn build_rejects_durations_over_5_years() {
        assert_eq!(MAX_DURATION, secs(157_680_000));
        let over = MAX_DURATION + secs(1);
        // Each setting, with any companion value its other rules need. heartbeat_interval is
        // absent: at most lease / 3, it can never reach the cap without the lease passing it.
        type Set = fn(SchedulerBuilder<FakePool>, Duration) -> SchedulerBuilder<FakePool>;
        let settings: [Set; 13] = [
            |b, d| b.lease_duration(d),
            |b, d| b.max_poll_interval(d),
            |b, d| b.base_retry_delay(d).max_retry_delay(d),
            |b, d| b.max_retry_delay(d),
            |b, d| b.retry_jitter(d),
            |b, d| b.reaper_interval(d),
            |b, d| b.crash_retry_delay(d),
            |b, d| b.shutdown_timeout(d),
            |b, d| b.registry_interval(d),
            |b, d| b.stall_timeout(d),
            |b, d| {
                b.retention(Retention {
                    done: d,
                    ..Retention::default()
                })
            },
            |b, d| {
                b.retention(Retention {
                    dead: d,
                    ..Retention::default()
                })
            },
            |b, d| {
                b.retention(Retention {
                    outbox_published: d,
                    ..Retention::default()
                })
            },
        ];
        for (i, set) in settings.into_iter().enumerate() {
            assert!(
                set(builder(), MAX_DURATION).build().is_ok(),
                "setting {i} at the cap"
            );
            assert!(rejected(set(builder(), over)), "setting {i} over the cap");
        }
        assert!(rejected(builder().max_retry_delay(Duration::MAX)));
    }

    #[test]
    fn build_rejects_zero_intervals() {
        assert!(rejected(builder().lease_duration(Duration::ZERO)));
        assert!(rejected(builder().heartbeat_interval(Duration::ZERO)));
        assert!(rejected(builder().max_poll_interval(Duration::ZERO)));
        assert!(rejected(builder().reaper_interval(Duration::ZERO)));
    }

    #[test]
    fn build_rejects_zero_stall_timeout() {
        assert!(rejected(builder().stall_timeout(Duration::ZERO)));
        assert!(
            builder()
                .stall_timeout(Duration::from_micros(1))
                .build()
                .is_ok()
        );
    }

    #[test]
    fn build_rejects_zero_registry_interval() {
        assert!(rejected(builder().registry_interval(Duration::ZERO)));
    }

    #[test]
    fn build_rejects_intervals_below_one_microsecond() {
        let ns = Duration::from_nanos;
        assert!(rejected(
            builder().lease_duration(ns(3)).heartbeat_interval(ns(1))
        ));
        assert!(rejected(builder().max_poll_interval(ns(999))));
        assert!(
            builder()
                .max_poll_interval(Duration::from_micros(1))
                .build()
                .is_ok()
        );
    }

    #[test]
    fn build_rejects_queue_limit_above_semaphore_max() {
        let over = NonZeroUsize::new(tokio::sync::Semaphore::MAX_PERMITS + 1).unwrap();
        let max = NonZeroUsize::new(tokio::sync::Semaphore::MAX_PERMITS).unwrap();
        assert!(rejected(builder().queue("default", over).unwrap()));
        assert!(builder().queue("default", max).unwrap().build().is_ok());
    }
}
