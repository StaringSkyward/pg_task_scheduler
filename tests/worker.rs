mod common;

use std::collections::HashMap;
use std::num::NonZeroU32;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use chrono::Utc;
use common::TestDb;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use diesel_async::pooled_connection::deadpool::Pool;
use pg_task_scheduler::AttemptState;
use pg_task_scheduler::EnqueueOptions;
use pg_task_scheduler::HealthStatus;
use pg_task_scheduler::MaxAttempts;
use pg_task_scheduler::Priority;
use pg_task_scheduler::QueueName;
use pg_task_scheduler::Retention;
use pg_task_scheduler::Scheduler;
use pg_task_scheduler::SchedulerError;
use pg_task_scheduler::SchedulerPool;
use pg_task_scheduler::Task;
use pg_task_scheduler::TaskError;
use pg_task_scheduler::TaskId;
use pg_task_scheduler::TaskKey;
use pg_task_scheduler::TaskState;
use pg_task_scheduler::TaskStatus;
use pg_task_scheduler::TaskView;
use pg_task_scheduler::WorkerId;
use pg_task_scheduler::enqueue;
use pg_task_scheduler::store;
use serde_json::json;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

struct Job;
impl Task for Job {
    const NAME: &'static str = "job";
    type Args = serde_json::Value;
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn n(v: usize) -> NonZeroUsize {
    NonZeroUsize::new(v).unwrap()
}

fn bulk() -> QueueName {
    QueueName::try_from("bulk").unwrap()
}

async fn enqueue_job(db: &TestDb, key: &str, options: EnqueueOptions) -> TaskId {
    let mut conn = db.pool.get().await.unwrap();
    enqueue::<Job>(
        &mut conn,
        TaskKey::try_from(key).unwrap(),
        json!({}),
        options,
    )
    .await
    .unwrap()
    .id()
}

struct Worker {
    cancel: CancellationToken,
    handle: JoinHandle<()>,
}

/// With every pooled connection taken, each acquire fails after `stall_timeout` instead of
/// waiting forever, so health says so.
#[tokio::test]
async fn an_exhausted_pool_reports_degraded_within_stall_timeout() {
    let db = TestDb::new().await;
    let pool = db.sized_pool(3);
    let held = (
        pool.get().await.unwrap(),
        pool.get().await.unwrap(),
        pool.get().await.unwrap(),
    );
    let scheduler = Scheduler::builder(pool.clone())
        .stall_timeout(ms(200))
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let mut health = scheduler.health();
    let run = start(scheduler);

    let degraded = tokio::time::timeout(
        Duration::from_secs(2),
        health.wait_for(|h| h.status == HealthStatus::Degraded),
    )
    .await
    .expect("health never degraded")
    .unwrap()
    .clone();
    let error = degraded.last_error.unwrap();
    assert!(
        error.contains("timed out waiting for a connection"),
        "{error}"
    );

    drop(held);
    run.stop().await;
    pool.close();
    db.cleanup().await;
}

/// A claim blocked by a table lock ends at its bound, so health says `Degraded` and nothing is
/// claimed; once the lock is released the task runs and health recovers.
#[tokio::test]
async fn a_locked_task_table_degrades_health_and_claims_nothing() {
    let db = TestDb::new().await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let mut lock = db.lock_table("queue_tasks").await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .stall_timeout(ms(200))
        .reaper_interval(ms(100)) // the reap fails under the lock; the next one clears health
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let mut health = scheduler.health();
    let run = start(scheduler);

    let degraded = tokio::time::timeout(
        Duration::from_secs(2),
        health.wait_for(|h| h.status == HealthStatus::Degraded),
    )
    .await
    .expect("health never degraded")
    .unwrap()
    .clone();
    let error = degraded.last_error.unwrap();
    assert!(
        error.contains("lock timeout") || error.contains("statement timeout"),
        "{error}"
    );

    // Still locked: the failed cycles must have left the task untouched. Read through the
    // lock-owning connection, since no other connection can read the table. That session has
    // no schema in its search_path, so set it for this transaction only.
    lock.batch_execute(&format!("SET LOCAL search_path TO \"{}\"", db.schema))
        .await
        .unwrap();
    let task = store::task(&mut lock, id).await.unwrap().unwrap();
    assert_eq!(task.state.status(), TaskStatus::Queued);
    assert_eq!(task.attempts, 0);
    assert!(store::attempts(&mut lock, id).await.unwrap().is_empty());

    lock.batch_execute("COMMIT").await.unwrap();
    wait_for(&db, id, TaskStatus::Done, Duration::from_secs(20)).await;
    tokio::time::timeout(
        Duration::from_secs(20),
        health.wait_for(|h| h.status == HealthStatus::Healthy),
    )
    .await
    .expect("health never recovered")
    .unwrap();

    run.stop().await;
    db.cleanup().await;
}

/// An empty `queue_installation` must degrade health instead of looking like an idle queue, and
/// restoring the row must recover the worker and let a queued task run.
#[tokio::test]
async fn missing_installation_row_degrades_health_and_recovers() {
    let db = TestDb::new().await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .stall_timeout(ms(200))
        .max_poll_interval(ms(50))
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let mut health = scheduler.health();
    let run = start(scheduler);
    tokio::time::timeout(
        Duration::from_secs(5),
        health.wait_for(|h| h.status == HealthStatus::Healthy),
    )
    .await
    .expect("health never became healthy")
    .unwrap();

    {
        let mut conn = db.pool.get().await.unwrap();
        conn.batch_execute("DELETE FROM queue_installation")
            .await
            .unwrap();
    }
    let degraded = tokio::time::timeout(
        Duration::from_secs(5),
        health.wait_for(|h| {
            h.status == HealthStatus::Degraded
                && h.last_error
                    .as_deref()
                    .is_some_and(|e| e.contains("queue_installation"))
        }),
    )
    .await
    .expect("health never degraded")
    .unwrap()
    .clone();
    assert!(degraded.last_error.unwrap().contains("queue_installation"));

    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    tokio::time::sleep(ms(300)).await;
    {
        let mut conn = db.pool.get().await.unwrap();
        let task = store::task(&mut conn, id).await.unwrap().unwrap();
        assert_eq!(task.state.status(), TaskStatus::Queued);
        assert_eq!(task.attempts, 0);
        assert!(store::attempts(&mut conn, id).await.unwrap().is_empty());
    }

    {
        let mut conn = db.pool.get().await.unwrap();
        conn.batch_execute("INSERT INTO queue_installation DEFAULT VALUES")
            .await
            .unwrap();
    }
    wait_for(&db, id, TaskStatus::Done, Duration::from_secs(5)).await;
    tokio::time::timeout(
        Duration::from_secs(5),
        health.wait_for(|h| h.status == HealthStatus::Healthy),
    )
    .await
    .expect("health never recovered")
    .unwrap();

    run.stop().await;
    db.cleanup().await;
}

/// A host's session `lock_timeout` stricter than `stall_timeout` still applies to the claim.
#[tokio::test]
async fn a_claim_keeps_a_stricter_host_lock_timeout() {
    let db = TestDb::new().await;
    enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let pool = db.pool_with_options(16, "-c lock_timeout=50ms");
    let mut lock = db.lock_table("queue_tasks").await;
    let scheduler = Scheduler::builder(pool.clone())
        .stall_timeout(Duration::from_secs(10))
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let mut health = scheduler.health();
    let run = start(scheduler);

    let degraded = tokio::time::timeout(
        Duration::from_secs(1),
        health.wait_for(|h| h.status == HealthStatus::Degraded),
    )
    .await
    .expect("health never degraded")
    .unwrap()
    .clone();
    let error = degraded.last_error.unwrap();
    assert!(error.contains("lock timeout"), "{error}");

    lock.batch_execute("COMMIT").await.unwrap();
    run.stop().await;
    pool.close();
    db.cleanup().await;
}

fn start<P: pg_task_scheduler::SchedulerPool>(scheduler: Scheduler<P>) -> Worker {
    let cancel = CancellationToken::new();
    let handle = tokio::spawn(scheduler.run_until_shutdown(cancel.clone()));
    Worker { cancel, handle }
}

impl Worker {
    async fn stop(self) {
        self.cancel.cancel();
        self.handle.await.unwrap();
    }
}

/// Poll `store::task` until the task reaches `status`; panics after `timeout`.
async fn wait_for(db: &TestDb, id: TaskId, status: TaskStatus, timeout: Duration) -> TaskView {
    let start = Instant::now();
    loop {
        let t = {
            let mut conn = db.pool.get().await.unwrap();
            store::task(&mut conn, id).await.unwrap().unwrap()
        };
        if t.state.status() == status {
            return t;
        }
        assert!(
            start.elapsed() < timeout,
            "task still {:?} after {timeout:?}, wanted {status:?}",
            t.state
        );
        tokio::time::sleep(ms(20)).await;
    }
}

async fn outcomes(db: &TestDb, id: TaskId) -> Vec<Option<&'static str>> {
    let mut conn = db.pool.get().await.unwrap();
    store::attempts(&mut conn, id)
        .await
        .unwrap()
        .into_iter()
        .map(|a| common::outcome(&a))
        .collect()
}

#[tokio::test]
async fn worker_completes_task_and_reports_healthy() {
    let db = TestDb::new().await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .lease_duration(ms(1000))
        .heartbeat_interval(ms(100))
        .register_task::<Job, _, _>(|_ctx, _args| async {
            // Outlives the lease: only heartbeats keep it.
            tokio::time::sleep(ms(1500)).await;
            Ok(())
        })
        .unwrap()
        .build()
        .unwrap();
    let mut health = scheduler.health();
    let run = start(scheduler);

    wait_for(&db, id, TaskStatus::Done, Duration::from_secs(20)).await;
    assert_eq!(outcomes(&db, id).await, [Some("done")]);
    // Healthy once the reap (and, with `cron`, the materializer) has reported too.
    tokio::time::timeout(
        Duration::from_secs(20),
        health.wait_for(|h| h.status == HealthStatus::Healthy),
    )
    .await
    .expect("health never became healthy")
    .unwrap();

    run.stop().await;
    assert_eq!(health.borrow().status, HealthStatus::Stopped);
    db.cleanup().await;
}

#[tokio::test]
async fn notification_wakes_idle_worker() {
    let db = TestDb::new().await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .max_poll_interval(Duration::from_secs(10))
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);
    tokio::time::sleep(ms(300)).await; // idle and listening

    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    wait_for(&db, id, TaskStatus::Done, Duration::from_secs(2)).await;

    run.stop().await;
    db.cleanup().await;
}

#[tokio::test]
async fn scheduled_task_runs_at_due_time_not_poll_interval() {
    let db = TestDb::new().await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .max_poll_interval(Duration::from_secs(10))
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);
    tokio::time::sleep(ms(300)).await; // idle and listening

    let due = Utc::now() + chrono::Duration::seconds(1);
    let id = enqueue_job(&db, "k", EnqueueOptions::at(due)).await;
    let task = wait_for(&db, id, TaskStatus::Done, Duration::from_secs(3)).await;

    let mut conn = db.pool.get().await.unwrap();
    let attempts = store::attempts(&mut conn, id).await.unwrap();
    assert_eq!(attempts.len(), 1);
    assert!(
        attempts[0].started_at >= task.due_at,
        "claimed at {} before due {}",
        attempts[0].started_at,
        task.due_at
    );
    drop(conn);

    run.stop().await;
    db.cleanup().await;
}

#[tokio::test]
async fn retryable_error_requeues_with_backoff_then_dies() {
    let db = TestDb::new().await;
    let options = EnqueueOptions::immediate().max_attempts(MaxAttempts::try_from(2).unwrap());
    let id = enqueue_job(&db, "k", options).await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .base_retry_delay(ms(200))
        .retry_jitter(Duration::ZERO)
        .register_task::<Job, _, _>(|_ctx, _args| async { Err(TaskError::retry("flaky")) })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);

    let task = wait_for(&db, id, TaskStatus::Dead, Duration::from_secs(20)).await;
    assert_eq!(task.last_error.as_deref(), Some("flaky"));
    let mut conn = db.pool.get().await.unwrap();
    let attempts = store::attempts(&mut conn, id).await.unwrap();
    let got: Vec<_> = attempts.iter().map(common::outcome).collect();
    assert_eq!(got, [Some("retry"), Some("dead")]);
    let AttemptState::Closed { finished_at, .. } = attempts[0].state else {
        panic!("first attempt still open");
    };
    let gap = attempts[1].started_at - finished_at;
    assert!(
        gap >= chrono::Duration::milliseconds(200),
        "backoff gap {gap}"
    );
    drop(conn);

    run.stop().await;
    db.cleanup().await;
}

#[tokio::test]
async fn permanent_error_marks_dead_after_one_attempt() {
    let db = TestDb::new().await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .register_task::<Job, _, _>(|_ctx, _args| async { Err(TaskError::permanent("bad input")) })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);

    let task = wait_for(&db, id, TaskStatus::Dead, Duration::from_secs(20)).await;
    assert_eq!(task.attempts, 1);
    assert_eq!(task.last_error.as_deref(), Some("bad input"));
    assert_eq!(outcomes(&db, id).await, [Some("dead")]);

    run.stop().await;
    db.cleanup().await;
}

#[tokio::test]
async fn undecodable_arguments_are_dead_after_one_attempt() {
    struct Count;
    impl Task for Count {
        const NAME: &'static str = "job";
        type Args = u32;
    }
    let db = TestDb::new().await;
    // `Job` enqueues the JSON object `{}`, which is not a `u32`.
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .register_task::<Count, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);

    let task = wait_for(&db, id, TaskStatus::Dead, Duration::from_secs(20)).await;
    assert_eq!(task.attempts, 1);
    assert_eq!(task.max_attempts.get(), 3);

    run.stop().await;
    db.cleanup().await;
}

#[tokio::test]
async fn permanent_failure_with_a_nul_in_its_message_is_recorded() {
    let db = TestDb::new().await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .register_task::<Job, _, _>(|_ctx, _args| async { Err(TaskError::permanent("bad\0news")) })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);

    let task = wait_for(&db, id, TaskStatus::Dead, Duration::from_secs(20)).await;
    assert_eq!(task.attempts, 1);
    assert_eq!(task.last_error.as_deref(), Some("bad\\0news"));

    run.stop().await;
    db.cleanup().await;
}

#[tokio::test]
async fn an_interrupted_handler_outside_shutdown_is_retried_with_the_crates_message() {
    let db = TestDb::new().await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .base_retry_delay(Duration::from_secs(3600))
        .max_retry_delay(Duration::from_secs(3600))
        .register_task::<Job, _, _>(|_ctx, _args| async { Err(TaskError::interrupted()) })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);

    let start = Instant::now();
    while outcomes(&db, id).await != [Some("retry")] {
        assert!(start.elapsed() < Duration::from_secs(3), "never retried");
        tokio::time::sleep(ms(20)).await;
    }
    let mut conn = db.pool.get().await.unwrap();
    let task = store::task(&mut conn, id).await.unwrap().unwrap();
    drop(conn);
    assert_eq!(task.state.status(), TaskStatus::Queued);
    assert_eq!(task.attempts, 1, "outside shutdown the attempt counts");
    assert!(task.due_at > Utc::now() + chrono::Duration::minutes(30));
    assert_eq!(
        task.last_error.as_deref(),
        Some("handler returned TaskError::interrupted outside shutdown")
    );

    run.stop().await;
    db.cleanup().await;
}

#[tokio::test]
async fn a_dropped_db_contained_handler_releases_its_row_within_the_lease() {
    let db = TestDb::new().await;
    let id = enqueue_job(
        &db,
        "k",
        EnqueueOptions::immediate().max_attempts(MaxAttempts::try_from(1).unwrap()),
    )
    .await;
    // Kept alive for the whole test: the dropped handler's connection stays checked out of or
    // returned to it, so only the server can end the abandoned transaction.
    let handler_pool = db.sized_pool(1);
    let pool = handler_pool.clone();
    let scheduler = Scheduler::builder(db.pool.clone())
        .lease_duration(ms(1000))
        .heartbeat_interval(ms(250))
        .reaper_interval(ms(100))
        .register_task::<Job, _, _>(move |ctx, _args| {
            let pool = pool.clone();
            async move {
                let mut conn = pool
                    .get()
                    .await
                    .map_err(|e| TaskError::retry(e.to_string()))?;
                conn.transaction::<_, SchedulerError, _>(async |c| {
                    store::lock_owned(c, &ctx.lease).await?;
                    std::future::pending::<()>().await;
                    Ok(())
                })
                .await
                .map_err(|e| TaskError::retry(e.to_string()))
            }
        })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);

    wait_for(&db, id, TaskStatus::Dead, Duration::from_secs(15)).await;
    assert_eq!(outcomes(&db, id).await, [Some("lease_expired")]);
    run.stop().await;
    drop(handler_pool);
    db.cleanup().await;
}

/// Dropping a handler cannot recall a COMMIT that PostgreSQL already has. The effect and the
/// completion then both commit, so the task is done and shutdown does not release it.
#[tokio::test]
async fn a_handler_dropped_during_its_commit_leaves_the_task_done() {
    let db = TestDb::new().await;
    // The deferred trigger makes COMMIT wait for `gate`.
    db.install(
        "CREATE TABLE effects (task_id BIGINT NOT NULL); CREATE TABLE gate (); \
         CREATE FUNCTION wait_for_gate() RETURNS trigger AS $$ \
         BEGIN PERFORM count(*) FROM gate; RETURN NULL; END $$ LANGUAGE plpgsql; \
         CREATE CONSTRAINT TRIGGER wait_for_gate AFTER INSERT ON effects \
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION wait_for_gate()",
    )
    .await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let mut gate = db.lock_table("gate").await;
    let gate_pid = common::backend_pid(&mut gate).await;
    let pool = db.sized_pool(8);
    let dropped = CancellationToken::new();
    let (p, d) = (pool.clone(), dropped.clone());
    let scheduler = Scheduler::builder(pool.clone())
        .max_poll_interval(ms(50))
        .shutdown_timeout(ms(20))
        .register_task::<Job, _, _>(move |ctx, _args| {
            let (pool, guard) = (p.clone(), d.clone().drop_guard());
            async move {
                let _guard = guard;
                let mut conn = SchedulerPool::acquire(&pool)
                    .await
                    .map_err(TaskError::retry)?;
                conn.transaction::<_, SchedulerError, _>(async |c| {
                    store::lock_owned(c, &ctx.lease).await?;
                    diesel::sql_query("INSERT INTO effects VALUES ($1)")
                        .bind::<diesel::sql_types::BigInt, _>(ctx.lease.task_id())
                        .execute(c)
                        .await?;
                    store::complete(c, &ctx.lease).await
                })
                .await
                .map_err(TaskError::retry)
            }
        })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);
    let committing = format!(
        "SELECT count(*) AS n FROM pg_stat_activity \
         WHERE query = 'COMMIT' AND {gate_pid} = ANY(pg_blocking_pids(pid))"
    );
    assert!(
        until(Duration::from_secs(10), async || {
            db.scalar(&committing).await == 1
        })
        .await,
        "the handler never sent COMMIT"
    );
    let stop = tokio::spawn(run.stop());
    tokio::time::timeout(Duration::from_secs(5), dropped.cancelled())
        .await
        .expect("shutdown never dropped the handler");
    let effects = "SELECT count(*) AS n FROM effects";
    assert_eq!(db.scalar(effects).await, 0, "the commit had already ended");

    gate.batch_execute("COMMIT").await.unwrap();
    stop.await.unwrap();
    wait_for(&db, id, TaskStatus::Done, Duration::from_secs(5)).await;
    assert_eq!(db.scalar(effects).await, 1);
    assert_eq!(outcomes(&db, id).await, [Some("done")]);
    pool.close();
    drop(gate);
    db.cleanup().await;
}

#[tokio::test]
async fn db_contained_handler_survives_heartbeat_while_holding_row_lock() {
    let db = TestDb::new().await;
    db.pool
        .get()
        .await
        .unwrap()
        .batch_execute("CREATE TABLE effects (task_key TEXT NOT NULL)")
        .await
        .unwrap();
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let pool = db.pool.clone();
    let scheduler = Scheduler::builder(db.pool.clone())
        // The blocked heartbeats cannot renew it, so it leaves seconds to spare on a slow host.
        .lease_duration(Duration::from_secs(5))
        .heartbeat_interval(ms(200))
        .register_task::<Job, _, _>(move |ctx, _args| {
            let pool = pool.clone();
            async move {
                let mut conn = pool
                    .get()
                    .await
                    .map_err(|e| TaskError::retry(e.to_string()))?;
                conn.transaction::<_, SchedulerError, _>(async |c| {
                    store::lock_owned(c, &ctx.lease).await?;
                    // Hold the row lock across the heartbeat at 200 ms (and the one due at 400 ms).
                    tokio::time::sleep(ms(450)).await;
                    diesel::sql_query("INSERT INTO effects (task_key) VALUES ($1)")
                        .bind::<diesel::sql_types::Text, _>(ctx.task_key.as_str())
                        .execute(c)
                        .await?;
                    store::complete(c, &ctx.lease).await
                })
                .await
                .map_err(|e| TaskError::retry(e.to_string()))
            }
        })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);

    wait_for(&db, id, TaskStatus::Done, Duration::from_secs(20)).await;
    assert_eq!(db.scalar("SELECT count(*) AS n FROM effects").await, 1);
    assert_eq!(outcomes(&db, id).await, [Some("done")]);
    // A cancelled heartbeat must not leave a transaction open on the row.
    let mut idle = -1;
    for _ in 0..50 {
        idle = db
            .scalar(
                "SELECT count(*) AS n FROM pg_locks l \
                 JOIN pg_stat_activity a ON a.pid = l.pid \
                 WHERE a.state = 'idle in transaction' AND a.pid <> pg_backend_pid() \
                 AND l.relation = 'queue_tasks'::regclass",
            )
            .await;
        if idle == 0 {
            break;
        }
        tokio::time::sleep(ms(100)).await;
    }
    assert_eq!(idle, 0, "idle-in-transaction backend left behind");

    run.stop().await;
    db.cleanup().await;
}

async fn locked_until(db: &TestDb, id: TaskId) -> chrono::DateTime<Utc> {
    let mut conn = db.pool.get().await.unwrap();
    match store::task(&mut conn, id).await.unwrap().unwrap().state {
        TaskState::Running { locked_until, .. } => locked_until,
        other => panic!("task not running: {other:?}"),
    }
}

/// Dropping the scheduler future ends its dispatches, so a heartbeat already waiting on the
/// row lock renews nothing once the lock is free.
#[tokio::test]
async fn dropped_scheduler_does_not_renew_a_pending_heartbeat() {
    let db = TestDb::new().await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .lease_duration(ms(600))
        .heartbeat_interval(ms(150))
        .register_task::<Job, _, _>(|_ctx, _args| async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok(())
        })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);
    wait_for(&db, id, TaskStatus::Running, Duration::from_secs(3)).await;

    let mut holder = db.pool.get().await.unwrap();
    holder
        .batch_execute(&format!(
            "BEGIN; SELECT 1 FROM queue_tasks WHERE id = {} FOR UPDATE",
            id.0
        ))
        .await
        .unwrap();
    // This test's schema resolves the regclass, so only its own heartbeat counts.
    let start = Instant::now();
    while db
        .scalar(
            "SELECT count(*) AS n FROM pg_locks l \
             JOIN pg_stat_activity a ON a.pid = l.pid \
             WHERE a.wait_event_type = 'Lock' AND l.relation = 'queue_tasks'::regclass",
        )
        .await
        == 0
    {
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "no heartbeat blocked on the row lock"
        );
        tokio::time::sleep(ms(10)).await;
    }

    run.handle.abort();
    assert!(run.handle.await.unwrap_err().is_cancelled());
    let before = locked_until(&db, id).await;
    holder.batch_execute("ROLLBACK").await.unwrap();
    tokio::time::sleep(ms(300)).await;
    assert_eq!(
        locked_until(&db, id).await,
        before,
        "a heartbeat renewed the lease after its scheduler was dropped"
    );
    db.cleanup().await;
}

/// Graceful shutdown does not stop heartbeats: a handler that ignores `ctx.cancellation` and
/// outlives three leases while draining still completes its task.
#[tokio::test]
async fn draining_handler_keeps_its_lease() {
    let db = TestDb::new().await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .lease_duration(ms(1000))
        .heartbeat_interval(ms(100))
        .reaper_interval(ms(50))
        .shutdown_timeout(Duration::from_secs(5))
        .register_task::<Job, _, _>(|_ctx, _args| async {
            tokio::time::sleep(ms(1500)).await;
            Ok(())
        })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);
    wait_for(&db, id, TaskStatus::Running, Duration::from_secs(3)).await;
    run.stop().await;
    let mut conn = db.pool.get().await.unwrap();
    let task = store::task(&mut conn, id).await.unwrap().unwrap();
    assert_eq!(task.state.status(), TaskStatus::Done);
    assert_eq!(outcomes(&db, id).await, [Some("done")]);
    db.cleanup().await;
}

/// Shutdown aborts a dispatch whose completion is blocked on a row lock. The completion runs on
/// its own task, so it still commits once the lock is free instead of leaving its transaction
/// open on a pooled connection.
#[tokio::test]
async fn an_aborted_finalizer_still_commits() {
    let db = TestDb::new().await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let (go, wait) = tokio::sync::oneshot::channel::<()>();
    let wait = Arc::new(Mutex::new(Some(wait)));
    let scheduler = Scheduler::builder(db.pool.clone())
        .lease_duration(Duration::from_secs(30))
        .heartbeat_interval(Duration::from_secs(10))
        .shutdown_timeout(ms(100))
        .register_task::<Job, _, _>(move |_ctx, _args| {
            let wait = wait.lock().unwrap().take();
            async move {
                if let Some(wait) = wait {
                    let _ = wait.await;
                }
                Ok(())
            }
        })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);
    wait_for(&db, id, TaskStatus::Running, Duration::from_secs(3)).await;

    let mut a = db.pool.get().await.unwrap();
    let a_pid = common::backend_pid(&mut a).await;
    a.batch_execute(&format!(
        "BEGIN; SELECT 1 FROM queue_task_attempts WHERE task_id = {} FOR UPDATE",
        id.0
    ))
    .await
    .unwrap();
    go.send(()).unwrap();
    // The worker's `complete` now waits on A's lock; nothing else in this test can.
    let start = Instant::now();
    while db
        .scalar(&format!(
            "SELECT count(*) AS n FROM pg_stat_activity WHERE {a_pid} = ANY(pg_blocking_pids(pid))"
        ))
        .await
        == 0
    {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "complete never blocked on the attempt row"
        );
        tokio::time::sleep(ms(10)).await;
    }

    // Drains for `shutdown_timeout`, then 5 s more, then aborts the blocked dispatch.
    run.stop().await;
    a.batch_execute("COMMIT").await.unwrap();
    wait_for(&db, id, TaskStatus::Done, Duration::from_secs(20)).await;
    assert_eq!(outcomes(&db, id).await, [Some("done")]);
    db.cleanup().await;
}

/// A handler whose timer is due on the same poll as the lease deadline is dropped, not resumed:
/// blocking the runtime stops heartbeats, so the local deadline passes with the handler suspended.
#[tokio::test]
async fn a_handler_suspended_past_its_lease_is_not_resumed() {
    let db = TestDb::new().await;
    enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let started = Arc::new(Notify::new());
    let effect = Arc::new(AtomicBool::new(false));
    let scheduler = Scheduler::builder(db.pool.clone())
        .lease_duration(ms(300))
        .heartbeat_interval(ms(100))
        .register_task::<Job, _, _>({
            let (started, effect) = (started.clone(), effect.clone());
            move |_ctx, _args| {
                let (started, effect) = (started.clone(), effect.clone());
                async move {
                    started.notify_one();
                    tokio::time::sleep(ms(200)).await;
                    effect.store(true, Ordering::SeqCst);
                    Ok(())
                }
            }
        })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);
    tokio::time::timeout(Duration::from_secs(20), started.notified())
        .await
        .unwrap();
    assert!(!AtomicBool::load(&effect, Ordering::SeqCst));
    // No heartbeat can run meanwhile: the local deadline is at most 300 ms from here, and the
    // handler's 200 ms timer is due too.
    std::thread::sleep(ms(500));
    tokio::time::sleep(ms(100)).await;
    assert!(
        !AtomicBool::load(&effect, Ordering::SeqCst),
        "the handler resumed after its lease expired"
    );
    run.stop().await;
    db.cleanup().await;
}

#[tokio::test]
async fn bulk_workers_process_each_task_once() {
    let db = TestDb::new().await;
    for i in 0..200 {
        enqueue_job(&db, &format!("k{i}"), EnqueueOptions::immediate()).await;
    }
    let runs: Vec<_> = (0..3)
        .map(|_| {
            start(
                Scheduler::builder(db.pool.clone())
                    .queue("default", n(4))
                    .unwrap()
                    .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
                    .unwrap()
                    .build()
                    .unwrap(),
            )
        })
        .collect();

    let start = Instant::now();
    while db
        .scalar("SELECT count(*) AS n FROM queue_tasks WHERE status = 'done'")
        .await
        < 200
    {
        assert!(start.elapsed() < Duration::from_secs(20), "not all done");
        tokio::time::sleep(ms(20)).await;
    }
    for run in runs {
        run.stop().await;
    }

    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_task_attempts")
            .await,
        200
    );
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_tasks WHERE attempts <> 1")
            .await,
        0
    );
    db.cleanup().await;
}

/// One pool of 2 would give both slots to the priority-10 tasks forever; queues isolate capacity.
#[tokio::test]
async fn busy_queue_does_not_starve_another_queue() {
    let db = TestDb::new().await;
    for i in 0..3 {
        let options = EnqueueOptions::immediate().priority(Priority::new(10));
        enqueue_job(&db, &format!("hi{i}"), options).await;
    }
    let lo = enqueue_job(&db, "lo", EnqueueOptions::immediate().queue(bulk())).await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .queue("default", n(1))
        .unwrap()
        .queue("bulk", n(1))
        .unwrap()
        .shutdown_timeout(ms(100))
        .register_task::<Job, _, _>(|ctx, _args| async move {
            if ctx.task_key.as_str().starts_with("hi") {
                std::future::pending::<()>().await;
            }
            Ok(())
        })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);

    wait_for(&db, lo, TaskStatus::Done, Duration::from_secs(3)).await;
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_tasks WHERE status = 'running'")
            .await,
        1
    );
    assert_eq!(
        db.scalar(
            "SELECT count(*) AS n FROM queue_tasks WHERE status = 'queued' AND task_key LIKE 'hi%'"
        )
        .await,
        2
    );

    run.stop().await;
    db.cleanup().await;
}

#[tokio::test]
async fn worker_claims_only_its_configured_queues() {
    let db = TestDb::new().await;
    let d = enqueue_job(&db, "d", EnqueueOptions::immediate()).await;
    let b = enqueue_job(&db, "b", EnqueueOptions::immediate().queue(bulk())).await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .queue("bulk", n(1))
        .unwrap()
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);

    wait_for(&db, b, TaskStatus::Done, Duration::from_secs(3)).await;
    tokio::time::sleep(ms(300)).await;
    let task = {
        let mut conn = db.pool.get().await.unwrap();
        store::task(&mut conn, d).await.unwrap().unwrap()
    };
    assert_eq!(task.state.status(), TaskStatus::Queued);
    assert_eq!(task.attempts, 0);

    run.stop().await;
    db.cleanup().await;
}

/// Fake remote API that deduplicates by idempotency key: calls per key.
type Remote = Arc<Mutex<HashMap<String, u32>>>;

fn call_remote(remote: &Remote, key: &str) {
    *remote.lock().unwrap().entry(key.to_owned()).or_default() += 1;
}

#[tokio::test]
async fn crash_after_remote_accept_does_not_duplicate_external_effect() {
    let db = TestDb::new().await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let remote = Remote::default();
    let accepted = Arc::new(Notify::new());

    let (remote_a, accepted_a) = (remote.clone(), accepted.clone());
    let a = Scheduler::builder(db.pool.clone())
        .lease_duration(ms(500))
        .heartbeat_interval(ms(150))
        .register_task::<Job, _, _>(move |ctx, _args| {
            let (remote, accepted) = (remote_a.clone(), accepted_a.clone());
            async move {
                call_remote(&remote, ctx.task_key.as_str());
                accepted.notify_one();
                // "Crash" after the remote accepted, before the ACK.
                std::future::pending().await
            }
        })
        .unwrap()
        .build()
        .unwrap();
    let run_a = start(a);
    tokio::time::timeout(Duration::from_secs(20), accepted.notified())
        .await
        .expect("worker A should call the remote");
    // Crash worker A: dropping its run aborts the handler with no release, so the lease is left
    // for the reaper (a graceful stop would release the task).
    run_a.handle.abort();
    let _ = run_a.handle.await;

    let remote_b = remote.clone();
    let b = Scheduler::builder(db.pool.clone())
        .crash_retry_delay(Duration::ZERO)
        .reaper_interval(ms(100))
        .register_task::<Job, _, _>(move |ctx, _args| {
            let remote = remote_b.clone();
            async move {
                call_remote(&remote, ctx.task_key.as_str());
                Ok(())
            }
        })
        .unwrap()
        .build()
        .unwrap();
    let run_b = start(b);
    wait_for(&db, id, TaskStatus::Done, Duration::from_secs(20)).await;
    run_b.stop().await;

    let calls = remote.lock().unwrap().clone();
    assert_eq!(calls.values().sum::<u32>(), 2, "remote calls");
    assert_eq!(calls.len(), 1, "distinct effects");
    assert_eq!(
        outcomes(&db, id).await,
        [Some("lease_expired"), Some("done")]
    );
    db.cleanup().await;
}

/// Claim one queued `name` task outside any scheduler, with a 60 s lease.
async fn claim_elsewhere(db: &TestDb, name: &str) -> TaskId {
    let mut conn = db.pool.get().await.unwrap();
    store::claim(
        &mut conn,
        &WorkerId::generate(),
        &pg_task_scheduler::QueueName::default(),
        &[pg_task_scheduler::TaskName::try_from(name).unwrap()],
        NonZeroU32::MIN,
        common::lease(Duration::from_secs(60)),
    )
    .await
    .unwrap()
    .ready
    .pop()
    .unwrap()
    .lease
    .task_id()
}

/// Dropping the run future without cancelling it (an aborted JoinHandle, a failed
/// `try_join!` sibling) must stop maintenance, and must not hand the LISTEN connection
/// back to the pool still subscribed, where it would buffer every notification.
#[tokio::test]
async fn aborted_run_stops_maintenance_and_unlistens() {
    let db = TestDb::new().await;
    struct Other;
    impl Task for Other {
        const NAME: &'static str = "other";
        type Args = serde_json::Value;
    }
    let mut conn = db.pool.get().await.unwrap();
    enqueue::<Other>(
        &mut conn,
        TaskKey::try_from("other").unwrap(),
        json!({}),
        EnqueueOptions::immediate(),
    )
    .await
    .unwrap();
    drop(conn);
    let other = claim_elsewhere(&db, "other").await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .reaper_interval(ms(50))
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let health = scheduler.health();
    let Worker { cancel, handle } = start(scheduler);
    tokio::time::sleep(ms(300)).await; // idle and listening
    handle.abort();
    assert!(handle.await.unwrap_err().is_cancelled());
    assert_eq!(health.borrow().status, HealthStatus::Stopped);

    // A detached maintenance task would reap this within one 50 ms interval.
    db.expire_lease(other).await;
    tokio::time::sleep(ms(300)).await;
    let task = {
        let mut conn = db.pool.get().await.unwrap();
        store::task(&mut conn, other).await.unwrap().unwrap()
    };
    assert_eq!(
        task.state.status(),
        TaskStatus::Running,
        "maintenance outlived the run"
    );
    assert_pool_not_listening(&db).await;
    drop(cancel);
    db.cleanup().await;
}

/// Dropping the run future from a thread outside the runtime (e.g. a future polled by
/// `block_on` and dropped afterwards) must still UNLISTEN the pooled connection.
#[test]
fn run_dropped_outside_runtime_still_unlistens() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let db = rt.block_on(TestDb::new());
    let scheduler = Scheduler::builder(db.pool.clone())
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let health = scheduler.health();
    let mut run = Box::pin(scheduler.run_until_shutdown(CancellationToken::new()));
    rt.block_on(async {
        tokio::select! {
            _ = &mut run => panic!("run ended without cancellation"),
            () = tokio::time::sleep(ms(300)) => {} // idle and listening
        }
    });
    drop(run); // outside any runtime context
    assert_eq!(health.borrow().status, HealthStatus::Stopped);
    rt.block_on(async {
        assert_pool_not_listening(&db).await;
        db.cleanup().await;
    });
}

/// The scheduler's LISTEN session comes from the host's pool, where every session already
/// listens on the host's own channel. Stopping must remove only `queue_available`: the
/// host's subscription outlives the scheduler's use of the session.
#[tokio::test]
async fn a_borrowed_session_keeps_the_hosts_own_listen() {
    let db = TestDb::new().await;
    let pool = db.pool_listening_on("host_channel", 8);
    let scheduler = Scheduler::builder(pool.clone())
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    wait_for(&db, id, TaskStatus::Done, Duration::from_secs(20)).await;
    run.stop().await;

    // All 8 at once, so the last waits for the listening session to come back.
    let mut conns = tokio::time::timeout(Duration::from_secs(20), async {
        let mut conns = Vec::new();
        for _ in 0..8 {
            conns.push(pool.get().await.unwrap());
        }
        conns
    })
    .await
    .expect("a connection never returned");
    for conn in &mut conns {
        let channels = listening_channels(conn).await;
        assert!(
            channels.iter().any(|c| c == "host_channel"),
            "the host's LISTEN was removed: {channels:?}"
        );
        assert!(
            !channels.iter().any(|c| c == "queue_available"),
            "still listening on queue_available"
        );
    }
    drop(conns);
    pool.close();
    db.cleanup().await;
}

#[derive(diesel::QueryableByName)]
struct Channel {
    #[diesel(sql_type = diesel::sql_types::Text)]
    channel: String,
}

async fn listening_channels(conn: &mut AsyncPgConnection) -> Vec<String> {
    diesel::sql_query("SELECT pg_listening_channels() AS channel")
        .load::<Channel>(conn)
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.channel)
        .collect()
}

/// Wait for every pooled connection to be idle in the pool (a stopping receiver holds the
/// listener until its UNLISTEN is done), then check that none of them still listens on
/// `queue_available`.
async fn assert_pool_not_listening(db: &TestDb) {
    let start = Instant::now();
    while db.pool.status().available < db.pool.status().size {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "a connection never returned"
        );
        tokio::time::sleep(ms(20)).await;
    }
    let mut conns = Vec::new();
    for _ in 0..db.pool.status().size {
        conns.push(db.pool.get().await.unwrap());
    }
    for conn in &mut conns {
        let channels = listening_channels(conn).await;
        assert!(
            !channels.iter().any(|c| c == "queue_available"),
            "a pooled connection still LISTENs on queue_available"
        );
    }
}

/// A retention backlog must not hold up lease recovery: the reaper has its own loop, so it
/// runs while retention drains the backlog.
#[tokio::test]
async fn cleanup_backlog_does_not_starve_reaper() {
    let db = TestDb::new().await;
    db.pool
        .get()
        .await
        .unwrap()
        .batch_execute(&common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             SELECT 'old-' || i, 'job', 'done', now() - interval '31 days' \
             FROM generate_series(1, 20000) AS i",
        ))
        .await
        .unwrap();
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    claim_elsewhere(&db, "job").await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .reaper_interval(ms(100))
        .crash_retry_delay(Duration::from_secs(3600)) // keep the reaped task queued
        .retention(Retention {
            batch_size: NonZeroU32::MIN, // one row per cleanup batch: a long drain
            ..Retention::default()
        })
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);
    tokio::time::sleep(ms(200)).await; // retention is now draining the backlog

    db.expire_lease(id).await;
    wait_for(&db, id, TaskStatus::Queued, Duration::from_secs(1)).await;
    let left = db
        .scalar("SELECT count(*) AS n FROM queue_tasks WHERE status = 'done'")
        .await;
    assert!(
        left > 0,
        "the backlog drained first, so this proves nothing"
    );

    run.stop().await;
    db.cleanup().await;
}

/// The reviewer's case: retention's outbox delete blocks on a table lock, and an expired lease
/// is reaped all the same, because the reaper has a loop and a connection of its own.
#[tokio::test]
async fn an_expired_lease_is_reaped_while_the_outbox_is_locked() {
    let db = TestDb::new().await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    claim_elsewhere(&db, "job").await;
    let mut lock = db.lock_table("queue_outbox").await;
    let holder = common::backend_pid(&mut lock).await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .reaper_interval(ms(40))
        .crash_retry_delay(Duration::from_secs(3600)) // keep the reaped task queued
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);

    // Retention's delete is stuck behind the lock, whether or not it has rows to delete.
    let blocked = until(Duration::from_secs(20), async || {
        db.scalar(&format!(
            "SELECT count(*) AS n FROM pg_stat_activity WHERE wait_event_type = 'Lock' \
             AND {holder} = ANY(pg_blocking_pids(pid))"
        ))
        .await
            > 0
    })
    .await;
    assert!(blocked, "retention never blocked on the outbox lock");

    db.expire_lease(id).await;
    wait_for(&db, id, TaskStatus::Queued, Duration::from_secs(2)).await;
    assert_eq!(outcomes(&db, id).await, [Some("lease_expired")]);

    lock.batch_execute("COMMIT").await.unwrap();
    run.stop().await;
    db.cleanup().await;
}

/// An outbox cleanup that cannot get its table lock is counted, but the task-retention deletes
/// already committed in their own transaction stay committed.
#[tokio::test]
async fn outbox_cleanup_failure_does_not_roll_back_task_deletes() {
    let counters = Counters::default();
    let _recorder = metrics::set_default_local_recorder(&counters);
    let db = TestDb::new().await;
    db.pool
        .get()
        .await
        .unwrap()
        .batch_execute(&common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             SELECT 'old-' || v.key, 'job', v.status, now() - interval '31 days' \
             FROM (VALUES ('done', 'done'), ('dead', 'dead'), ('cancelled', 'cancelled')) \
                  AS v(key, status)",
        ))
        .await
        .unwrap();
    let mut lock = db.lock_table("queue_outbox").await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .stall_timeout(ms(200))
        .reaper_interval(ms(40))
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let cleanup_failures = "pg_task_scheduler_cleanup_failures_total";
    let before = counters.get(cleanup_failures);
    let run = start(scheduler);

    assert!(
        until(Duration::from_secs(10), async || counters
            .get(cleanup_failures)
            > before)
        .await,
        "outbox cleanup failure not counted: {before} -> {}",
        counters.get(cleanup_failures)
    );
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_tasks WHERE task_key LIKE 'old-%'")
            .await,
        0,
        "outbox cleanup failure rolled back task deletes"
    );

    lock.batch_execute("COMMIT").await.unwrap();
    run.stop().await;
    db.cleanup().await;
}

/// An aged outbox backlog of many windows drains while two schedulers with the same retention
/// serve a steady load whose tasks emit commands of their own. Those become overdue in turn, so
/// cleanup must also keep up with arrivals, and that is checked before the producer stops. Every
/// command the relay holds back survives, old and new, and a lease that expires meanwhile is
/// recovered at the reaper's own pace.
#[tokio::test]
async fn an_aged_outbox_drains_under_load_and_leases_still_recover() {
    // The relay publishes the new commands except every fourth, and none of the old pending ones.
    const PUBLISH: &str = "DELETE FROM queue_outbox_pending USING queue_outbox AS o \
         WHERE o.id = outbox_id AND o.command_key LIKE 'new%' AND o.task_id % 4 <> 0";

    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    // Alternate runs of ten pending and thirty published rows, 400 in all: at least 8 windows.
    for (keys, pending, rows) in [
        ("old-pending", true, "g % 40 < 10"),
        ("old-published", false, "g % 40 >= 10"),
    ] {
        conn.batch_execute(&common::with_outbox(
            &format!(
                "INSERT INTO queue_outbox (task_id, command_key, created_at) \
                 SELECT 1000000 + g, '{keys}' || g, now() - interval '9 days' + g * interval '1 second' \
                 FROM generate_series(0, 399) g WHERE {rows}"
            ),
            pending,
        ))
        .await
        .unwrap();
    }
    let schedulers = [(); 2].map(|()| {
        // Two handlers, the seven connections of the documented budget, and one per handler.
        let pool = db.sized_pool(11);
        let handler_pool = pool.clone();
        let scheduler = Scheduler::builder(pool.clone())
            .queue("default", n(2))
            .unwrap()
            .reaper_interval(ms(100))
            .crash_retry_delay(Duration::from_secs(3600)) // it stays `queued` once recovered
            .retention(Retention {
                // 2 x about 150 commands a second x 0.1 s is 30: the documented size, rounded up.
                batch_size: NonZeroU32::new(50).unwrap(),
                outbox_published: Duration::from_secs(1),
                ..Default::default()
            })
            .register_task::<Job, _, _>(move |ctx, _args| {
                let pool = handler_pool.clone();
                async move {
                    let command = pg_task_scheduler::OutboxCommand {
                        command_key: format!("new{}", ctx.lease.task_id().0).try_into().unwrap(),
                        topic: "orders".try_into().unwrap(),
                        payload: json!({}),
                    };
                    let mut conn = pool.get().await.unwrap();
                    store::complete_with_outbox(&mut conn, &ctx.lease, &command)
                        .await
                        .map_err(TaskError::retry)
                }
            })
            .unwrap()
            .build()
            .unwrap();
        (start(scheduler), pool)
    });
    let stop = CancellationToken::new();
    let producer = tokio::spawn({
        let (pool, stop) = (db.pool.clone(), stop.clone());
        async move {
            let mut conn = pool.get().await.unwrap();
            let mut sent = 0;
            while !stop.is_cancelled() {
                let key = TaskKey::try_from(format!("load{sent}")).unwrap();
                enqueue::<Job>(&mut conn, key, json!({}), EnqueueOptions::immediate())
                    .await
                    .unwrap();
                sent += 1;
                tokio::time::sleep(ms(5)).await;
            }
            sent
        }
    });
    let count = async |table: &str, filter: &str| {
        db.scalar(&format!("SELECT count(*) AS n FROM {table} WHERE {filter}"))
            .await
    };

    let started = until(Duration::from_secs(20), async || {
        count("queue_outbox", "command_key LIKE 'old-published%'").await < 300
    })
    .await;
    assert!(started, "cleanup never started");
    conn.batch_execute(&common::with_payloads(
        "INSERT INTO queue_tasks (task_key, task_name, status, attempts, locked_by, locked_until) \
         VALUES ('lost', 'nobody', 'running', 1, 'gone', now())",
    ))
    .await
    .unwrap();
    let recovered = until(Duration::from_secs(5), async || {
        count("queue_tasks", "task_key = 'lost' AND status = 'queued'").await == 1
    })
    .await;
    assert!(recovered, "cleanup held up lease recovery");

    // Still producing: the backlog is gone, and 50 commands of this load were emitted, published,
    // became overdue and were deleted.
    let drained = until(Duration::from_secs(20), async || {
        conn.batch_execute(PUBLISH).await.unwrap();
        count("queue_outbox", "command_key LIKE 'old-published%'").await == 0
            && count(
                "queue_tasks",
                "status = 'done' AND NOT EXISTS \
                 (SELECT 1 FROM queue_outbox AS o WHERE o.task_id = queue_tasks.id)",
            )
            .await
                >= 50
    })
    .await;
    assert!(drained, "the published backlog did not drain under load");
    assert!(!producer.is_finished(), "the load ended early");

    stop.cancel();
    let sent: i64 = producer.await.unwrap();
    let settled = until(Duration::from_secs(20), async || {
        conn.batch_execute(PUBLISH).await.unwrap();
        count("queue_tasks", "status = 'done'").await == sent
            && count(
                "queue_outbox",
                "NOT EXISTS (SELECT 1 FROM queue_outbox_pending WHERE outbox_id = id)",
            )
            .await
                == 0
    })
    .await;
    assert!(settled, "published commands outlived their retention");
    // What is left is exactly what was held back.
    let pending = "queue_outbox JOIN queue_outbox_pending ON outbox_id = id";
    assert_eq!(
        (
            count(pending, "command_key LIKE 'old-pending%'").await,
            count(pending, "command_key LIKE 'new%'").await,
        ),
        (
            100,
            count("queue_tasks", "status = 'done' AND id % 4 = 0").await
        ),
        "a pending command was deleted"
    );

    for (run, pool) in schedulers {
        run.stop().await;
        pool.close();
    }
    db.cleanup().await;
}

/// Retention carries its outbox cursor across passes: a pending backlog longer than ten
/// windows is walked past, published rows behind it are deleted, and once the scan wraps a
/// newly published old row is found and deleted while the rest of the backlog survives.
#[tokio::test]
async fn outbox_cleanup_wraps_past_a_long_pending_backlog() {
    let db = TestDb::new().await;
    db.pool
        .get()
        .await
        .unwrap()
        .batch_execute(&format!(
            "{}; {}",
            common::with_outbox(
                "INSERT INTO queue_outbox (task_id, command_key, created_at) \
                 SELECT g, 'p' || g, now() - interval '9 days' FROM generate_series(1, 40) AS g",
                true,
            ),
            common::with_outbox(
                "INSERT INTO queue_outbox (task_id, command_key, created_at) \
                 SELECT g, 'q' || g, now() - interval '8 days' FROM generate_series(41, 43) AS g",
                false,
            ),
        ))
        .await
        .unwrap();
    let scheduler = Scheduler::builder(db.pool.clone())
        .reaper_interval(ms(20))
        .retention(Retention {
            batch_size: NonZeroU32::new(3).unwrap(), // >10 windows of pending backlog
            outbox_published: Duration::from_secs(1),
            ..Retention::default()
        })
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);

    assert!(
        until(Duration::from_secs(20), async || db
            .scalar("SELECT count(*) AS n FROM queue_outbox WHERE command_key LIKE 'q%'")
            .await
            == 0)
        .await,
        "published rows behind the pending backlog were not deleted"
    );
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_outbox_pending")
            .await,
        40
    );

    // Publish the oldest pending command. The next pass starts from the oldest row again
    // because the previous scan exhausted its eligible range.
    db.pool
        .get()
        .await
        .unwrap()
        .batch_execute(
            "DELETE FROM queue_outbox_pending WHERE outbox_id = \
             (SELECT min(outbox_id) FROM queue_outbox_pending)",
        )
        .await
        .unwrap();
    assert!(
        until(Duration::from_secs(10), async || db
            .scalar("SELECT count(*) AS n FROM queue_outbox WHERE command_key = 'p1'")
            .await
            == 0)
        .await,
        "the newly published old row was not deleted on the next wrap"
    );
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_outbox_pending")
            .await,
        39
    );
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_outbox WHERE command_key LIKE 'p%'")
            .await,
        39
    );

    run.stop().await;
    db.cleanup().await;
}

/// A reap that fails keeps health `Degraded`, naming the failure, however many claims succeed
/// meanwhile; the next successful reap clears it.
#[tokio::test]
async fn a_failing_reap_keeps_health_degraded_until_a_reap_succeeds() {
    let db = TestDb::new().await;
    let stuck = enqueue_job(&db, "stuck", EnqueueOptions::immediate()).await;
    claim_elsewhere(&db, "job").await;
    db.pool
        .get()
        .await
        .unwrap()
        .batch_execute(
            "ALTER TABLE queue_task_attempts ADD CONSTRAINT reap_blocked \
             CHECK (outcome IS DISTINCT FROM 'lease_expired') NOT VALID",
        )
        .await
        .unwrap();
    db.expire_lease(stuck).await;
    let interval = ms(40);
    let scheduler = Scheduler::builder(db.pool.clone())
        .reaper_interval(interval)
        .crash_retry_delay(Duration::from_secs(3600))
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let mut health = scheduler.health();
    let run = start(scheduler);

    let degraded = |h: &pg_task_scheduler::WorkerHealth| {
        h.status == HealthStatus::Degraded
            && h.last_error
                .as_deref()
                .is_some_and(|e| e.contains("reap_blocked"))
    };
    tokio::time::timeout(Duration::from_secs(20), health.wait_for(degraded))
        .await
        .expect("health never degraded")
        .unwrap();

    // Claims keep succeeding for at least three reaper intervals; health never recovers.
    let started = Instant::now();
    let mut i = 0;
    while started.elapsed() < 3 * interval || i < 3 {
        let id = enqueue_job(&db, &format!("ok-{i}"), EnqueueOptions::immediate()).await;
        wait_for(&db, id, TaskStatus::Done, Duration::from_secs(20)).await;
        assert!(degraded(&health.borrow()), "{:?}", *health.borrow());
        i += 1;
    }

    db.drop_constraint("queue_task_attempts", "reap_blocked")
        .await;
    tokio::time::timeout(
        Duration::from_secs(20),
        health.wait_for(|h| h.status == HealthStatus::Healthy),
    )
    .await
    .expect("health never recovered")
    .unwrap();
    wait_for(&db, stuck, TaskStatus::Queued, Duration::from_secs(2)).await;

    run.stop().await;
    db.cleanup().await;
}

/// A reap that stays blocked for the whole test: a lease that expired long ago, and a check
/// constraint that rejects the attempt row its reap writes.
async fn block_reaps(db: &TestDb) {
    let stuck = enqueue_job(db, "stuck", EnqueueOptions::immediate()).await;
    claim_elsewhere(db, "job").await;
    db.install(
        "ALTER TABLE queue_task_attempts ADD CONSTRAINT reap_blocked \
         CHECK (outcome IS DISTINCT FROM 'lease_expired') NOT VALID",
    )
    .await;
    db.expire_lease(stuck).await;
}

/// A claim takes `delay` and then `fail`s or succeeds, so the claim loop is busy while the
/// reaper runs its passes.
async fn slow_claims(db: &TestDb, delay: Duration, fail: bool) {
    let raise = if fail {
        "RAISE EXCEPTION 'claim_blocked';"
    } else {
        ""
    };
    db.install(&format!(
        "CREATE FUNCTION slow_claim() RETURNS trigger AS $$ BEGIN PERFORM pg_sleep({}); {raise} \
         RETURN NEW; END $$ LANGUAGE plpgsql; \
         CREATE TRIGGER slow_claim BEFORE UPDATE ON queue_tasks FOR EACH ROW \
         WHEN (OLD.status = 'queued' AND NEW.status = 'running') EXECUTE FUNCTION slow_claim();",
        delay.as_secs_f64()
    ))
    .await;
}

/// Shutdown drops a claim that is still running. Its tasks must be free for other workers at once,
/// although this process and its pool live on and nothing borrows the connection again.
#[tokio::test]
async fn a_claim_cut_off_by_shutdown_frees_its_tasks() {
    let db = TestDb::new().await;
    slow_claims(&db, ms(500), false).await;
    enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    // A pool of its own: the test's queries must not recycle the worker's connections.
    let pool = db.sized_pool(8);
    let scheduler = Scheduler::builder(pool.clone())
        .max_poll_interval(ms(50))
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);
    let free = "SELECT count(*) AS n FROM (SELECT FROM queue_tasks WHERE status = 'queued' \
                FOR UPDATE SKIP LOCKED) t";
    assert!(
        until(Duration::from_secs(10), async || db.scalar(free).await == 0).await,
        "the claim never started"
    );
    run.stop().await;
    assert!(
        until(Duration::from_secs(10), async || db.scalar(free).await == 1).await,
        "the claim's transaction outlived the scheduler"
    );
    pool.close();
    db.cleanup().await;
}

/// Each failed reap pass publishes and counts once, eagerly, while the claim loop is held in a
/// deliberately slow claim. The test counts failed passes independently in PostgreSQL (a
/// non-transactional sequence advanced by the BEFORE INSERT trigger that runs before the failing
/// `reap_blocked` CHECK constraint, so the rolled-back insert still counts) and checks that
/// health's streak equals the passes observed when that slow claim's task completes.
#[tokio::test]
async fn every_failed_reap_pass_counts_once() {
    let db = TestDb::new().await;
    block_reaps(&db).await;
    slow_claims(&db, ms(500), false).await;
    // Independent count of failed reap passes: every attempt insert for `lease_expired` runs
    // this BEFORE trigger, which advances a sequence. Sequence increments are not transactional,
    // so they survive the statement rolling back on the `reap_blocked` CHECK rejection.
    db.install(
        "CREATE SEQUENCE failed_reap_passes; \
         CREATE FUNCTION count_failed_reap() RETURNS trigger AS $$ \
         BEGIN PERFORM nextval('failed_reap_passes'); RETURN NEW; END $$ LANGUAGE plpgsql; \
         CREATE TRIGGER count_failed_reap BEFORE INSERT ON queue_task_attempts \
         FOR EACH ROW WHEN (NEW.outcome IS NOT DISTINCT FROM 'lease_expired') \
         EXECUTE FUNCTION count_failed_reap();",
    )
    .await;
    let slow = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .reaper_interval(ms(20)) // some 25 failed passes during the 0.5 s claim
        .max_poll_interval(Duration::from_secs(60))
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let mut health = scheduler.health();
    let run = start(scheduler);

    // Independent boundary: the slow 500 ms claim has finished and its task has completed (about
    // 25 failed reap passes at 20 ms). Then freeze the reaper where it cannot reach the failing
    // insert: an ACCESS EXCLUSIVE lock on queue_tasks waits for any statement already running
    // and blocks the next reap before its CTE touches the table, so the sequence stops moving.
    // Any pass that already failed has incremented it; once its record reaches health, the
    // snapshot below is read once.
    wait_for(&db, slow, TaskStatus::Done, Duration::from_secs(10)).await;
    let mut lock = db.lock_table("queue_tasks").await;
    #[derive(diesel::QueryableByName)]
    struct SequenceValue {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let mut conn = db.pool.get().await.unwrap();
    let observed = diesel::sql_query("SELECT last_value AS n FROM failed_reap_passes")
        .get_result::<SequenceValue>(&mut conn)
        .await
        .unwrap()
        .n;
    let last = tokio::time::timeout(
        Duration::from_secs(10),
        health.wait_for(|h| h.consecutive_failures >= observed as u64),
    )
    .await
    .expect("health never caught up with the counted reap failures")
    .unwrap()
    .clone();
    assert_eq!(last.status, HealthStatus::Degraded, "{last:?}");
    assert!(
        last.last_error
            .as_deref()
            .unwrap_or_default()
            .contains("reap_blocked"),
        "{last:?}"
    );
    assert!(
        observed >= 5,
        "too few failed reap passes ({observed}) for the 0.5 s claim"
    );
    assert_eq!(
        last.consecutive_failures, observed as u64,
        "failed reap passes were collapsed or overcounted: {last:?}, observed {observed}"
    );

    lock.batch_execute("COMMIT").await.unwrap();
    run.stop().await;
    db.cleanup().await;
}

/// A claim failure and a reap failure that are reported together count as two, not one.
#[tokio::test]
async fn simultaneous_claim_and_reap_failures_count_separately() {
    let db = TestDb::new().await;
    block_reaps(&db).await;
    slow_claims(&db, ms(300), true).await;
    enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let scheduler = Scheduler::builder(db.pool.clone())
        // One reap pass, at once, while the claim runs; then nothing is due for an hour.
        .reaper_interval(Duration::from_secs(3600))
        .max_poll_interval(Duration::from_secs(3600))
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let mut health = scheduler.health();
    let run = start(scheduler);

    // The reap and the claim may report separately; wait for both to be counted. Nothing else
    // is due for an hour, so the count stops at exactly two.
    let degraded = tokio::time::timeout(
        Duration::from_secs(10),
        health.wait_for(|h| h.status == HealthStatus::Degraded && h.consecutive_failures >= 2),
    )
    .await
    .expect("health never counted both failures")
    .unwrap()
    .clone();
    assert_eq!(degraded.consecutive_failures, 2, "{degraded:?}");
    assert!(
        degraded
            .last_error
            .as_deref()
            .unwrap()
            .contains("claim_blocked"),
        "{degraded:?}"
    );

    run.stop().await;
    db.cleanup().await;
}

/// Retention stuck behind a lock fails each pass at `stall_timeout`: every failure is counted,
/// and claims, reaping and health carry on.
#[tokio::test]
async fn a_stalled_retention_is_counted_and_leaves_health_alone() {
    let counters = Counters::default();
    let _recorder = metrics::set_default_local_recorder(&counters);
    let db = TestDb::new().await;
    let expired = enqueue_job(&db, "expired", EnqueueOptions::immediate()).await;
    claim_elsewhere(&db, "job").await;
    let mut lock = db.lock_table("queue_outbox").await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .stall_timeout(ms(200))
        .reaper_interval(ms(40))
        .crash_retry_delay(Duration::from_secs(3600)) // keep the reaped task queued
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let mut health = scheduler.health();
    let run = start(scheduler);

    let ok = enqueue_job(&db, "ok", EnqueueOptions::immediate()).await;
    wait_for(&db, ok, TaskStatus::Done, Duration::from_secs(20)).await;
    tokio::time::timeout(
        Duration::from_secs(20),
        health.wait_for(|h| h.status == HealthStatus::Healthy),
    )
    .await
    .expect("health never became healthy")
    .unwrap();
    health.borrow_and_update();
    let cleanup_failures = "pg_task_scheduler_cleanup_failures_total";
    let before = counters.get(cleanup_failures);

    db.expire_lease(expired).await;
    assert!(
        until(Duration::from_secs(10), async || counters
            .get(cleanup_failures)
            >= before + 2)
        .await,
        "retention failures not counted: {before} -> {}",
        counters.get(cleanup_failures)
    );
    wait_for(&db, expired, TaskStatus::Queued, Duration::from_secs(20)).await;
    let id = enqueue_job(&db, "again", EnqueueOptions::immediate()).await;
    wait_for(&db, id, TaskStatus::Done, Duration::from_secs(20)).await;
    assert!(!health.has_changed().unwrap(), "{:?}", *health.borrow());
    assert_eq!(health.borrow().status, HealthStatus::Healthy);

    lock.batch_execute("COMMIT").await.unwrap();
    run.stop().await;
    db.cleanup().await;
}

/// A retention pass that cannot get a connection is counted like any other retention failure
/// and leaves health alone. The pool refuses only the retention task, found as the one whose
/// backend waits on the outbox lock.
#[tokio::test]
async fn a_retention_without_a_connection_is_counted_and_leaves_health_alone() {
    let counters = Counters::default();
    let _recorder = metrics::set_default_local_recorder(&counters);
    let db = TestDb::new().await;
    let log = LentLog::default();
    let deny = Arc::new(Mutex::new(None));
    let mut lock = db.lock_table("queue_outbox").await;
    let holder = common::backend_pid(&mut lock).await;
    let scheduler = Scheduler::builder(PidPool {
        inner: db.pool.clone(),
        log: log.clone(),
        deny: deny.clone(),
    })
    .reaper_interval(ms(40))
    .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
    .unwrap()
    .build()
    .unwrap();
    let mut health = scheduler.health();
    let run = start(scheduler);

    // Retention's backend waits on the lock; the log says which task borrowed that backend.
    let mut retention = None;
    assert!(
        until(Duration::from_secs(10), async || {
            let blocked = db
                .scalar(&format!(
                    "SELECT coalesce(max(pid), 0)::bigint AS n FROM pg_stat_activity \
                     WHERE wait_event_type = 'Lock' AND {holder} = ANY(pg_blocking_pids(pid))"
                ))
                .await;
            let log = log.lock().unwrap();
            retention = log
                .iter()
                .rev()
                .find(|(_, pid)| pid.is_some_and(|p| i64::from(p) == blocked))
                .map(|(task, _)| *task);
            retention.is_some()
        })
        .await,
        "retention never blocked on the outbox lock"
    );
    *deny.lock().unwrap() = retention;
    lock.batch_execute("COMMIT").await.unwrap();

    let ok = enqueue_job(&db, "ok", EnqueueOptions::immediate()).await;
    wait_for(&db, ok, TaskStatus::Done, Duration::from_secs(20)).await;
    tokio::time::timeout(
        Duration::from_secs(20),
        health.wait_for(|h| h.status == HealthStatus::Healthy),
    )
    .await
    .expect("health never became healthy")
    .unwrap();
    health.borrow_and_update();
    let cleanup_failures = "pg_task_scheduler_cleanup_failures_total";
    let before = counters.get(cleanup_failures);
    assert!(
        until(Duration::from_secs(10), async || counters
            .get(cleanup_failures)
            >= before + 3)
        .await,
        "acquire failures not counted: {before} -> {}",
        counters.get(cleanup_failures)
    );
    assert!(!health.has_changed().unwrap(), "{:?}", *health.borrow());
    assert_eq!(health.borrow().status, HealthStatus::Healthy);

    run.stop().await;
    db.cleanup().await;
}

/// Counter totals by metric name. A local recorder sees every task here: `#[tokio::test]`
/// runs them all on the test thread.
#[derive(Clone, Default)]
struct Counters(Arc<Mutex<HashMap<String, u64>>>);

impl Counters {
    fn get(&self, name: &str) -> u64 {
        self.0.lock().unwrap().get(name).copied().unwrap_or(0)
    }
}

struct NamedCounter(Counters, String);

impl metrics::CounterFn for NamedCounter {
    fn increment(&self, value: u64) {
        *self.0.0.lock().unwrap().entry(self.1.clone()).or_default() += value;
    }
    fn absolute(&self, _value: u64) {}
}

impl metrics::Recorder for Counters {
    fn describe_counter(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_gauge(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_histogram(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        metrics::Counter::from_arc(Arc::new(NamedCounter(self.clone(), key.name().to_owned())))
    }
    fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::noop()
    }
    fn register_histogram(
        &self,
        _: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

/// A DB-contained handler completes the task and is still running when a heartbeat
/// matches no row. The task is done by this lease, so it counts as done, not as a lost lease.
#[tokio::test]
async fn db_contained_completion_before_handler_returns_counts_as_done() {
    let counters = Counters::default();
    let _recorder = metrics::set_default_local_recorder(&counters);
    let db = TestDb::new().await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let pool = db.pool.clone();
    let scheduler = Scheduler::builder(db.pool.clone())
        .lease_duration(ms(600))
        .heartbeat_interval(ms(200))
        .register_task::<Job, _, _>(move |ctx, _args| {
            let pool = pool.clone();
            async move {
                let mut conn = pool
                    .get()
                    .await
                    .map_err(|e| TaskError::retry(e.to_string()))?;
                conn.transaction::<_, SchedulerError, _>(async |c| {
                    store::lock_owned(c, &ctx.lease).await?;
                    // The heartbeat at 200 ms waits on this row lock, then matches no row.
                    tokio::time::sleep(ms(300)).await;
                    store::complete(c, &ctx.lease).await
                })
                .await
                .map_err(|e| TaskError::retry(e.to_string()))?;
                // Never return: the lease keeper ends this dispatch.
                std::future::pending().await
            }
        })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);

    wait_for(&db, id, TaskStatus::Done, Duration::from_secs(3)).await;
    let (done, lost) = (
        "pg_task_scheduler_tasks_done_total",
        "pg_task_scheduler_leases_lost_total",
    );
    let start = Instant::now();
    while counters.get(done) + counters.get(lost) == 0 {
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "dispatch never ended"
        );
        tokio::time::sleep(ms(20)).await;
    }
    assert_eq!((counters.get(done), counters.get(lost)), (1, 0));

    run.stop().await;
    db.cleanup().await;
}

#[tokio::test]
async fn healthy_task_in_a_batch_with_a_bad_payload_runs() {
    let db = TestDb::new().await;
    let bad = TaskId(
        db.scalar(
            "WITH t AS (INSERT INTO queue_tasks (task_key, task_name) \
             VALUES ('bad', 'job') RETURNING id), p AS (\
             INSERT INTO queue_task_payloads (task_id, payload) \
             SELECT id, '{\"x\":1e500}'::jsonb FROM t) SELECT id AS n FROM t",
        )
        .await,
    );
    let good = TaskId(
        db.scalar(
            "WITH t AS (INSERT INTO queue_tasks (task_key, task_name) \
             VALUES ('good', 'job') RETURNING id), p AS (\
             INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t) \
             SELECT id AS n FROM t",
        )
        .await,
    );
    let scheduler = Scheduler::builder(db.pool.clone())
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let health = scheduler.health();
    let run = start(scheduler);

    // The bad task is dead-lettered on its own task, after the dispatch.
    for (id, status) in [(good, "done"), (bad, "dead")] {
        let settled = until(Duration::from_secs(20), async || {
            db.scalar(&format!(
                "SELECT count(*) AS n FROM queue_tasks WHERE id = {} AND status = '{status}'",
                id.0
            ))
            .await
                == 1
        })
        .await;
        if !settled {
            let seen = health.borrow().clone();
            let pool = db.pool.status();
            panic!(
                "task {} is not {status} (good {}, bad {})\nhealth: {seen:?}\npool: {pool:?}\n{}",
                id.0,
                good.0,
                bad.0,
                diagnose(&db).await
            );
        }
    }

    run.stop().await;
    db.cleanup().await;
}

/// Every task and attempt in the schema and every session of this database that is not idle: what a
/// task that never settled was waiting for. Other databases' queries are not ours to print. On a connection of its own and within 5 s, so neither a full
/// pool nor a blocked read hides the failure it describes; a refused connection is an answer too.
async fn diagnose(db: &TestDb) -> String {
    let read = async {
        let mut conn = AsyncPgConnection::establish(&common::database_url())
            .await
            .map_err(|e| format!("could not connect: {e}"))?;
        diesel::sql_query(format!(
            "SELECT concat_ws(E'\\n', \
             (SELECT string_agg('task ' || to_jsonb(t)::text, E'\\n' ORDER BY id) \
                FROM \"{0}\".queue_tasks t), \
             (SELECT string_agg('attempt ' || to_jsonb(a)::text, E'\\n' ORDER BY task_id, lock_token) \
                FROM \"{0}\".queue_task_attempts a), \
             (SELECT format('sessions %s of %s', count(*), current_setting('max_connections')) \
                FROM pg_stat_activity), \
             (SELECT string_agg(format('pid=%s state=%s wait=%s/%s blocked_by=%s query=%s', pid, \
                    state, wait_event_type, wait_event, pg_blocking_pids(pid), left(query, 100)), E'\\n') \
                FROM pg_stat_activity WHERE state <> 'idle' AND pid <> pg_backend_pid() \
                  AND datname = current_database())) AS line",
            db.schema
        ))
        .get_result::<Line>(&mut conn)
        .await
        .map(|row| row.line)
        .map_err(|e| format!("could not read: {e}"))
    };
    match tokio::time::timeout(Duration::from_secs(5), read).await {
        Ok(Ok(text) | Err(text)) => text,
        Err(_) => "diagnosis timed out after 5 s".to_owned(),
    }
}

#[tokio::test]
async fn handler_does_not_start_when_the_claim_arrives_after_its_lease() {
    let db = TestDb::new().await;
    // The claim's response is delayed past the lease, after the row is leased.
    db.pool
        .get()
        .await
        .unwrap()
        .batch_execute(
            "CREATE FUNCTION slow_claim() RETURNS trigger AS $$ BEGIN PERFORM pg_sleep(0.3); RETURN NEW; END $$ LANGUAGE plpgsql;
             CREATE TRIGGER slow_claim AFTER UPDATE ON queue_tasks FOR EACH ROW WHEN (NEW.status = 'running') EXECUTE FUNCTION slow_claim();",
        )
        .await
        .unwrap();
    enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = started.clone();
    let scheduler = Scheduler::builder(db.pool.clone())
        .lease_duration(ms(90))
        .heartbeat_interval(ms(30))
        .register_task::<Job, _, _>(move |_ctx, _args| {
            let flag = flag.clone();
            async move {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
        })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);
    tokio::time::sleep(Duration::from_secs(1)).await;
    run.stop().await;

    assert!(!std::sync::atomic::AtomicBool::load(
        &started,
        std::sync::atomic::Ordering::SeqCst
    ));
    db.cleanup().await;
}

#[tokio::test]
async fn slow_dead_letter_does_not_delay_a_healthy_claim() {
    let db = TestDb::new().await;
    // The dead-letter sleeps 250 ms and the healthy lease is 2 s, so a healthy claim finishes
    // well inside its lease while the poisoned row's dead-letter is slow.
    db.pool
        .get()
        .await
        .unwrap()
        .batch_execute(
            "CREATE FUNCTION slow_dead() RETURNS trigger AS $$ BEGIN PERFORM pg_sleep(0.25); RETURN NEW; END $$ LANGUAGE plpgsql;
             CREATE TRIGGER slow_dead BEFORE UPDATE ON queue_tasks FOR EACH ROW WHEN (NEW.status = 'dead') EXECUTE FUNCTION slow_dead();",
        )
        .await
        .unwrap();
    // Both queued before the worker starts, so one claim takes them together.
    db.scalar(
        "WITH t AS (INSERT INTO queue_tasks (task_key, task_name) \
         VALUES ('bad', 'job') RETURNING id), p AS (\
         INSERT INTO queue_task_payloads (task_id, payload) \
         SELECT id, '{\"x\":1e500}'::jsonb FROM t) SELECT id AS n FROM t",
    )
    .await;
    let good = enqueue_job(&db, "good", EnqueueOptions::immediate()).await;
    let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = started.clone();
    let scheduler = Scheduler::builder(db.pool.clone())
        // Long enough that a loaded runner does not expire the lease mid-dead-letter and exercise the reaper instead.
        .lease_duration(ms(2000))
        .heartbeat_interval(ms(30))
        .register_task::<Job, _, _>(move |_ctx, _args| {
            let flag = flag.clone();
            async move {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
        })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);

    wait_for(&db, good, TaskStatus::Done, Duration::from_secs(20)).await;
    assert!(std::sync::atomic::AtomicBool::load(
        &started,
        std::sync::atomic::Ordering::SeqCst
    ));
    run.stop().await;
    db.cleanup().await;
}

/// The reaper, retention, the registry and dead-lettering each hold a connection of their own:
/// all four stalled in the database must not fill a pool sized at the documented budget (the
/// queue limits + 6, or + 7 with `cron`) and starve the healthy task's claim.
#[tokio::test]
async fn stalled_background_work_leaves_room_for_healthy_work() {
    let db = TestDb::new().await;
    // The scheduler's own pool, at the documented budget for the enabled features: queue limit
    // 1 + 6, or + 7 with `cron`, whose materializer holds one more. The test reads through
    // `db.pool`, so it never waits behind the scheduler.
    let pool = db.sized_pool(if cfg!(feature = "cron") { 8 } else { 7 });
    // Held outside the pool: every move to `dead` waits on the advisory lock (dead-lettering
    // and the reaper), retention's outbox cleanup on `queue_outbox`, and the registry refresh
    // on `queue_worker_task_names`.
    let mut lock = AsyncPgConnection::establish(&common::database_url())
        .await
        .unwrap();
    lock.batch_execute(&format!(
        "SELECT pg_advisory_lock(4949); BEGIN; \
         LOCK TABLE \"{s}\".queue_outbox, \"{s}\".queue_worker_task_names IN ACCESS EXCLUSIVE MODE",
        s = db.schema
    ))
    .await
    .unwrap();
    // A task whose only attempt was lost and whose lease has expired: the reaper's move to
    // `dead` is the recovery stall. Set up before the trigger and the worker exist.
    let stale = enqueue_job(
        &db,
        "stale",
        EnqueueOptions::immediate().max_attempts(MaxAttempts::try_from(1).unwrap()),
    )
    .await;
    claim_elsewhere(&db, "job").await;
    db.expire_lease(stale).await;
    // Poisoned rows due first, so the claims reach them before the healthy task.
    db.install(
        "CREATE FUNCTION stall_dead() RETURNS trigger AS $$ BEGIN PERFORM pg_advisory_lock(4949); PERFORM pg_advisory_unlock(4949); RETURN NEW; END $$ LANGUAGE plpgsql;
         CREATE TRIGGER stall_dead BEFORE UPDATE ON queue_tasks FOR EACH ROW WHEN (NEW.status = 'dead') EXECUTE FUNCTION stall_dead();
         WITH t AS (INSERT INTO queue_tasks (task_key, task_name, max_attempts, due_at)
         SELECT 'bad' || i, 'job', 1, now() - interval '1 minute' FROM generate_series(1, 5) AS i RETURNING id)
         INSERT INTO queue_task_payloads (task_id, payload)
         SELECT id, '{\"x\":1e500}'::jsonb FROM t;",
    )
    .await;
    let good = enqueue_job(&db, "good", EnqueueOptions::immediate()).await;
    let scheduler = Scheduler::builder(pool.clone())
        .queue("default", n(1))
        .unwrap()
        .max_poll_interval(ms(35))
        // A 20 s lease leaves a 10 s margin beyond the observation window below, so no lease
        // expires inside it and the reaper never joins the advisory waiters with poisoned rows.
        // The lease cannot be much longer: after it, those the quarantine had no room for are
        // recovered only when the reaper sees their expired lease.
        .lease_duration(Duration::from_secs(20))
        .heartbeat_interval(ms(150))
        .reaper_interval(ms(200))
        .registry_interval(ms(200))
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let window = Instant::now();
    let observed = Duration::from_secs(10);
    let run = start(scheduler);

    // Each stall is real before anything is checked: its statement waits on its lock. The
    // relations resolve in this test's schema through `db.pool`'s search_path. Dead-lettering
    // and the reaper wait on the same advisory lock, so both are present at two waiters.
    let advisory_waiters = "SELECT count(*) AS n FROM pg_locks WHERE locktype = 'advisory' AND objid = 4949 AND NOT granted";
    for (what, waiters, count) in [
        ("dead-lettering and the reaper", advisory_waiters, 2),
        (
            "retention",
            "SELECT count(*) AS n FROM pg_locks WHERE relation = 'queue_outbox'::regclass AND NOT granted",
            1,
        ),
        (
            "the registry refresh",
            "SELECT count(*) AS n FROM pg_locks WHERE relation = 'queue_worker_task_names'::regclass AND NOT granted",
            1,
        ),
    ] {
        while db.scalar(waiters).await < count {
            assert!(window.elapsed() < observed, "{what} never stalled");
            tokio::time::sleep(ms(20)).await;
        }
    }
    wait_for(
        &db,
        good,
        TaskStatus::Done,
        observed.saturating_sub(window.elapsed()),
    )
    .await;
    // Dead-lettering and the reaper: no further session joins them.
    assert_eq!(
        db.scalar(advisory_waiters).await,
        2,
        "sessions waiting to dead-letter"
    );

    lock.batch_execute("COMMIT; SELECT pg_advisory_unlock(4949)")
        .await
        .unwrap();
    let started = Instant::now();
    while db
        .scalar("SELECT count(*) AS n FROM queue_tasks WHERE status = 'dead'")
        .await
        < 6
    {
        assert!(
            started.elapsed() < Duration::from_secs(25),
            "the stale and poisoned rows not dead after the locks were released"
        );
        tokio::time::sleep(ms(20)).await;
    }

    run.stop().await;
    pool.close();
    db.cleanup().await;
}

/// A held lock on the schedule table stalls only the materializer: claims never wait on it.
#[cfg(feature = "cron")]
#[tokio::test]
async fn an_ordinary_task_runs_while_the_schedule_table_is_locked() {
    let db = TestDb::new().await;
    let mut lock = db.lock_table("scheduler_jobs").await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);

    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    wait_for(&db, id, TaskStatus::Done, Duration::from_secs(20)).await;

    lock.batch_execute("COMMIT").await.unwrap();
    run.stop().await;
    db.cleanup().await;
}

/// Under a host `statement_timeout` stricter than the materializer's 30 s, the same lock fails
/// each run at once: health turns degraded with the materializer's error, while claims run.
#[cfg(feature = "cron")]
#[tokio::test]
async fn a_stalled_materializer_degrades_health_while_claims_run() {
    let db = TestDb::new().await;
    let pool = db.pool_with_options(16, "-c statement_timeout=200");
    let mut lock = db.lock_table("scheduler_jobs").await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let scheduler = Scheduler::builder(pool.clone())
        // No claim cycle is due for 10 s once the task is done, so health must update
        // without waiting for one.
        .max_poll_interval(Duration::from_secs(10))
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let mut health = scheduler.health();
    let run = start(scheduler);

    wait_for(&db, id, TaskStatus::Done, Duration::from_secs(20)).await;
    let degraded = tokio::time::timeout(
        Duration::from_secs(20),
        health.wait_for(|h| h.status == HealthStatus::Degraded),
    )
    .await
    .expect("health never degraded")
    .unwrap()
    .clone();
    let error = degraded.last_error.unwrap();
    assert!(error.contains("statement timeout"), "{error}");

    lock.batch_execute("COMMIT").await.unwrap();
    run.stop().await;
    pool.close();
    db.cleanup().await;
}

/// Poll `cond` every few ms until it holds; `false` if it does not within `limit`.
async fn until(limit: Duration, mut cond: impl AsyncFnMut() -> bool) -> bool {
    tokio::time::timeout(limit, async {
        while !cond().await {
            tokio::time::sleep(ms(5)).await;
        }
    })
    .await
    .is_ok()
}

/// Whether `query` is a finalizer's first read, `BOUND` in `src/store/transitions.rs`: no claim,
/// heartbeat or reap statement contains both markers. A backend's PID alone does not say it: a
/// finalizer that missed its deadline drops its connection unread, and a later claim or reaper
/// may borrow the same backend.
fn is_finalizer_read(query: &str) -> bool {
    query.contains("set_config(name") && query.contains("WHERE id = $1 AND lock_token = $2")
}

#[test]
fn only_the_bound_read_is_a_finalizer_read() {
    assert!(is_finalizer_read(
        "SELECT set_config(name, CASE WHEN current_setting(name)::interval > interval '0' THEN \
         b.ms END, true) FROM (SELECT 1 AS ms FROM queue_tasks WHERE id = $1 AND lock_token = $2 \
         AND locked_until > clock_timestamp()) b, unnest(ARRAY['lock_timeout']) AS name"
    ));
    assert!(!is_finalizer_read(
        "UPDATE queue_tasks SET status = 'running', locked_by = $1 WHERE id IN (SELECT id FROM \
         queue_tasks WHERE status = 'queued' FOR UPDATE SKIP LOCKED LIMIT $2) RETURNING id"
    ));
    assert!(!is_finalizer_read(
        "UPDATE queue_tasks SET status = 'queued', locked_by = NULL WHERE status = 'running' \
         AND locked_until < clock_timestamp() RETURNING id"
    ));
    assert!(!is_finalizer_read(""));
}

/// Whether backend `pid` waits on a lock that backend `holder` holds, in its finalizer's first
/// read (see [`is_finalizer_read`]).
async fn is_blocked(db: &TestDb, pid: i32, holder: i32) -> bool {
    let mut conn = db.pool.get().await.unwrap();
    diesel::sql_query(format!(
        "SELECT query AS line FROM pg_stat_activity WHERE pid = {pid} \
         AND wait_event_type = 'Lock' AND {holder} = ANY(pg_blocking_pids(pid))"
    ))
    .get_results::<Line>(&mut conn)
    .await
    .unwrap()
    .iter()
    .any(|row| is_finalizer_read(&row.line))
}

#[derive(diesel::QueryableByName)]
struct Line {
    #[diesel(sql_type = diesel::sql_types::Text)]
    line: String,
}

/// `pg_stat_activity` rows of backends `pids`, and of any backend waiting on `holder`: what a
/// failed observation prints.
async fn activity(db: &TestDb, pids: &[i32], holder: i32) -> String {
    let list = pids
        .iter()
        .map(i32::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let mut conn = db.pool.get().await.unwrap();
    diesel::sql_query(format!(
        "SELECT coalesce(string_agg(format('pid=%s state=%s wait=%s blocked_by=%s query=%s', \
         pid, state, wait_event_type, pg_blocking_pids(pid), left(query, 100)), E'\\n'), '') AS line \
         FROM pg_stat_activity WHERE pid = ANY(ARRAY[{list}]::int[]) \
         OR {holder} = ANY(pg_blocking_pids(pid))"
    ))
    .get_result::<Line>(&mut conn)
    .await
    .unwrap()
    .line
}

/// Every connection a [`PidPool`] lent: the asking task and the backend PID. A handler adds
/// `(its task, None)` as it returns, so what its task asks for after that is the finalizer's.
type LentLog = Arc<Mutex<Vec<(tokio::task::Id, Option<i32>)>>>;

/// A pool that logs the backend PID of every connection it lends, and the task that asked.
#[derive(Clone)]
struct PidPool {
    inner: Pool<AsyncPgConnection>,
    log: LentLog,
    /// The task whose acquires fail, as an exhausted pool would fail them.
    deny: Arc<Mutex<Option<tokio::task::Id>>>,
}

impl pg_task_scheduler::SchedulerPool for PidPool {
    type Conn = <Pool<AsyncPgConnection> as pg_task_scheduler::SchedulerPool>::Conn;

    async fn acquire(&self) -> Result<Self::Conn, pg_task_scheduler::PoolError> {
        if *self.deny.lock().unwrap() == Some(tokio::task::id()) {
            return Err("no connection for this task".into());
        }
        let mut conn = pg_task_scheduler::SchedulerPool::acquire(&self.inner).await?;
        let pid = common::backend_pid(&mut conn).await;
        self.log
            .lock()
            .unwrap()
            .push((tokio::task::id(), Some(pid)));
        Ok(conn)
    }
}

/// The backend PID of the connection the handler's own task asked for after it returned: the
/// finalizer's. `None` until it has asked.
fn finalizer_pid(log: &LentLog) -> Option<i32> {
    let log = log.lock().unwrap();
    let returned = log.iter().position(|(_, pid)| pid.is_none())?;
    let task = log[returned].0;
    log[returned..]
        .iter()
        .find(|(t, pid)| *t == task && pid.is_some())
        .and_then(|(_, pid)| *pid)
}

/// The reviewer's case: a table lock taken while a handler runs blocks its finalizer's first
/// read. That wait ends with the lease, not when the lock is released, so no session of the
/// worker holds a lock wait past it; the reaper then recovers the task.
#[tokio::test]
async fn a_finalizer_blocked_by_a_table_lock_ends_within_its_lease() {
    let db = TestDb::new().await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let log = LentLog::default();
    let (release, ready) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let scheduler = Scheduler::builder(PidPool {
        inner: db.pool.clone(),
        log: log.clone(),
        deny: Arc::default(),
    })
    .lease_duration(ms(1000))
    .heartbeat_interval(ms(300))
    .stall_timeout(ms(500))
    // The reaper (3 s) and the claim cycle may add lock waits of their own; the observation
    // below names the finalizer's backend, so they cannot pass or fail it.
    .max_poll_interval(Duration::from_secs(30))
    .reaper_interval(Duration::from_secs(3))
    .register_task::<Job, _, _>({
        let (release, ready, log) = (release.clone(), ready.clone(), log.clone());
        move |_ctx, _args| {
            let (release, ready, log) = (release.clone(), ready.clone(), log.clone());
            async move {
                ready.notify_one();
                release.notified().await;
                log.lock().unwrap().push((tokio::task::id(), None));
                Ok(())
            }
        }
    })
    .unwrap()
    .build()
    .unwrap();
    let run = start(scheduler);
    // The handler is running and parked on `release`, not merely claimed.
    tokio::time::timeout(Duration::from_secs(20), ready.notified())
        .await
        .expect("the handler never started");

    let mut a = db.lock_table("queue_tasks").await;
    let a_pid = common::backend_pid(&mut a).await;
    let locked = Instant::now();
    release.notify_one();

    let watch = async {
        let mut finalizer = 0;
        if !until(Duration::from_secs(3), async || {
            finalizer = finalizer_pid(&log).unwrap_or(0);
            finalizer != 0
        })
        .await
        {
            return Err("the finalizer never asked for a connection".to_owned());
        }
        // The finalizer's own backend waits on the lock: its first read.
        if !until(Duration::from_secs(2), async || {
            is_blocked(&db, finalizer, a_pid).await
        })
        .await
        {
            return Err(format!("backend {finalizer} never waited on the lock"));
        }
        // Its transaction ends by the lease's end (1 s), with the lock still held and with
        // margin for scheduling.
        if !until(ms(2500), async || !is_blocked(&db, finalizer, a_pid).await).await {
            return Err(format!(
                "backend {finalizer} still waits {:?} after the lock was taken",
                locked.elapsed()
            ));
        }
        a.batch_execute("COMMIT").await.unwrap();
        // The attempt closes only through the reaper.
        if !until(Duration::from_secs(10), async || {
            outcomes(&db, id).await == [Some("lease_expired")]
        })
        .await
        {
            return Err(format!(
                "the reaper never recovered the task: {:?}",
                outcomes(&db, id).await
            ));
        }
        Ok(())
    };
    let failure = match tokio::time::timeout(Duration::from_secs(20), watch).await {
        Ok(Ok(())) => None,
        Ok(Err(message)) => Some(message),
        Err(_) => Some("the observation timed out".to_owned()),
    };
    if let Some(message) = failure {
        let mut pids: Vec<i32> = log.lock().unwrap().iter().filter_map(|e| e.1).collect();
        pids.push(a_pid);
        let diagnostics = tokio::time::timeout(Duration::from_secs(2), activity(&db, &pids, a_pid))
            .await
            .unwrap_or_else(|_| "diagnostics unavailable".to_owned());
        panic!("{message}\n{diagnostics}");
    }
    // A second run of the handler (the requeued task) must not hold the shutdown.
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(10), run.stop())
        .await
        .expect("the scheduler did not stop");
    db.cleanup().await;
}

/// A finalizer that cannot get a connection before its lease ends issues no SQL afterwards. The
/// database's lease is pushed out, so a late `complete` would succeed: the attempt must stay
/// open until the lease is expired by hand, and then close only as `lease_expired`.
#[tokio::test]
async fn a_finish_after_its_deadline_issues_no_sql() {
    let db = TestDb::new().await;
    let id = enqueue_job(&db, "k", EnqueueOptions::immediate()).await;
    let pool = db.sized_pool(4);
    // Every connection exists, so a later acquire waits only for a free one.
    drop((
        pool.get().await.unwrap(),
        pool.get().await.unwrap(),
        pool.get().await.unwrap(),
        pool.get().await.unwrap(),
    ));
    let release = Arc::new(Notify::new());
    let returned = Arc::new(AtomicBool::new(false));
    let scheduler = Scheduler::builder(pool.clone())
        .lease_duration(ms(3000))
        .heartbeat_interval(ms(1000))
        // The database's lease is extended below, so no reaper pass may act before it is done.
        .reaper_interval(ms(200))
        .register_task::<Job, _, _>({
            let (release, returned) = (release.clone(), returned.clone());
            move |_ctx, _args| {
                let (release, returned) = (release.clone(), returned.clone());
                async move {
                    release.notified().await;
                    returned.store(true, Ordering::SeqCst);
                    Ok(())
                }
            }
        })
        .unwrap()
        .build()
        .unwrap();
    let run = start(scheduler);
    wait_for(&db, id, TaskStatus::Running, Duration::from_secs(20)).await;
    let running = Instant::now();

    // Hold every connection but the LISTEN session's, then let the handler return. A worker
    // statement still running gives its connection back when it ends, so count them: a pause
    // with none free does not mean none is coming. This ends before the first heartbeat, so
    // the local deadline stays at 3 s from the claim.
    let mut held = Vec::new();
    for _ in 0..3 {
        held.push(pool.get().await.unwrap());
    }
    // Only the database's lease is extended; the worker's local deadline stays at 3 s.
    db.scalar(&format!(
        "WITH t AS (UPDATE queue_tasks SET locked_until = clock_timestamp() + interval '1 hour' \
         WHERE id = {} RETURNING id) SELECT count(*) AS n FROM t",
        id.0
    ))
    .await;
    release.notify_one();
    // The deliberate elapsed time: the local deadline must pass. The probe queues for a
    // connection behind the finalizer and fails only if none is free for 4 s, so the pool was
    // exhausted from before the handler returned until past the deadline.
    let (probe, ()) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(4), pool.get()),
        tokio::time::sleep_until((running + ms(3500)).into())
    );
    assert!(probe.is_err(), "a connection was free");
    assert!(
        AtomicBool::load(&returned, Ordering::SeqCst),
        "the handler never returned"
    );
    drop(held);
    // Drain: the finalizer, late or not, has finished when the scheduler has stopped.
    tokio::time::timeout(Duration::from_secs(10), run.stop())
        .await
        .expect("the scheduler did not stop");
    assert_eq!(outcomes(&db, id).await, [None], "the attempt was closed");
    db.expire_lease(id).await;
    let mut conn = db.pool.get().await.unwrap();
    let reaped = store::reap_expired(&mut conn, NonZeroU32::MIN, ms(0))
        .await
        .unwrap();
    assert_eq!(reaped.requeued, 1);
    assert_eq!(outcomes(&db, id).await, [Some("lease_expired")]);
    pool.close();
    db.cleanup().await;
}
