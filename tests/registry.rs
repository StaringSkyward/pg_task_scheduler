mod common;

use std::num::NonZeroU32;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use chrono::DateTime;
use chrono::Datelike;
use chrono::Utc;
use common::TestDb;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use diesel_async::pooled_connection::deadpool::Pool;
use pg_task_scheduler::EnqueueOptions;
use pg_task_scheduler::HealthStatus;
use pg_task_scheduler::QueueName;
use pg_task_scheduler::Scheduler;
use pg_task_scheduler::SchedulerBuilder;
use pg_task_scheduler::Task;
use pg_task_scheduler::TaskId;
use pg_task_scheduler::TaskKey;
use pg_task_scheduler::TaskName;
use pg_task_scheduler::TaskStatus;
use pg_task_scheduler::WorkerId;
use pg_task_scheduler::enqueue;
use pg_task_scheduler::store::QueueSlots;
use pg_task_scheduler::store::WorkerQueueView;
use pg_task_scheduler::store::WorkerRegistration;
use pg_task_scheduler::store::WorkerStatus;
use pg_task_scheduler::store::WorkerView;
use pg_task_scheduler::store::{self};
use serde_json::json;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

struct Job;
impl Task for Job {
    const NAME: &'static str = "job";
    type Args = serde_json::Value;
}

struct Report;
impl Task for Report {
    const NAME: &'static str = "report";
    const QUEUE: &'static str = "bulk";
    type Args = serde_json::Value;
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn n(v: usize) -> NonZeroUsize {
    NonZeroUsize::new(v).unwrap()
}

fn q(name: &str) -> QueueName {
    QueueName::try_from(name).unwrap()
}

/// A worker serving `default`/2 and `bulk`/1, with a `report` handler and the given `job`.
fn worker<F, Fut>(db: &TestDb, job: F) -> SchedulerBuilder<Pool<AsyncPgConnection>>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    Scheduler::builder(db.pool.clone())
        .max_poll_interval(ms(50))
        .queue("default", n(2))
        .unwrap()
        .queue("bulk", n(1))
        .unwrap()
        .register_task::<Job, _, _>(move |_ctx, _a| {
            let run = job();
            async move {
                run.await;
                Ok(())
            }
        })
        .unwrap()
        .register_task::<Report, _, _>(|_ctx, _a| async { Ok(()) })
        .unwrap()
}

async fn add(db: &TestDb, key: &str) -> TaskId {
    let mut conn = db.pool.get().await.unwrap();
    enqueue::<Job>(
        &mut conn,
        TaskKey::try_from(key).unwrap(),
        json!({}),
        EnqueueOptions::immediate(),
    )
    .await
    .unwrap()
    .id()
}

async fn workers(db: &TestDb) -> Vec<WorkerView> {
    let mut conn = db.pool.get().await.unwrap();
    store::workers(&mut conn).await.unwrap()
}

/// Poll `store::workers` until `check` holds, for at most `within`.
async fn eventually(
    db: &TestDb,
    within: Duration,
    check: impl Fn(&[WorkerView]) -> bool,
) -> Vec<WorkerView> {
    let deadline = Instant::now() + within;
    loop {
        let rows = workers(db).await;
        if check(&rows) {
            return rows;
        }
        assert!(
            Instant::now() < deadline,
            "registry never matched: {rows:?}"
        );
        tokio::time::sleep(ms(20)).await;
    }
}

async fn done(db: &TestDb, id: TaskId) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut conn = db.pool.get().await.unwrap();
        let task = store::task(&mut conn, id).await.unwrap().unwrap();
        if task.state.status() == TaskStatus::Done {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "task {id:?} not done: {:?}",
            task.state
        );
        tokio::time::sleep(ms(20)).await;
    }
}

#[derive(diesel::QueryableByName)]
struct Now {
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    now: DateTime<Utc>,
}

async fn db_now(db: &TestDb) -> DateTime<Utc> {
    let mut conn = db.pool.get().await.unwrap();
    diesel::sql_query("SELECT now()")
        .get_result::<Now>(&mut conn)
        .await
        .unwrap()
        .now
}

fn queue(name: &str, limit: i64) -> WorkerQueueView {
    WorkerQueueView {
        name: q(name),
        limit,
        in_use: 0,
        paused: false,
        last_finished_at: None,
    }
}

#[tokio::test]
async fn worker_registers_queues_and_task_names() {
    let db = TestDb::new().await;
    let scheduler = worker(&db, || async {}).label("w1").build().unwrap();
    let id = scheduler.worker_id().clone();
    let cancel = CancellationToken::new();
    let handle = tokio::spawn(scheduler.run_until_shutdown(cancel.clone()));

    let rows = eventually(&db, Duration::from_secs(1), |rows| !rows.is_empty()).await;
    let w = &rows[0];
    assert_eq!(w.worker_id, id);
    assert_eq!(w.label.as_deref(), Some("w1"));
    assert!(
        matches!(w.status, WorkerStatus::Healthy | WorkerStatus::Starting),
        "{:?}",
        w.status
    );
    assert_eq!(w.queues, vec![queue("bulk", 1), queue("default", 2)]);
    let mut names: Vec<&str> = w.task_names.iter().map(TaskName::as_str).collect();
    names.sort_unstable();
    assert_eq!(names, ["job", "report"]);
    assert!(!w.lost);

    cancel.cancel();
    handle.await.unwrap();
    db.cleanup().await;
}

#[tokio::test]
async fn registry_reports_last_finished_and_paused() {
    let db = TestDb::new().await;
    let scheduler = worker(&db, || async {})
        .registry_interval(ms(200))
        .build()
        .unwrap();
    let cancel = CancellationToken::new();
    let handle = tokio::spawn(scheduler.run_until_shutdown(cancel.clone()));

    done(&db, add(&db, "a").await).await;
    let mut conn = db.pool.get().await.unwrap();
    store::pause_queue(&mut conn, &q("bulk"), &common::op(), &common::why())
        .await
        .unwrap();
    drop(conn);

    let rows = eventually(&db, Duration::from_secs(1), |rows| {
        rows.first()
            .is_some_and(|w| w.queues[1].last_finished_at.is_some() && w.queues[0].paused)
    })
    .await;
    let finished = rows[0].queues[1].last_finished_at.unwrap();
    let skew = (db_now(&db).await - finished).abs();
    assert!(
        skew < chrono::Duration::seconds(5),
        "{finished} is {skew} from now()"
    );
    assert!(!rows[0].queues[1].paused);
    assert_eq!(rows[0].queues[0].last_finished_at, None);

    cancel.cancel();
    handle.await.unwrap();
    db.cleanup().await;
}

#[tokio::test]
async fn worker_row_stopping_during_drain_then_removed() {
    let db = TestDb::new().await;
    let (started, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let (s, r) = (started.clone(), release.clone());
    let scheduler = worker(&db, move || {
        let (s, r) = (s.clone(), r.clone());
        async move {
            s.notify_one();
            r.notified().await; // ignores ctx.cancellation: the drain waits for it
        }
    })
    .build()
    .unwrap();
    let cancel = CancellationToken::new();
    let handle = tokio::spawn(scheduler.run_until_shutdown(cancel.clone()));
    add(&db, "a").await;
    tokio::time::timeout(Duration::from_secs(10), started.notified())
        .await
        .expect("handler should start");

    cancel.cancel();
    let rows = eventually(&db, Duration::from_secs(1), |rows| {
        rows.first()
            .is_some_and(|w| w.status == WorkerStatus::Stopping)
    })
    .await;
    assert_eq!(rows[0].queues[1].in_use, 1, "drain still running");

    release.notify_one();
    handle.await.unwrap();
    assert!(workers(&db).await.is_empty());
    db.cleanup().await;
}

/// The server gives up on a shutdown write that waits for a lock, as it does on every other
/// registry write. Nothing is left waiting on a connection that the pool would lend again, and the
/// row is left to expire.
#[tokio::test]
async fn a_blocked_delete_at_shutdown_ends_on_the_server() {
    let db = TestDb::new().await;
    // A pool of its own: the test's queries must not borrow the worker's connections.
    let pool = db.sized_pool(8);
    let scheduler = Scheduler::builder(pool.clone())
        .max_poll_interval(ms(50))
        .stall_timeout(ms(200))
        // A first write that a busy server holds up for 200 ms fails; try again soon.
        .registry_interval(ms(100))
        .register_task::<Job, _, _>(|_ctx, _a| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let cancel = CancellationToken::new();
    let handle = tokio::spawn(scheduler.run_until_shutdown(cancel.clone()));
    eventually(&db, Duration::from_secs(10), |rows| !rows.is_empty()).await;

    let mut holder = db.pool.get().await.unwrap();
    let pid = common::backend_pid(&mut holder).await;
    holder
        .batch_execute("BEGIN; SELECT 1 FROM queue_workers FOR UPDATE")
        .await
        .unwrap();
    cancel.cancel();
    handle.await.unwrap();

    let waiting = format!(
        "SELECT count(*) AS n FROM pg_stat_activity WHERE {pid} = ANY(pg_blocking_pids(pid))"
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while db.scalar(&waiting).await > 0 {
        assert!(
            Instant::now() < deadline,
            "a shutdown write outlived stall_timeout on the server"
        );
        tokio::time::sleep(ms(20)).await;
    }
    holder.batch_execute("COMMIT").await.unwrap();
    assert_eq!(workers(&db).await.len(), 1);
    pool.close();
    drop(holder);
    db.cleanup().await;
}

#[tokio::test]
async fn lost_and_pruned_workers() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let live = WorkerRegistration {
        worker_id: WorkerId::try_from("live").unwrap(),
        label: Some("z".into()),
        status: WorkerStatus::Healthy,
        last_error: None,
        queues: vec![QueueSlots {
            name: q("default"),
            limit: 4,
            in_use: 1,
            finished_ago: Some(Duration::from_secs(3)),
        }],
        task_names: vec![TaskName::try_from("job").unwrap()],
        lost_after: Duration::from_secs(45),
    };
    store::upsert_worker(&mut conn, &live).await.unwrap();
    diesel::sql_query(
        "WITH w AS (\
             INSERT INTO queue_workers (worker_id, last_seen_at, lost_after) \
             VALUES ('quiet', now() - interval '1 minute', now() - interval '1 second'), \
                    ('gone', now() - interval '25 hours', now() - interval '24 hours') \
             RETURNING worker_id\
         ) \
         INSERT INTO queue_worker_statuses (worker_id, status) \
         SELECT worker_id, CASE worker_id WHEN 'quiet' THEN 'healthy' ELSE 'stopping' END FROM w",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    diesel::sql_query(
        "INSERT INTO queue_worker_labels (worker_id, label) VALUES ('quiet', 'a'), ('gone', 'b')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    let rows = store::workers(&mut conn).await.unwrap();
    let seen: Vec<_> = rows
        .iter()
        .map(|w| (w.worker_id.as_str(), w.lost))
        .collect();
    assert_eq!(seen, [("live", false), ("quiet", true), ("gone", true)]);
    assert_eq!(rows[0].queues[0].in_use, 1);
    assert_eq!(rows[0].queues[0].limit, 4);
    assert!(rows[0].queues[0].last_finished_at.is_some());

    assert_eq!(store::prune_workers(&mut conn).await.unwrap(), 1);
    let left: Vec<_> = store::workers(&mut conn)
        .await
        .unwrap()
        .into_iter()
        .map(|w| w.worker_id)
        .collect();
    assert_eq!(
        left,
        [
            WorkerId::try_from("live").unwrap(),
            WorkerId::try_from("quiet").unwrap()
        ]
    );

    store::remove_worker(&mut conn, &live.worker_id)
        .await
        .unwrap();
    assert_eq!(store::workers(&mut conn).await.unwrap().len(), 1);
    drop(conn);
    db.cleanup().await;
}

#[tokio::test]
async fn registry_failure_does_not_stop_claiming() {
    let db = TestDb::new().await;
    let scheduler = worker(&db, || async {})
        .registry_interval(ms(50))
        .reaper_interval(ms(50))
        .build()
        .unwrap();
    let health = scheduler.health();
    let cancel = CancellationToken::new();
    let handle = tokio::spawn(scheduler.run_until_shutdown(cancel.clone()));
    eventually(&db, Duration::from_secs(1), |rows| !rows.is_empty()).await;

    let mut conn = db.pool.get().await.unwrap();
    diesel::sql_query("DROP TABLE queue_workers CASCADE")
        .execute(&mut conn)
        .await
        .unwrap();
    drop(conn);
    tokio::time::sleep(ms(200)).await; // several failed registry writes and prunes
    for key in ["a", "b", "c"] {
        done(&db, add(&db, key).await).await;
    }
    assert_eq!(health.borrow().status, HealthStatus::Healthy);

    cancel.cancel();
    handle.await.unwrap(); // the failed remove is logged, not returned
    db.cleanup().await;
}

fn registration(queues: &[&str], task_names: &[&str]) -> WorkerRegistration {
    WorkerRegistration {
        worker_id: WorkerId::generate(),
        label: None,
        status: WorkerStatus::Healthy,
        last_error: None,
        queues: queues
            .iter()
            .map(|n| QueueSlots {
                name: q(n),
                limit: 4,
                in_use: 0,
                finished_ago: None,
            })
            .collect(),
        task_names: task_names
            .iter()
            .map(|n| TaskName::try_from(*n).unwrap())
            .collect(),
        lost_after: Duration::from_secs(30),
    }
}

#[tokio::test]
async fn a_worker_without_a_status_is_rejected() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let err = diesel::sql_query(
        "INSERT INTO queue_workers (worker_id, lost_after) \
         VALUES ('w', statement_timestamp() + interval '1 minute')",
    )
    .execute(&mut conn)
    .await
    .unwrap_err();
    assert!(
        matches!(
            err,
            diesel::result::Error::DatabaseError(
                diesel::result::DatabaseErrorKind::ForeignKeyViolation,
                _
            )
        ),
        "got: {err:?}"
    );
    db.cleanup().await;
}

#[tokio::test]
async fn deleting_a_status_alone_is_rejected() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let reg = registration(&[], &[]);
    store::upsert_worker(&mut conn, &reg).await.unwrap();
    let err = diesel::sql_query("DELETE FROM queue_worker_statuses WHERE worker_id = $1")
        .bind::<diesel::sql_types::Text, _>(&reg.worker_id)
        .execute(&mut conn)
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            diesel::result::Error::DatabaseError(
                diesel::result::DatabaseErrorKind::ForeignKeyViolation,
                _
            )
        ),
        "got: {err:?}"
    );
    db.cleanup().await;
}

#[tokio::test]
async fn pruning_a_worker_removes_its_rows() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let mut reg = registration(&["a"], &["job"]);
    reg.label = Some("label".into());
    reg.last_error = Some("error".into());
    reg.queues[0].finished_ago = Some(Duration::from_secs(1));
    store::upsert_worker(&mut conn, &reg).await.unwrap();
    diesel::sql_query(
        "UPDATE queue_workers SET last_seen_at = now() - interval '25 hours' \
         WHERE worker_id = $1",
    )
    .bind::<diesel::sql_types::Text, _>(&reg.worker_id)
    .execute(&mut conn)
    .await
    .unwrap();

    assert_eq!(store::prune_workers(&mut conn).await.unwrap(), 1);
    assert_eq!(
        db.scalar(
            "SELECT (SELECT count(*) FROM queue_worker_statuses) \
                  + (SELECT count(*) FROM queue_worker_labels) \
                  + (SELECT count(*) FROM queue_worker_errors) \
                  + (SELECT count(*) FROM queue_worker_queues) \
                  + (SELECT count(*) FROM queue_worker_queue_finishes) AS n"
        )
        .await,
        0
    );
    db.cleanup().await;
}

#[tokio::test]
async fn upsert_clears_label_and_error_rows() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let mut reg = registration(&["a"], &["job"]);
    reg.label = Some("label".into());
    reg.last_error = Some("error".into());
    reg.queues[0].finished_ago = Some(Duration::from_secs(1));
    store::upsert_worker(&mut conn, &reg).await.unwrap();
    assert_eq!(
        db.scalar(
            "SELECT (SELECT count(*) FROM queue_worker_labels) \
                  + (SELECT count(*) FROM queue_worker_errors) \
                  + (SELECT count(*) FROM queue_worker_queue_finishes) AS n"
        )
        .await,
        3
    );

    reg.label = None;
    reg.last_error = None;
    reg.queues[0].finished_ago = None;
    store::upsert_worker(&mut conn, &reg).await.unwrap();
    assert_eq!(
        db.scalar(
            "SELECT (SELECT count(*) FROM queue_worker_labels) \
                  + (SELECT count(*) FROM queue_worker_errors) \
                  + (SELECT count(*) FROM queue_worker_queue_finishes) AS n"
        )
        .await,
        0
    );
    let worker = store::workers(&mut conn).await.unwrap().remove(0);
    assert_eq!(worker.label, None);
    assert_eq!(worker.last_error, None);
    assert_eq!(worker.queues[0].last_finished_at, None);
    db.cleanup().await;
}

#[tokio::test]
async fn reregistering_with_fewer_queues_drops_the_old_ones() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let mut reg = registration(&["a", "b"], &["job"]);
    store::upsert_worker(&mut conn, &reg).await.unwrap();
    reg.queues.truncate(1);
    store::upsert_worker(&mut conn, &reg).await.unwrap();
    let w = &store::workers(&mut conn).await.unwrap()[0];
    let names: Vec<&str> = w.queues.iter().map(|q| q.name.as_str()).collect();
    assert_eq!(names, ["a"]);
    db.cleanup().await;
}

#[tokio::test]
async fn paused_is_read_when_listed() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    store::upsert_worker(&mut conn, &registration(&["a"], &["job"]))
        .await
        .unwrap();
    assert!(
        store::pause_queue(
            &mut conn,
            &q("a"),
            &"op".try_into().unwrap(),
            &"r".try_into().unwrap()
        )
        .await
        .unwrap()
    );
    assert!(store::workers(&mut conn).await.unwrap()[0].queues[0].paused);
    db.cleanup().await;
}

#[tokio::test]
async fn removing_a_worker_removes_its_queues_and_names() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let reg = registration(&["a"], &["job"]);
    store::upsert_worker(&mut conn, &reg).await.unwrap();
    store::remove_worker(&mut conn, &reg.worker_id)
        .await
        .unwrap();
    assert_eq!(
        db.scalar(
            "SELECT (SELECT count(*) FROM queue_worker_queues) \
                  + (SELECT count(*) FROM queue_worker_task_names) AS n"
        )
        .await,
        0
    );
    db.cleanup().await;
}

#[tokio::test]
async fn workers_reads_consistently_inside_a_read_committed_transaction() {
    use diesel_async::AsyncConnection;
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    store::upsert_worker(&mut conn, &registration(&["b", "a"], &["job"]))
        .await
        .unwrap();
    let ws = conn
        .transaction::<_, pg_task_scheduler::SchedulerError, _>(async |c| store::workers(c).await)
        .await
        .unwrap();
    let names: Vec<&str> = ws[0].queues.iter().map(|q| q.name.as_str()).collect();
    assert_eq!(names, ["a", "b"]);
    let tasks: Vec<&str> = ws[0].task_names.iter().map(TaskName::as_str).collect();
    assert_eq!(tasks, ["job"]);
    db.cleanup().await;
}

/// A held lock on the registry stalls only the registry task: the reaper never waits on it.
#[tokio::test]
async fn a_locked_registry_does_not_delay_reaping() {
    let db = TestDb::new().await;
    let id = add(&db, "k").await;
    let mut conn = db.pool.get().await.unwrap();
    let claimed = store::claim(
        &mut conn,
        &WorkerId::generate(),
        &q("default"),
        &[TaskName::try_from("job").unwrap()],
        NonZeroU32::MIN,
        common::lease(Duration::from_secs(60)),
    )
    .await
    .unwrap();
    assert_eq!(claimed.ready.len(), 1);
    drop(conn);
    db.expire_lease(id).await;
    let mut lock = db.lock_table("queue_workers").await;
    let scheduler = worker(&db, || async {})
        .reaper_interval(ms(100))
        .crash_retry_delay(Duration::from_secs(3600)) // keep the reaped task queued
        .build()
        .unwrap();
    let cancel = CancellationToken::new();
    let handle = tokio::spawn(scheduler.run_until_shutdown(cancel.clone()));

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mut conn = db.pool.get().await.unwrap();
        let task = store::task(&mut conn, id).await.unwrap().unwrap();
        if task.state.status() == TaskStatus::Queued {
            break;
        }
        assert!(Instant::now() < deadline, "not reaped: {:?}", task.state);
        tokio::time::sleep(ms(20)).await;
    }

    lock.batch_execute("COMMIT").await.unwrap();
    cancel.cancel();
    handle.await.unwrap();
    db.cleanup().await;
}

#[tokio::test]
async fn worker_finish_times_across_the_domain_decode() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let reg = WorkerRegistration {
        worker_id: WorkerId::try_from("w").unwrap(),
        label: None,
        status: WorkerStatus::Healthy,
        last_error: None,
        queues: ["a", "b"]
            .map(|n| QueueSlots {
                name: q(n),
                limit: 1,
                in_use: 0,
                finished_ago: Some(Duration::from_secs(1)),
            })
            .to_vec(),
        task_names: vec![TaskName::try_from("job").unwrap()],
        lost_after: Duration::from_secs(45),
    };
    store::upsert_worker(&mut conn, &reg).await.unwrap();
    diesel::sql_query(
        "UPDATE queue_worker_queue_finishes SET last_finished_at = CASE queue \
             WHEN 'a' THEN '0001-12-31 00:00:00+00 BC'::timestamptz \
             ELSE '262142-12-31 00:00:00+00'::timestamptz END",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    let rows = store::workers(&mut conn).await.unwrap();
    let at = |i: usize| rows[0].queues[i].last_finished_at.unwrap();
    let ymd = |t: DateTime<Utc>| (t.year(), t.month(), t.day());
    assert_eq!(ymd(at(0)), (0, 12, 31));
    assert_eq!(ymd(at(1)), (262_142, 12, 31));
    store::overview(&mut conn, &Default::default())
        .await
        .unwrap();
    drop(conn);
    db.cleanup().await;
}
