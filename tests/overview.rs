mod common;

use std::num::NonZeroU32;
use std::time::Duration;

use common::TestDb;
use diesel_async::SimpleAsyncConnection;
use pg_task_scheduler::QueueName;
use pg_task_scheduler::WorkerId;
use pg_task_scheduler::store::Count;
use pg_task_scheduler::store::Overview;
use pg_task_scheduler::store::OverviewParams;
use pg_task_scheduler::store::QueueSlots;
use pg_task_scheduler::store::WorkerRegistration;
use pg_task_scheduler::store::WorkerStatus;
use pg_task_scheduler::store::{self};

async fn sql(db: &TestDb, stmt: &str) {
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute(stmt).await.unwrap();
}

async fn overview(db: &TestDb, p: &OverviewParams) -> Overview {
    let mut conn = db.pool.get().await.unwrap();
    store::overview(&mut conn, p).await.unwrap()
}

fn c(value: i64, capped: bool) -> Count {
    Count { value, capped }
}

#[tokio::test]
async fn overview_of_empty_install() {
    let db = TestDb::new().await;
    let p = OverviewParams::default();
    let o = overview(&db, &p).await;
    assert!(o.queues.is_empty() && o.workers.is_empty() && o.paused.is_empty());
    assert!(o.failure_groups.is_empty() && o.no_handler.is_empty() && o.recent_actions.is_empty());
    assert_eq!(
        (o.done_covered, o.dead_covered, o.attempts_covered, o.window),
        (p.window, p.window, p.window, p.window)
    );
    db.cleanup().await;
}

#[tokio::test]
async fn overview_counts_per_queue() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, queue, due_at) VALUES \
             ('d1', 'a', 'default', now() - interval '10 minutes'), \
             ('d2', 'a', 'default', now() - interval '1 minute'), \
             ('d3', 'a', 'default', now()), \
             ('f1', 'a', 'default', now() + interval '1 hour'), \
             ('b1', 'a', 'bulk', now())",
        ),
    )
    .await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, queue, status, attempts, locked_by, locked_until) \
             VALUES ('r1', 'a', 'default', 'running', 1, 'w', now() + interval '1 minute')",
        ),
    )
    .await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, queue, status, completed_at) VALUES \
             ('x1', 'a', 'default', 'done', now()), ('x2', 'a', 'default', 'done', now()), \
             ('y1', 'a', 'default', 'dead', now())",
        ),
    )
    .await;
    let o = overview(&db, &OverviewParams::default()).await;
    let names: Vec<_> = o.queues.iter().map(|q| q.queue.as_str()).collect();
    assert_eq!(names, ["bulk", "default"]);
    let (bulk, def) = (&o.queues[0], &o.queues[1]);
    assert_eq!(
        (bulk.queued, bulk.due, bulk.running),
        (c(1, false), c(1, false), 0)
    );
    assert_eq!(
        (def.queued, def.due, def.running),
        (c(4, false), c(3, false), 1)
    );
    assert_eq!((def.done, def.dead), (c(2, false), c(1, false)));
    let age = def.oldest_due_age.unwrap();
    assert!(
        age >= Duration::from_secs(600) && age < Duration::from_secs(660),
        "{age:?}"
    );
    db.cleanup().await;
}

#[tokio::test]
async fn overview_caps_counts() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, due_at) \
             SELECT 'd' || g, 'a', now() FROM generate_series(1, 8) g",
        ),
    )
    .await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             SELECT 'x' || g, 'a', 'done', now() - g * interval '1 minute' \
             FROM generate_series(1, 8) g",
        ),
    )
    .await;
    let p = OverviewParams {
        count_cap: NonZeroU32::new(5).unwrap(),
        ..Default::default()
    };
    let o = overview(&db, &p).await;
    assert_eq!(o.queues[0].due, c(5, true));
    assert!(o.queues[0].done.capped && o.queues[0].done.value == 5);
    assert!(o.done_covered < p.window && o.done_covered >= Duration::from_secs(240));
    assert_eq!(o.dead_covered, p.window);
    db.cleanup().await;
}

#[tokio::test]
async fn overview_groups_failures() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             VALUES ('k1', 'send', 'dead', now())",
        ),
    )
    .await;
    sql(
        &db,
        "INSERT INTO queue_task_errors (task_id, last_error) \
         SELECT id, 'smtp refused' FROM queue_tasks WHERE task_key = 'k1'; \
         INSERT INTO queue_task_attempts \
           (task_id, attempt_no, lock_token, worker_id, finished_at, outcome, error) \
           SELECT id, 1, 1, 'w', now(), 'retry', 'smtp refused' FROM queue_tasks; \
         INSERT INTO queue_task_attempts \
           (task_id, attempt_no, lock_token, worker_id, finished_at, outcome, error) \
           SELECT id, 2, 2, 'w', now(), 'retry', 'smtp refused' FROM queue_tasks",
    )
    .await;
    let o = overview(&db, &OverviewParams::default()).await;
    assert_eq!(o.failure_groups.len(), 1);
    let g = &o.failure_groups[0];
    assert_eq!(
        (g.task_name.as_str(), g.error.as_deref()),
        ("send", Some("smtp refused"))
    );
    assert_eq!((g.dead, g.failed_attempts), (c(1, false), c(2, false)));
    db.cleanup().await;
}

/// NULL and empty task errors are different groups; only the empty error can group a failed attempt.
#[tokio::test]
async fn null_and_empty_errors_are_separate_groups() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             VALUES ('empty', 'send', 'dead', now()), ('null', 'send', 'dead', now())",
        ),
    )
    .await;
    sql(
        &db,
        "INSERT INTO queue_task_errors (task_id, last_error) \
         SELECT id, '' FROM queue_tasks WHERE task_key = 'empty'; \
         INSERT INTO queue_task_attempts \
           (task_id, attempt_no, lock_token, worker_id, finished_at, outcome, error) \
           SELECT t.id, 1, 1, 'w', now(), 'retry', e.last_error FROM queue_tasks t \
           JOIN queue_task_errors e ON e.task_id = t.id",
    )
    .await;
    let o = overview(&db, &OverviewParams::default()).await;
    let groups: Vec<_> = o
        .failure_groups
        .iter()
        .map(|g| {
            (
                g.task_name.as_str(),
                g.error.as_deref(),
                g.dead,
                g.failed_attempts,
            )
        })
        .collect();
    assert_eq!(
        groups,
        [
            ("send", Some(""), c(1, false), c(1, false)),
            ("send", None, c(1, false), c(0, false)),
        ]
    );
    db.cleanup().await;
}

/// The failed-attempt groups read the newest `count_cap` attempts that started in the window,
/// failed or not. When that scan is full, each group's count is a lower bound and
/// `attempts_covered` is the span the scan reached.
#[tokio::test]
async fn overview_caps_failed_attempts() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             VALUES ('k1', 'send', 'done', now())",
        ),
    )
    .await;
    sql(
        &db,
        "INSERT INTO queue_task_attempts \
           (task_id, attempt_no, lock_token, worker_id, started_at, finished_at, outcome, error) \
           SELECT (SELECT id FROM queue_tasks), g, g, 'w', now() - g * interval '1 minute', \
                  now() - g * interval '1 minute', \
                  CASE WHEN g = 1 THEN 'done' ELSE 'retry' END, \
                  CASE WHEN g = 1 THEN NULL ELSE 'smtp refused' END \
           FROM generate_series(1, 8) g",
    )
    .await;
    let p = OverviewParams {
        count_cap: NonZeroU32::new(5).unwrap(),
        ..Default::default()
    };
    let o = overview(&db, &p).await;
    // The newest five attempts: one done, four retries.
    assert_eq!(o.failure_groups.len(), 1);
    assert_eq!(o.failure_groups[0].failed_attempts, c(4, true));
    assert!(
        o.attempts_covered < p.window && o.attempts_covered >= Duration::from_secs(300),
        "{:?}",
        o.attempts_covered
    );
    // Below the cap the count is exact and the whole window is covered.
    let o = overview(&db, &OverviewParams::default()).await;
    assert_eq!(o.failure_groups[0].failed_attempts, c(7, false));
    assert_eq!(o.attempts_covered, o.window);
    db.cleanup().await;
}

/// A group found by one scan only takes its other count from a scan that did not find it. That
/// count is an exact zero when the other scan was complete, and "at least zero" when it was cut
/// short. Each case caps one scan and completes the other, so the flags cannot be swapped.
#[tokio::test]
async fn a_missing_count_is_zero_only_when_its_own_scan_was_complete() {
    let capped = OverviewParams {
        count_cap: NonZeroU32::new(2).unwrap(),
        ..Default::default()
    };
    let counts = |o: &Overview, name: &str| {
        let g = o
            .failure_groups
            .iter()
            .find(|g| g.task_name.as_str() == name)
            .unwrap_or_else(|| panic!("no group {name}: {:?}", o.failure_groups));
        (g.dead, g.failed_attempts)
    };

    // The dead scan is complete (one row); the attempt scan stops before the retry.
    let db = TestDb::new().await;
    sql(&db, common::RETRY_BEYOND_THE_CAP).await;
    let o = overview(&db, &capped).await;
    assert_eq!(counts(&o, "send"), (c(1, false), c(0, true)));
    let o = overview(&db, &OverviewParams::default()).await;
    assert_eq!(counts(&o, "send"), (c(1, false), c(1, false)));
    // With no retry at all, a complete scan is an exact zero.
    sql(
        &db,
        "DELETE FROM queue_task_attempts WHERE outcome = 'retry'",
    )
    .await;
    let o = overview(&db, &OverviewParams::default()).await;
    assert_eq!(counts(&o, "send"), (c(1, false), c(0, false)));
    db.cleanup().await;

    // The attempt scan is complete (one row); the dead scan stops before the older dead task.
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) VALUES \
             ('old', 'send', 'dead', now() - interval '30 minutes'), \
             ('n1', 'newer', 'dead', now()), ('n2', 'newer', 'dead', now())",
        ),
    )
    .await;
    sql(
        &db,
        "INSERT INTO queue_task_errors (task_id, last_error) SELECT id, 'boom' FROM queue_tasks; \
         INSERT INTO queue_task_attempts \
           (task_id, attempt_no, lock_token, worker_id, finished_at, outcome, error) \
           SELECT id, 1, 1, 'w', now(), 'retry', 'boom' FROM queue_tasks WHERE task_key = 'old'",
    )
    .await;
    let o = overview(&db, &capped).await;
    assert_eq!(counts(&o, "send"), (c(0, true), c(1, false)));
    assert_eq!(counts(&o, "newer"), (c(2, true), c(0, false)));
    let o = overview(&db, &OverviewParams::default()).await;
    assert_eq!(counts(&o, "send"), (c(1, false), c(1, false)));
    assert_eq!(counts(&o, "newer"), (c(2, false), c(0, false)));
    db.cleanup().await;
}

fn registration(queue: &str, names: &[&str]) -> WorkerRegistration {
    WorkerRegistration {
        worker_id: WorkerId::generate(),
        label: None,
        status: WorkerStatus::Healthy,
        last_error: None,
        queues: vec![QueueSlots {
            name: QueueName::try_from(queue).unwrap(),
            limit: 1,
            in_use: 0,
            finished_ago: None,
        }],
        task_names: names
            .iter()
            .map(|s| pg_task_scheduler::TaskName::try_from(*s).unwrap())
            .collect(),
        lost_after: Duration::from_secs(60),
    }
}

#[tokio::test]
async fn overview_finds_unhandled_due_names() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    store::upsert_worker(&mut conn, &registration("default", &["a"]))
        .await
        .unwrap();
    drop(conn);
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name) VALUES ('1', 'a'), ('2', 'b')",
        ),
    )
    .await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, queue) VALUES ('3', 'z', 'orphan')",
        ),
    )
    .await;
    let o = overview(&db, &OverviewParams::default()).await;
    // `orphan` has no live worker: the health rule reports it, not the probe.
    assert_eq!(o.no_handler.len(), 1);
    assert_eq!(o.no_handler[0].queue.as_str(), "default");
    let names: Vec<_> = o.no_handler[0]
        .task_names
        .iter()
        .map(|n| n.as_str())
        .collect();
    assert_eq!(names, ["b"]);
    db.cleanup().await;
}

/// The due names of `q` the no-handler probe reports when its only worker has `status` and
/// handles `a`, and `a` and `b` are due there.
async fn unhandled_with_only_worker(status: WorkerStatus) -> Vec<String> {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let mut reg = registration("q", &["a"]);
    reg.status = status;
    store::upsert_worker(&mut conn, &reg).await.unwrap();
    drop(conn);
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, queue) \
             VALUES ('1', 'a', 'q'), ('2', 'b', 'q')",
        ),
    )
    .await;
    let o = overview(&db, &OverviewParams::default()).await;
    db.cleanup().await;
    o.no_handler
        .iter()
        .flat_map(|n| {
            n.task_names
                .iter()
                .map(|t| format!("{}: {}", n.queue.as_str(), t.as_str()))
        })
        .collect()
}

/// A stopping worker claims nothing, so its queue is unserved: the health rule reports it, not
/// the probe.
#[tokio::test]
async fn a_stopping_worker_does_not_serve_its_queue() {
    assert!(
        unhandled_with_only_worker(WorkerStatus::Stopping)
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn a_starting_worker_serves_its_queue() {
    assert_eq!(
        unhandled_with_only_worker(WorkerStatus::Starting).await,
        ["q: b"]
    );
}

#[tokio::test]
async fn overview_lists_paused_and_registered_queues_without_tasks() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    store::upsert_worker(&mut conn, &registration("served", &["a"]))
        .await
        .unwrap();
    drop(conn);
    sql(
        &db,
        "WITH a AS (INSERT INTO queue_admin_actions (action, queue, operator, reason) \
         VALUES ('pause', 'held', 'op', 'why') RETURNING id) \
         INSERT INTO queue_pauses (queue, action_id) SELECT 'held', id FROM a",
    )
    .await;
    let o = overview(&db, &OverviewParams::default()).await;
    let names: Vec<_> = o.queues.iter().map(|q| q.queue.as_str()).collect();
    assert_eq!(names, ["held", "served"]);
    assert_eq!(o.queues[0].queued, c(0, false));
    assert_eq!((o.paused.len(), o.workers.len()), (1, 1));
    db.cleanup().await;
}

#[tokio::test]
async fn overview_queue_set_covers_every_queued_queue() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, queue, priority) \
         SELECT q || g, 'a', q, g FROM unnest(array['b-q', 'a-q', 'd-q', 'c-q']) q, \
                generate_series(1, 4) g",
        ),
    )
    .await;
    let o = overview(&db, &OverviewParams::default()).await;
    let names: Vec<_> = o.queues.iter().map(|q| q.queue.as_str()).collect();
    assert_eq!(names, ["a-q", "b-q", "c-q", "d-q"]);
    assert!(o.queues.iter().all(|q| q.queued == c(4, false)));
    db.cleanup().await;
}
