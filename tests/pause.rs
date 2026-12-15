mod common;

use std::num::NonZeroU32;
use std::time::Duration;
use std::time::Instant;

use common::TestDb;
use diesel_async::AsyncConnection;
use diesel_async::RunQueryDsl;
use pg_task_scheduler::EnqueueOptions;
use pg_task_scheduler::QueueName;
use pg_task_scheduler::Scheduler;
use pg_task_scheduler::Task;
use pg_task_scheduler::TaskKey;
use pg_task_scheduler::WorkerId;
use pg_task_scheduler::enqueue;
use pg_task_scheduler::store::AdminActionKind;
use pg_task_scheduler::store::AdminActionTarget;
use pg_task_scheduler::store::QueueAction;
use pg_task_scheduler::store::{self};
use serde_json::json;
use tokio_util::sync::CancellationToken;

struct Job;
impl Task for Job {
    const NAME: &'static str = "job";
    type Args = serde_json::Value;
}

fn q(name: &str) -> QueueName {
    QueueName::try_from(name).unwrap()
}

async fn add(db: &TestDb, key: &str, queue: &str) {
    let mut conn = db.pool.get().await.unwrap();
    let opts = EnqueueOptions::immediate().queue(q(queue));
    enqueue::<Job>(&mut conn, TaskKey::try_from(key).unwrap(), json!({}), opts)
        .await
        .unwrap();
}

async fn claim(db: &TestDb, queue: &str) -> Vec<pg_task_scheduler::ClaimedTask> {
    let mut conn = db.pool.get().await.unwrap();
    store::claim(
        &mut conn,
        &WorkerId::generate(),
        &q(queue),
        &[pg_task_scheduler::TaskName::try_from("job").unwrap()],
        NonZeroU32::new(5).unwrap(),
        common::lease(Duration::from_secs(60)),
    )
    .await
    .unwrap()
    .ready
}

async fn pause(db: &TestDb, queue: &str) -> bool {
    let mut conn = db.pool.get().await.unwrap();
    store::pause_queue(&mut conn, &q(queue), &common::op(), &common::why())
        .await
        .unwrap()
}

async fn resume(db: &TestDb, queue: &str) -> bool {
    let mut conn = db.pool.get().await.unwrap();
    store::resume_queue(
        &mut conn,
        &q(queue),
        &"op".try_into().unwrap(),
        &"done".try_into().unwrap(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn paused_queue_is_not_claimed() {
    let db = TestDb::new().await;
    add(&db, "a", "default").await;
    assert!(pause(&db, "default").await);
    assert!(claim(&db, "default").await.is_empty());
    assert!(resume(&db, "default").await);
    assert_eq!(claim(&db, "default").await.len(), 1);
    db.cleanup().await;
}

#[tokio::test]
async fn running_task_completes_while_paused() {
    let db = TestDb::new().await;
    add(&db, "a", "default").await;
    let claimed = claim(&db, "default").await;
    pause(&db, "default").await;
    let mut conn = db.pool.get().await.unwrap();
    store::complete(&mut conn, &claimed[0].lease).await.unwrap();
    db.cleanup().await;
}

#[tokio::test]
async fn retried_task_waits_while_paused() {
    let db = TestDb::new().await;
    add(&db, "a", "default").await;
    let claimed = claim(&db, "default").await;
    pause(&db, "default").await;
    let mut conn = db.pool.get().await.unwrap();
    store::retry(&mut conn, &claimed[0].lease, "boom", Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_tasks WHERE status = 'queued'")
            .await,
        1
    );
    assert!(claim(&db, "default").await.is_empty());
    db.cleanup().await;
}

#[tokio::test]
async fn next_due_in_ignores_paused_queues() {
    let db = TestDb::new().await;
    add(&db, "a", "bulk").await;
    let mut conn = db.pool.get().await.unwrap();
    let names = [pg_task_scheduler::TaskName::try_from("job").unwrap()];
    assert!(
        store::next_due_in(&mut conn, &[q("bulk")], &names)
            .await
            .unwrap()
            .is_some()
    );
    pause(&db, "bulk").await;
    assert!(
        store::next_due_in(&mut conn, &[q("bulk")], &names)
            .await
            .unwrap()
            .is_none()
    );
    db.cleanup().await;
}

#[tokio::test]
async fn a_blank_reason_is_rejected_by_the_type_and_the_check() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    // The typed API rejects a blank reason up front; the CHECK still guards raw SQL.
    assert!(pg_task_scheduler::ActionReason::try_from("  ").is_err());
    let e = diesel::sql_query(
        "INSERT INTO queue_admin_actions (action, queue, operator, reason) \
         VALUES ('pause', 'bulk', 'op', '  ')",
    )
    .execute(&mut conn)
    .await
    .unwrap_err();
    assert!(
        format!("{e:?}").contains("queue_admin_actions_text_present"),
        "{e:?}"
    );
    drop(conn);
    db.cleanup().await;
}

#[tokio::test]
async fn pause_is_idempotent_and_audited() {
    let db = TestDb::new().await;
    assert!(pause(&db, "bulk").await);
    assert!(!pause(&db, "bulk").await);
    let mut conn = db.pool.get().await.unwrap();
    let paused = store::paused_queues(&mut conn).await.unwrap();
    assert_eq!(paused.len(), 1);
    assert_eq!(paused[0].queue, q("bulk"));
    assert_eq!(
        (paused[0].operator.as_str(), paused[0].reason.as_str()),
        ("op", "why")
    );
    drop(conn);
    assert!(resume(&db, "bulk").await);
    assert!(!resume(&db, "bulk").await);
    let mut conn = db.pool.get().await.unwrap();
    assert!(store::paused_queues(&mut conn).await.unwrap().is_empty());
    let ten = NonZeroU32::new(10).unwrap();
    let actions = store::admin_actions(&mut conn, None, ten, ten)
        .await
        .unwrap();
    let kinds: Vec<_> = actions.iter().map(|a| a.kind()).collect();
    assert_eq!(kinds, [AdminActionKind::Resume, AdminActionKind::Pause]);
    assert!(matches!(
        actions[1].target,
        AdminActionTarget::Queue {
            action: QueueAction::Pause,
            ..
        }
    ));
    assert!(actions.iter().all(|a| a.affected.value == 0
        && matches!(&a.target, AdminActionTarget::Queue { queue, .. } if *queue == q("bulk"))));
    db.cleanup().await;
}

async fn pause_actions(db: &TestDb, queue: &str) -> i64 {
    db.scalar(&format!(
        "SELECT count(*) AS n FROM queue_admin_actions WHERE action = 'pause' AND queue = '{queue}'"
    ))
    .await
}

#[tokio::test]
async fn pausing_a_paused_queue_writes_no_audit_row() {
    let db = TestDb::new().await;
    assert!(pause(&db, "bulk").await);
    assert!(!pause(&db, "bulk").await);
    assert_eq!(pause_actions(&db, "bulk").await, 1);
    db.cleanup().await;
}

#[tokio::test]
async fn a_concurrent_second_pause_writes_no_audit_row() {
    let db = TestDb::new().await;
    // A's pause stays uncommitted until `release` fires.
    let (paused_tx, paused_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let mut a = db.pool.get().await.unwrap();
    let first = tokio::spawn(async move {
        a.transaction::<_, diesel::result::Error, _>(async |c| {
            let paused = store::pause_queue(
                c,
                &q("bulk"),
                &"a".try_into().unwrap(),
                &"first".try_into().unwrap(),
            )
            .await
            .unwrap();
            paused_tx.send(paused).unwrap();
            release_rx.await.unwrap();
            Ok(())
        })
        .await
        .unwrap();
    });
    assert!(paused_rx.await.unwrap());
    let mut b = db.pool.get().await.unwrap();
    let pid = common::backend_pid(&mut b).await;
    let second = tokio::spawn(async move {
        store::pause_queue(
            &mut b,
            &q("bulk"),
            &"b".try_into().unwrap(),
            &"second".try_into().unwrap(),
        )
        .await
    });
    db.wait_until_lock_blocked(pid).await;
    release_tx.send(()).unwrap();
    first.await.unwrap();
    assert!(!second.await.unwrap().unwrap());
    assert_eq!(pause_actions(&db, "bulk").await, 1);
    db.cleanup().await;
}

#[tokio::test]
async fn worker_resumes_promptly() {
    let db = TestDb::new().await;
    let scheduler = Scheduler::builder(db.pool.clone())
        .max_poll_interval(Duration::from_secs(5))
        .shutdown_timeout(Duration::from_secs(1))
        .register_task::<Job, _, _>(|_ctx, _args| async { Ok(()) })
        .unwrap()
        .build()
        .unwrap();
    let cancel = CancellationToken::new();
    let run = tokio::spawn(scheduler.run_until_shutdown(cancel.clone()));
    pause(&db, "default").await;
    add(&db, "a", "default").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let done = "SELECT count(*) AS n FROM queue_tasks WHERE status = 'done'";
    assert_eq!(db.scalar(done).await, 0);

    resume(&db, "default").await;
    let start = Instant::now();
    while db.scalar(done).await == 0 {
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "resume did not wake the worker within 2 s"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cancel.cancel();
    run.await.unwrap();
    db.cleanup().await;
}

#[tokio::test]
async fn a_failed_wakeup_leaves_the_queue_paused() {
    let db = TestDb::new().await;
    assert!(pause(&db, "default").await);
    let mut conn = db.conn_with_failing_notify().await;
    let r = store::resume_queue(
        &mut conn,
        &q("default"),
        &"op".try_into().unwrap(),
        &"done".try_into().unwrap(),
    )
    .await;
    assert!(r.is_err(), "{r:?}");
    let mut conn = db.pool.get().await.unwrap();
    assert_eq!(store::paused_queues(&mut conn).await.unwrap().len(), 1);
    db.cleanup().await;
}

/// A top-level pause and resume each bound their transaction by the core's 30 s action timeout.
#[tokio::test]
async fn pause_and_resume_queue_bound_their_transactions() {
    let db = TestDb::new().await;
    db.capture_settings("queue_pauses", "INSERT").await;
    assert!(pause(&db, "bulk").await);
    db.assert_captured_settings("30s", "30s", "30s").await;

    db.capture_settings("queue_pauses", "DELETE").await;
    assert!(resume(&db, "bulk").await);
    db.assert_captured_settings("30s", "30s", "30s").await;
    db.cleanup().await;
}
