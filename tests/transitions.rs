mod common;

use std::num::NonZeroU32;
use std::time::Duration;

use common::TestDb;
use diesel_async::AnsiTransactionManager;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use diesel_async::TransactionManager;
use diesel_async::pooled_connection::deadpool::Object;
use pg_task_scheduler::AttemptNo;
use pg_task_scheduler::CancellationToken;
use pg_task_scheduler::ClaimedTask;
use pg_task_scheduler::EnqueueOptions;
use pg_task_scheduler::LockToken;
use pg_task_scheduler::MaxAttempts;
use pg_task_scheduler::OutboxCommand;
use pg_task_scheduler::RetryOutcome;
use pg_task_scheduler::SchedulerError;
use pg_task_scheduler::SchedulerPool;
use pg_task_scheduler::Task;
use pg_task_scheduler::TaskId;
use pg_task_scheduler::TaskKey;
use pg_task_scheduler::TaskLease;
use pg_task_scheduler::TaskState;
use pg_task_scheduler::TaskStatus;
use pg_task_scheduler::TerminalStatus;
use pg_task_scheduler::WorkerId;
use pg_task_scheduler::enqueue;
use pg_task_scheduler::store;
use serde_json::json;

struct Email;
impl Task for Email {
    const NAME: &'static str = "email";
    type Args = serde_json::Value;
}

fn names() -> Vec<pg_task_scheduler::TaskName> {
    vec![pg_task_scheduler::TaskName::try_from("email").unwrap()]
}

async fn claim_one(conn: &mut AsyncPgConnection) -> Option<ClaimedTask> {
    claim_one_with_lease(conn, Duration::from_secs(60)).await
}

async fn claim_one_with_lease(
    conn: &mut AsyncPgConnection,
    lease: Duration,
) -> Option<ClaimedTask> {
    store::claim(
        conn,
        &WorkerId::generate(),
        &pg_task_scheduler::QueueName::default(),
        &names(),
        NonZeroU32::new(1).unwrap(),
        common::lease(lease),
    )
    .await
    .unwrap()
    .ready
    .pop()
}

async fn enqueue_key(conn: &mut AsyncPgConnection, key: &str) {
    enqueue::<Email>(
        conn,
        TaskKey::try_from(key).unwrap(),
        json!({}),
        EnqueueOptions::immediate().max_attempts(MaxAttempts::try_from(2).unwrap()),
    )
    .await
    .unwrap();
}

async fn claimed(db: &TestDb) -> ClaimedTask {
    let mut conn = db.pool.get().await.unwrap();
    enqueue_key(&mut conn, "k").await;
    claim_one(&mut conn).await.unwrap()
}

async fn claimed_with_lease(db: &TestDb, lease: Duration) -> ClaimedTask {
    let mut conn = db.pool.get().await.unwrap();
    enqueue_key(&mut conn, "k").await;
    claim_one_with_lease(&mut conn, lease).await.unwrap()
}

/// Holds the task row with a lock-only transaction past the end of the lease. The waiting
/// transition's bound (the lease left) ends its wait at expiry, before the holder releases, and
/// it changes nothing. A wait that ends within the bound's rounding after expiry is still caught
/// by the guarded statement, which reads the clock after the wait.
async fn gives_up_at_expiry<F, Fut, T>(op: F)
where
    F: FnOnce(Object<AsyncPgConnection>, TaskLease) -> Fut,
    Fut: std::future::Future<Output = Result<T, SchedulerError>> + Send + 'static,
    T: std::fmt::Debug + Send + 'static,
{
    let db = TestDb::new().await;
    let c = claimed_with_lease(&db, Duration::from_secs(1)).await;
    let mut holder = db.pool.get().await.unwrap();
    holder
        .batch_execute(&format!(
            "BEGIN; SELECT 1 FROM queue_tasks WHERE id = {} FOR UPDATE",
            c.lease.task_id().0
        ))
        .await
        .unwrap();
    let mut conn = db.pool.get().await.unwrap();
    let pid = common::backend_pid(&mut conn).await;
    let waiting = tokio::spawn(op(conn, c.lease.clone()));
    db.wait_until_lock_blocked(pid).await;
    let r = tokio::time::timeout(Duration::from_secs(3), waiting)
        .await
        .expect("the transition waited past its lease")
        .unwrap();
    assert!(
        // Both timeouts are the lease left; the statement's starts first, so it usually fires.
        matches!(&r, Err(SchedulerError::Database(e))
            if ["statement timeout", "lock timeout"].iter().any(|t| e.to_string().contains(t))),
        "{r:?}"
    );
    holder.batch_execute("ROLLBACK").await.unwrap();
    let mut conn = db.pool.get().await.unwrap();
    let t = store::task(&mut conn, c.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(t.state, TaskState::Running { locked_until, .. } if locked_until == c.locked_until),
        "{:?}",
        t.state
    );
    db.cleanup().await;
}

#[tokio::test]
async fn lock_owned_outside_a_transaction_is_rejected() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    let r = store::lock_owned(&mut conn, &c.lease).await;
    assert!(matches!(r, Err(SchedulerError::Config(_))), "{r:?}");
    // A raw BEGIN is invisible to diesel-async, so it is rejected too and locks nothing.
    conn.batch_execute("BEGIN").await.unwrap();
    let r = store::lock_owned(&mut conn, &c.lease).await;
    assert!(matches!(r, Err(SchedulerError::Config(_))), "{r:?}");
    let mut other = db.pool.get().await.unwrap();
    let nowait = diesel::sql_query("SELECT id FROM queue_tasks WHERE id = $1 FOR UPDATE NOWAIT")
        .bind::<diesel::sql_types::BigInt, _>(c.lease.task_id().0)
        .execute(&mut other)
        .await;
    conn.batch_execute("ROLLBACK").await.unwrap();
    nowait.unwrap();
    db.cleanup().await;
}

#[derive(diesel::QueryableByName)]
struct Secs {
    #[diesel(sql_type = diesel::sql_types::Double)]
    secs: f64,
}

const IDLE_SECS: &str = "SELECT date_part('epoch', \
    current_setting('idle_in_transaction_session_timeout')::interval) AS secs";

async fn idle_bound_after_lock_owned(
    db: &TestDb,
    conn: &mut AsyncPgConnection,
    c: &ClaimedTask,
) -> f64 {
    let _ = db;
    conn.transaction::<_, SchedulerError, _>(async |t| {
        store::lock_owned(t, &c.lease).await?;
        Ok(diesel::sql_query(IDLE_SECS)
            .get_result::<Secs>(t)
            .await?
            .secs)
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn lock_owned_bounds_idle_time_by_the_lease() {
    let db = TestDb::new().await;
    let c = claimed_with_lease(&db, Duration::from_secs(60)).await;
    let mut conn = db.pool.get().await.unwrap();
    let secs = idle_bound_after_lock_owned(&db, &mut conn, &c).await;
    assert!(secs > 55.0 && secs <= 60.0, "{secs}");
    db.cleanup().await;
}

#[tokio::test]
async fn lock_owned_keeps_a_stricter_host_idle_timeout() {
    let db = TestDb::new().await;
    let c = claimed_with_lease(&db, Duration::from_secs(60)).await;
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute("SET idle_in_transaction_session_timeout = '5s'")
        .await
        .unwrap();
    let secs = idle_bound_after_lock_owned(&db, &mut conn, &c).await;
    assert_eq!(secs, 5.0);
    db.cleanup().await;
}

#[tokio::test]
async fn lock_owned_waiting_on_a_lock_gives_up_at_expiry() {
    gives_up_at_expiry(|mut conn, lease| async move {
        conn.transaction(async |t| store::lock_owned(t, &lease).await)
            .await
    })
    .await;
}

#[tokio::test]
async fn complete_waiting_on_a_lock_gives_up_at_expiry() {
    gives_up_at_expiry(|mut conn, lease| async move { store::complete(&mut conn, &lease).await })
        .await;
}

#[tokio::test]
async fn heartbeat_waiting_on_a_lock_gives_up_at_expiry() {
    gives_up_at_expiry(|mut conn, lease| async move {
        store::heartbeat(&mut conn, &lease, common::lease(Duration::from_secs(60))).await
    })
    .await;
}

/// Poll until another connection can lock the task row without waiting.
async fn row_lock_free_within(db: &TestDb, id: pg_task_scheduler::TaskId, limit: Duration) {
    let start = std::time::Instant::now();
    let mut conn = db.pool.get().await.unwrap();
    loop {
        let r = diesel::sql_query("SELECT id FROM queue_tasks WHERE id = $1 FOR UPDATE NOWAIT")
            .bind::<diesel::sql_types::BigInt, _>(id.0)
            .execute(&mut conn)
            .await;
        if r.is_ok() {
            return;
        }
        assert!(
            start.elapsed() < limit,
            "row still locked after {limit:?}: {r:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The reviewer's case: `complete` blocks on another transaction's attempt-row lock and is
/// dropped. Once that transaction commits, the abandoned session takes the lock and goes idle;
/// the bound set before the lock ends it.
#[tokio::test]
async fn a_dropped_complete_releases_the_row_within_twice_the_lease() {
    let db = TestDb::new().await;
    let c = claimed_with_lease(&db, Duration::from_secs(2)).await;
    let mut a = db.pool.get().await.unwrap();
    a.batch_execute(&format!(
        "BEGIN; SELECT 1 FROM queue_task_attempts WHERE task_id = {} AND lock_token = {} FOR UPDATE",
        c.lease.task_id().0, c.lease.lock_token().0
    ))
    .await
    .unwrap();
    // Kept alive: the dropped call's connection goes back to it, so only the server can end
    // the abandoned transaction.
    let pool = db.sized_pool(1);
    let mut b = pool.get().await.unwrap();
    let pid = common::backend_pid(&mut b).await;
    let lease = c.lease.clone();
    let call = tokio::spawn(async move { store::complete(&mut b, &lease).await });
    db.wait_until_lock_blocked(pid).await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    a.batch_execute("COMMIT").await.unwrap();
    row_lock_free_within(&db, c.lease.task_id(), Duration::from_secs(2 * 2 + 3)).await;
    drop(pool);
    db.cleanup().await;
}

/// Entry 56's gap: `lock_owned` dropped while it waits for the row lock. The bound is set
/// before the wait, so the session that later takes the lock is ended once idle.
#[tokio::test]
async fn a_lock_owned_dropped_while_waiting_ends_within_the_lease() {
    let db = TestDb::new().await;
    let c = claimed_with_lease(&db, Duration::from_secs(2)).await;
    let mut x = db.pool.get().await.unwrap();
    x.batch_execute(&format!(
        "BEGIN; SELECT 1 FROM queue_tasks WHERE id = {} FOR UPDATE",
        c.lease.task_id().0
    ))
    .await
    .unwrap();
    // Kept alive, as above.
    let pool = db.sized_pool(1);
    let mut b = pool.get().await.unwrap();
    let pid = common::backend_pid(&mut b).await;
    let lease = c.lease.clone();
    let call = tokio::spawn(async move {
        b.transaction::<_, SchedulerError, _>(async |t| store::lock_owned(t, &lease).await)
            .await
    });
    db.wait_until_lock_blocked(pid).await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    x.batch_execute("COMMIT").await.unwrap();
    row_lock_free_within(&db, c.lease.task_id(), Duration::from_secs(2 + 3)).await;
    drop(pool);
    db.cleanup().await;
}

#[derive(diesel::QueryableByName)]
struct Setting {
    #[diesel(sql_type = diesel::sql_types::Text)]
    setting: String,
}

/// A transition's bound lowers the caller's timeouts to the lease left, but never raises a
/// stricter one the host set.
#[tokio::test]
async fn bound_keeps_stricter_host_timeouts() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute("SET lock_timeout = '50ms'")
        .await
        .unwrap();
    let c = claimed_with_lease(&db, Duration::from_secs(60)).await;
    let (lock, idle) = conn
        .transaction::<_, SchedulerError, _>(async |t| {
            store::complete(t, &c.lease).await?;
            let lock = diesel::sql_query("SELECT current_setting('lock_timeout') AS setting")
                .get_result::<Setting>(t)
                .await?
                .setting;
            let idle = diesel::sql_query(IDLE_SECS)
                .get_result::<Secs>(t)
                .await?
                .secs;
            Ok((lock, idle))
        })
        .await
        .unwrap();
    assert_eq!(lock, "50ms");
    assert!(idle > 55.0 && idle <= 60.0, "{idle}");
    db.cleanup().await;
}

fn cmd(key: &str) -> OutboxCommand {
    OutboxCommand {
        command_key: key.try_into().unwrap(),
        topic: "t".try_into().unwrap(),
        payload: json!({}),
    }
}

fn lost(r: Result<impl std::fmt::Debug, SchedulerError>, lease: &TaskLease) {
    match r {
        Err(SchedulerError::LostOwnership(id)) => assert_eq!(id, lease.task_id()),
        other => panic!("expected LostOwnership, got {other:?}"),
    }
}

async fn claimed_by(db: &TestDb, worker: &WorkerId) -> ClaimedTask {
    let mut conn = db.pool.get().await.unwrap();
    enqueue_key(&mut conn, "k").await;
    store::claim(
        &mut conn,
        worker,
        &pg_task_scheduler::QueueName::default(),
        &names(),
        NonZeroU32::new(1).unwrap(),
        common::lease(Duration::from_secs(60)),
    )
    .await
    .unwrap()
    .ready
    .pop()
    .unwrap()
}

#[tokio::test]
async fn a_lease_from_another_installation_is_lost_everywhere() {
    let db1 = TestDb::new().await;
    let db2 = TestDb::new().await;
    let worker = WorkerId::generate();
    let c1 = claimed_by(&db1, &worker).await;
    let c2 = claimed_by(&db2, &worker).await;
    let lease1 = c1.lease;
    let lease2 = c2.lease;
    assert_eq!(lease1.task_id(), lease2.task_id());
    assert_eq!(lease1.lock_token(), lease2.lock_token());
    assert_eq!(lease1.worker_id(), lease2.worker_id());

    let mut conn2 = db2.pool.get().await.unwrap();
    lost(store::complete(&mut conn2, &lease1).await, &lease1);
    lost(
        store::complete_with_outbox(&mut conn2, &lease1, &cmd("x")).await,
        &lease1,
    );
    lost(
        store::heartbeat(&mut conn2, &lease1, common::lease(Duration::from_secs(60))).await,
        &lease1,
    );
    let locked = conn2
        .transaction::<_, SchedulerError, _>(async |t| store::lock_owned(t, &lease1).await)
        .await;
    lost(locked, &lease1);
    lost(
        store::retry(&mut conn2, &lease1, "e", Duration::from_secs(1)).await,
        &lease1,
    );
    lost(
        store::fail_permanently(&mut conn2, &lease1, "e").await,
        &lease1,
    );
    lost(store::release(&mut conn2, &lease1).await, &lease1);
    assert!(!store::completed_by(&mut conn2, &lease1).await.unwrap());
    assert!(matches!(
        store::lease_status(&mut conn2, &lease1).await,
        Ok(None)
    ));

    let task = store::task(&mut conn2, lease1.task_id())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(task.state, TaskState::Running { .. }),
        "{:?}",
        task.state
    );
    let attempts = store::attempts(&mut conn2, lease1.task_id()).await.unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].state, pg_task_scheduler::AttemptState::Open);

    // Complete the task with its own installation's lease, then prove the completion is
    // visible only to that lease: the other installation's lease still reads false.
    store::complete(&mut conn2, &lease2).await.unwrap();
    assert!(store::completed_by(&mut conn2, &lease2).await.unwrap());
    assert!(!store::completed_by(&mut conn2, &lease1).await.unwrap());

    db1.cleanup().await;
    db2.cleanup().await;
}

#[tokio::test]
async fn complete_marks_done_and_closes_attempt() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    store::complete(&mut conn, &c.lease).await.unwrap();
    let t = store::task(&mut conn, c.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    // Finished carries completed_at and no lock fields.
    assert!(matches!(
        t.state,
        TaskState::Finished {
            status: TerminalStatus::Done,
            ..
        }
    ));
    let a = store::attempts(&mut conn, c.lease.task_id()).await.unwrap();
    assert_eq!(common::outcome(&a[0]), Some("done"));
    db.cleanup().await;
}

/// The worker's heartbeat waits at most `lock_wait` for the row lock, so a heartbeat left
/// behind by a dropped keeper cannot outlast the lease waiting.
#[tokio::test]
async fn bounded_heartbeat_gives_up_when_its_lock_wait_exceeds_the_bound() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut holder = db.pool.get().await.unwrap();
    holder
        .batch_execute(&format!(
            "BEGIN; SELECT 1 FROM queue_tasks WHERE id = {} FOR UPDATE",
            c.lease.task_id().0
        ))
        .await
        .unwrap();
    let mut conn = db.pool.get().await.unwrap();
    let stop = CancellationToken::new();
    let beat = store::heartbeat_bounded(
        &mut conn,
        &c.lease,
        common::lease(Duration::from_secs(60)),
        Duration::from_millis(100),
        &stop,
    );
    let r = tokio::time::timeout(Duration::from_secs(1), beat)
        .await
        .expect("the heartbeat waited past its lock bound");
    assert!(
        // Both timeouts are `lock_wait`; the statement's starts first, so it usually fires.
        matches!(&r, Err(SchedulerError::Database(e))
            if ["statement timeout", "lock timeout"].iter().any(|t| e.to_string().contains(t))),
        "{r:?}"
    );
    holder.batch_execute("ROLLBACK").await.unwrap();
    db.cleanup().await;
}

/// The heartbeat's budget never raises a stricter timeout the host set on the session.
#[tokio::test]
async fn bounded_heartbeat_respects_a_stricter_session_timeout() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut holder = db.pool.get().await.unwrap();
    holder
        .batch_execute(&format!(
            "BEGIN; SELECT 1 FROM queue_tasks WHERE id = {} FOR UPDATE",
            c.lease.task_id().0
        ))
        .await
        .unwrap();
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute("SET lock_timeout = '30ms'; SET statement_timeout = '30ms'")
        .await
        .unwrap();
    let stop = CancellationToken::new();
    let beat = store::heartbeat_bounded(
        &mut conn,
        &c.lease,
        common::lease(Duration::from_secs(60)),
        Duration::from_secs(2),
        &stop,
    );
    let r = tokio::time::timeout(Duration::from_millis(500), beat)
        .await
        .expect("the heartbeat waited past the host's stricter timeout");
    assert!(matches!(r, Err(SchedulerError::Database(_))), "{r:?}");
    // Errors if either session value changed.
    conn.batch_execute(
        "DO $$ BEGIN IF current_setting('lock_timeout') <> '30ms' \
         OR current_setting('statement_timeout') <> '30ms' \
         THEN RAISE EXCEPTION 'session timeouts changed'; END IF; END $$",
    )
    .await
    .unwrap();
    holder.batch_execute("ROLLBACK").await.unwrap();
    db.cleanup().await;
}

/// `set_timeouts` (via the heartbeat) applies its budget over a disabled (0) or larger host
/// value and keeps a smaller non-zero one, for each of the three timeouts; the transaction-local
/// setting ends with the transaction. The lease (60 s) is longer than the 2 s budget.
#[tokio::test]
async fn set_timeouts_keeps_a_stricter_host_value() {
    #[derive(diesel::QueryableByName)]
    struct Seen {
        #[diesel(sql_type = diesel::sql_types::Text)]
        lock: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        statement: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        idle: String,
    }
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut admin = db.pool.get().await.unwrap();
    admin
        .batch_execute(
            "CREATE TABLE seen (lock text, statement text, idle text); \
             CREATE FUNCTION record() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
               INSERT INTO seen VALUES (current_setting('lock_timeout'), \
                 current_setting('statement_timeout'), \
                 current_setting('idle_in_transaction_session_timeout')); \
               RETURN NEW; END $$; \
             CREATE TRIGGER record BEFORE UPDATE ON queue_tasks \
               FOR EACH ROW EXECUTE FUNCTION record()",
        )
        .await
        .unwrap();
    // (host setting in ms, inside the transaction, the host value shown again afterwards)
    for (host, inside, after) in [
        ("0", "2s", "0"),
        ("30", "30ms", "30ms"),
        ("600000", "2s", "10min"),
    ] {
        let pool = db.pool_with_options(
            1,
            &format!(
                "-c lock_timeout={host} -c statement_timeout={host} \
                 -c idle_in_transaction_session_timeout={host}"
            ),
        );
        let mut conn = pool.get().await.unwrap();
        admin.batch_execute("DELETE FROM seen").await.unwrap();
        store::heartbeat_bounded(
            &mut conn,
            &c.lease,
            common::lease(Duration::from_secs(60)),
            Duration::from_secs(2),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        let seen = diesel::sql_query("SELECT lock, statement, idle FROM seen")
            .get_result::<Seen>(&mut admin)
            .await
            .unwrap();
        for (name, v) in [
            ("lock", &seen.lock),
            ("statement", &seen.statement),
            ("idle", &seen.idle),
        ] {
            assert_eq!(v, inside, "{name} with host {host}");
        }
        let now = diesel::sql_query(
            "SELECT current_setting('lock_timeout') AS lock, \
             current_setting('statement_timeout') AS statement, \
             current_setting('idle_in_transaction_session_timeout') AS idle",
        )
        .get_result::<Seen>(&mut conn)
        .await
        .unwrap();
        assert_eq!(
            [&now.lock, &now.statement, &now.idle],
            [after, after, after],
            "after, host {host}"
        );
    }
    db.cleanup().await;
}

/// A heartbeat whose dispatch has ended renews nothing.
#[tokio::test]
async fn cancelled_heartbeat_does_not_renew() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    let stop = CancellationToken::new();
    stop.cancel();
    let r = store::heartbeat_bounded(
        &mut conn,
        &c.lease,
        common::lease(Duration::from_secs(120)),
        Duration::from_secs(1),
        &stop,
    )
    .await;
    lost(r, &c.lease);
    let t = store::task(&mut conn, c.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(t.state, TaskState::Running { locked_until, .. } if locked_until == c.locked_until),
        "{:?} vs claimed {}",
        t.state,
        c.locked_until
    );
    db.cleanup().await;
}

#[tokio::test]
async fn heartbeat_extends_lease() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    let until = store::heartbeat(&mut conn, &c.lease, common::lease(Duration::from_secs(120)))
        .await
        .unwrap();
    assert!(until > c.locked_until);
    db.cleanup().await;
}

#[tokio::test]
async fn retry_writes_the_error_row() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    store::retry(&mut conn, &c.lease, "first", Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_task_errors \
             WHERE task_id = {} AND last_error = 'first'",
            c.lease.task_id().0
        ))
        .await,
        1
    );
    db.cleanup().await;
}

#[tokio::test]
async fn a_second_retry_replaces_the_error_row() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    store::retry(&mut conn, &c.lease, "first", Duration::ZERO)
        .await
        .unwrap();
    let c2 = claim_one(&mut conn).await.unwrap();
    store::retry(&mut conn, &c2.lease, "second", Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_task_errors WHERE task_id = {}",
            c.lease.task_id().0
        ))
        .await,
        1
    );
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_task_errors \
             WHERE task_id = {} AND last_error = 'second'",
            c.lease.task_id().0
        ))
        .await,
        1
    );
    db.cleanup().await;
}

#[tokio::test]
async fn retry_requeues_with_db_time_delay_then_dies() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    let out = store::retry(&mut conn, &c.lease, "boom", Duration::from_secs(2))
        .await
        .unwrap();
    let RetryOutcome::Queued { due_at } = out else {
        panic!("expected Queued, got {out:?}");
    };
    assert!(due_at - c.claimed_at >= chrono::Duration::seconds(2));
    let t = store::task(&mut conn, c.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), TaskStatus::Queued);
    assert_eq!(t.last_error.as_deref(), Some("boom"));
    let a = store::attempts(&mut conn, c.lease.task_id()).await.unwrap();
    assert_eq!(common::outcome(&a[0]), Some("retry"));

    diesel::sql_query("UPDATE queue_tasks SET due_at = now()")
        .execute(&mut conn)
        .await
        .unwrap();
    let c2 = claim_one(&mut conn).await.unwrap();
    assert_eq!(c2.lease.attempt_no(), AttemptNo::try_from(2u32).unwrap());
    let out = store::retry(&mut conn, &c2.lease, "boom2", Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(out, RetryOutcome::Dead);
    let t = store::task(&mut conn, c.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), TaskStatus::Dead); // Finished carries completed_at
    let a = store::attempts(&mut conn, c.lease.task_id()).await.unwrap();
    assert_eq!(common::outcome(&a[1]), Some("dead"));
    db.cleanup().await;
}

#[tokio::test]
async fn fail_permanently_marks_dead() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    store::fail_permanently(&mut conn, &c.lease, "bad input")
        .await
        .unwrap();
    let t = store::task(&mut conn, c.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), TaskStatus::Dead);
    let a = store::attempts(&mut conn, c.lease.task_id()).await.unwrap();
    assert_eq!(common::outcome(&a[0]), Some("dead"));
    assert_eq!(common::error_of(&a[0]), Some("bad input"));
    db.cleanup().await;
}

#[tokio::test]
async fn fail_permanently_with_a_nul_is_recorded() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    store::fail_permanently(&mut conn, &c.lease, "bad\0news")
        .await
        .unwrap();
    let t = store::task(&mut conn, c.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), TaskStatus::Dead);
    assert_eq!(t.last_error.as_deref(), Some("bad\\0news"));
    let a = store::attempts(&mut conn, c.lease.task_id()).await.unwrap();
    assert_eq!(common::outcome(&a[0]), Some("dead"));
    db.cleanup().await;
}

#[tokio::test]
async fn retry_with_a_nul_is_recorded() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    store::retry(&mut conn, &c.lease, "bad\0news", Duration::from_secs(2))
        .await
        .unwrap();
    let t = store::task(&mut conn, c.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.last_error.as_deref(), Some("bad\\0news"));
    let a = store::attempts(&mut conn, c.lease.task_id()).await.unwrap();
    assert_eq!(common::outcome(&a[0]), Some("retry"));
    assert_eq!(common::error_of(&a[0]), Some("bad\\0news"));
    db.cleanup().await;
}

#[tokio::test]
async fn every_transition_fails_after_hard_lease_expiry() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    db.expire_lease(c.lease.task_id()).await;
    let mut conn = db.pool.get().await.unwrap();
    let l = &c.lease;
    lost(
        store::heartbeat(&mut conn, l, common::lease(Duration::from_secs(60))).await,
        l,
    );
    lost(store::complete(&mut conn, l).await, l);
    lost(
        store::retry(&mut conn, l, "e", Duration::from_secs(1)).await,
        l,
    );
    lost(store::fail_permanently(&mut conn, l, "e").await, l);
    lost(
        conn.transaction(async |t| store::lock_owned(t, l).await)
            .await,
        l,
    );
    let t = store::task(&mut conn, l.task_id()).await.unwrap().unwrap();
    assert_eq!(t.state.status(), TaskStatus::Running);
    db.cleanup().await;
}

#[tokio::test]
async fn stale_token_cannot_complete_after_reclaim() {
    let db = TestDb::new().await;
    let old = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    store::release(&mut conn, &old.lease).await.unwrap();
    // Same worker reclaims, so the old lease differs from the new one only by token.
    let new = store::claim(
        &mut conn,
        old.lease.worker_id(),
        &pg_task_scheduler::QueueName::default(),
        &names(),
        NonZeroU32::new(1).unwrap(),
        common::lease(Duration::from_secs(60)),
    )
    .await
    .unwrap()
    .ready
    .pop()
    .unwrap();
    assert_eq!(new.lease.worker_id(), old.lease.worker_id());
    assert_eq!(new.lease.lock_token(), LockToken(2));
    lost(store::complete(&mut conn, &old.lease).await, &old.lease);
    store::complete(&mut conn, &new.lease).await.unwrap();
    db.cleanup().await;
}

#[tokio::test]
async fn db_contained_effect_commits_atomically() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    diesel::sql_query("CREATE TABLE effects (n INT)")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.transaction::<_, SchedulerError, _>(async |tx| {
        store::lock_owned(tx, &c.lease).await?;
        diesel::sql_query("INSERT INTO effects VALUES (1)")
            .execute(tx)
            .await?;
        store::complete(tx, &c.lease).await
    })
    .await
    .unwrap();
    assert_eq!(db.scalar("SELECT count(*) AS n FROM effects").await, 1);
    let t = store::task(&mut conn, c.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), TaskStatus::Done);
    db.cleanup().await;
}

#[tokio::test]
async fn db_contained_failure_rolls_back_effect_and_completion() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    diesel::sql_query("CREATE TABLE effects (n INT)")
        .execute(&mut conn)
        .await
        .unwrap();
    let r = conn
        .transaction::<(), SchedulerError, _>(async |tx| {
            store::lock_owned(tx, &c.lease).await?;
            diesel::sql_query("INSERT INTO effects VALUES (1)")
                .execute(tx)
                .await?;
            Err(SchedulerError::Invariant("handler failed"))
        })
        .await;
    assert!(r.is_err());
    assert_eq!(db.scalar("SELECT count(*) AS n FROM effects").await, 0);
    let t = store::task(&mut conn, c.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), TaskStatus::Running);
    assert_eq!(t.lock_token, c.lease.lock_token());
    db.cleanup().await;
}

#[tokio::test]
async fn stale_worker_cannot_emit_outbox_command() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    db.expire_lease(c.lease.task_id()).await;
    let mut conn = db.pool.get().await.unwrap();
    lost(
        store::complete_with_outbox(&mut conn, &c.lease, &cmd("ck")).await,
        &c.lease,
    );
    assert_eq!(db.scalar("SELECT count(*) AS n FROM queue_outbox").await, 0);
    db.cleanup().await;
}

#[tokio::test]
async fn largest_command_key_is_stored() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    // Fixed-seed xorshift64 so the key is high-entropy (incompressible) yet deterministic.
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut key = String::new();
    while key.len() < 2048 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let ch = match x % 4 {
            0 => char::from_u32(0x21 + u32::try_from((x >> 8) % 94).unwrap()).unwrap(),
            1 => char::from_u32(0xA1 + u32::try_from((x >> 8) % 0x500).unwrap()).unwrap(),
            2 => char::from_u32(0x4E00 + u32::try_from((x >> 8) % 0x2000).unwrap()).unwrap(),
            _ => char::from_u32(0x1F300 + u32::try_from((x >> 8) % 0x300).unwrap()).unwrap(),
        };
        if key.len() + ch.len_utf8() <= 2048 {
            key.push(ch);
        } else {
            key.push('a');
        }
    }
    assert_eq!(key.len(), 2048);
    let mut conn = db.pool.get().await.unwrap();
    store::complete_with_outbox(&mut conn, &c.lease, &cmd(&key))
        .await
        .unwrap();
    db.cleanup().await;
}

/// Task A, keyed `r`, completes with command `ns:{A}`. Retention deletes A, then `r` is
/// enqueued again and claimed as B. Returns A's id and B's claim.
async fn reuse_key_after_retention(conn: &mut AsyncPgConnection) -> (TaskId, ClaimedTask) {
    enqueue_key(conn, "r").await;
    let a = claim_one(conn).await.unwrap();
    let a_id = a.lease.task_id();
    store::complete_with_outbox(conn, &a.lease, &cmd(&format!("ns:{}", a_id.0)))
        .await
        .unwrap();
    conn.batch_execute(&format!("DELETE FROM queue_tasks WHERE id = {}", a_id.0))
        .await
        .unwrap();
    enqueue_key(conn, "r").await;
    (a_id, claim_one(conn).await.unwrap())
}

#[tokio::test]
async fn reused_key_after_retention_emits_its_own_command() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let (_, b) = reuse_key_after_retention(&mut conn).await;
    let key = format!("ns:{}", b.lease.task_id().0);
    store::complete_with_outbox(&mut conn, &b.lease, &cmd(&key))
        .await
        .unwrap();
    assert_eq!(db.scalar("SELECT count(*) AS n FROM queue_outbox").await, 2);
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_outbox_pending")
            .await,
        2
    );
    db.cleanup().await;
}

#[tokio::test]
async fn reused_key_with_the_old_command_key_conflicts() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let (a, b) = reuse_key_after_retention(&mut conn).await;
    let a_key = format!("ns:{}", a.0);
    match store::complete_with_outbox(&mut conn, &b.lease, &cmd(&a_key)).await {
        Err(SchedulerError::OutboxConflict { command_key }) => {
            assert_eq!(command_key.as_str(), a_key);
        }
        other => panic!("expected OutboxConflict, got {other:?}"),
    }
    let t = store::task(&mut conn, b.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), TaskStatus::Running);
    assert_eq!(db.scalar("SELECT count(*) AS n FROM queue_outbox").await, 1);
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_outbox_pending")
            .await,
        1
    );
    db.cleanup().await;
}

#[tokio::test]
async fn command_key_collision_across_tasks_fails() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    enqueue_key(&mut conn, "k1").await;
    let c1 = claim_one(&mut conn).await.unwrap();
    store::complete_with_outbox(&mut conn, &c1.lease, &cmd("k"))
        .await
        .unwrap();
    enqueue_key(&mut conn, "k2").await;
    let c2 = claim_one(&mut conn).await.unwrap();
    match store::complete_with_outbox(&mut conn, &c2.lease, &cmd("k")).await {
        Err(SchedulerError::OutboxConflict { command_key }) => {
            assert_eq!(command_key.as_str(), "k");
        }
        other => panic!("expected OutboxConflict, got {other:?}"),
    }
    let t = store::task(&mut conn, c2.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), TaskStatus::Running);
    assert_eq!(db.scalar("SELECT count(*) AS n FROM queue_outbox").await, 1);
    db.cleanup().await;
}

/// The conflict leaves the host transaction through `?`, so the business write rolls back
/// with the completion, and the incumbent command is untouched.
#[tokio::test]
async fn outbox_conflict_after_a_business_write_rolls_back_the_host_transaction() {
    let db = TestDb::new().await;
    db.install("CREATE TABLE biz (id int)").await;
    let mut conn = db.pool.get().await.unwrap();
    enqueue_key(&mut conn, "incumbent").await;
    let incumbent = claim_one(&mut conn).await.unwrap();
    let mut first = cmd("k");
    first.payload = json!({"v": 1});
    store::complete_with_outbox(&mut conn, &incumbent.lease, &first)
        .await
        .unwrap();
    enqueue_key(&mut conn, "host").await;
    let c = claim_one(&mut conn).await.unwrap();
    let r = conn
        .transaction::<(), SchedulerError, _>(async |t| {
            t.batch_execute("INSERT INTO biz VALUES (1)").await?;
            store::lock_owned(t, &c.lease).await?;
            store::complete_with_outbox(t, &c.lease, &cmd("k")).await?;
            Ok(())
        })
        .await;
    match r {
        Err(SchedulerError::OutboxConflict { command_key }) => {
            assert_eq!(command_key.as_str(), "k");
        }
        other => panic!("expected OutboxConflict, got {other:?}"),
    }
    assert_eq!(db.scalar("SELECT count(*) AS n FROM biz").await, 0);
    let t = store::task(&mut conn, c.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), TaskStatus::Running);
    assert_eq!(
        db.scalar(
            "SELECT count(*) AS n FROM queue_outbox o \
             JOIN queue_outbox_payloads p ON p.outbox_id = o.id \
             JOIN queue_outbox_pending q ON q.outbox_id = o.id \
             WHERE o.command_key = 'k' AND p.payload = '{\"v\": 1}'::jsonb",
        )
        .await,
        1
    );
    assert_eq!(db.scalar("SELECT count(*) AS n FROM queue_outbox").await, 1);
    db.cleanup().await;
}

/// The second completion's insert waits for the first's transaction, then finds the key
/// committed and reports the conflict instead of a unique violation.
#[tokio::test]
async fn concurrent_completions_with_one_command_key_conflict_after_commit() {
    let db = TestDb::new().await;
    let mut setup = db.pool.get().await.unwrap();
    enqueue_key(&mut setup, "a").await;
    let a = claim_one(&mut setup).await.unwrap();
    enqueue_key(&mut setup, "b").await;
    let b = claim_one(&mut setup).await.unwrap();
    drop(setup);

    let mut one = db.pool.get().await.unwrap();
    let (completed_tx, completed_rx) = tokio::sync::oneshot::channel();
    let (commit_tx, commit_rx) = tokio::sync::oneshot::channel();
    let first = tokio::spawn(async move {
        one.transaction::<(), SchedulerError, _>(async move |t| {
            store::complete_with_outbox(t, &a.lease, &cmd("k")).await?;
            completed_tx.send(()).unwrap();
            commit_rx.await.unwrap();
            Ok(())
        })
        .await
    });
    completed_rx.await.unwrap();

    let mut two = db.pool.get().await.unwrap();
    let pid = common::backend_pid(&mut two).await;
    let second =
        tokio::spawn(
            async move { store::complete_with_outbox(&mut two, &b.lease, &cmd("k")).await },
        );
    db.wait_until_lock_blocked(pid).await;
    commit_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), first)
        .await
        .expect("the first completion did not commit")
        .unwrap()
        .unwrap();
    let r = tokio::time::timeout(Duration::from_secs(5), second)
        .await
        .expect("the second completion did not finish")
        .unwrap();
    match r {
        Err(SchedulerError::OutboxConflict { command_key }) => {
            assert_eq!(command_key.as_str(), "k");
        }
        other => panic!("expected OutboxConflict, got {other:?}"),
    }
    db.cleanup().await;
}

#[tokio::test]
async fn completion_marks_its_outbox_row_pending() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    store::complete_with_outbox(&mut conn, &c.lease, &cmd("ck"))
        .await
        .unwrap();
    assert_eq!(db.scalar("SELECT count(*) AS n FROM queue_outbox").await, 1);
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_outbox_pending p \
             JOIN queue_outbox o ON o.id = p.outbox_id \
             WHERE o.task_id = {} AND o.command_key = 'ck'",
            c.lease.task_id().0
        ))
        .await,
        1
    );
    db.cleanup().await;
}

#[tokio::test]
async fn completed_by_detects_own_completion() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    let stale = c.lease.clone();
    store::release(&mut conn, &c.lease).await.unwrap();
    let current = claim_one(&mut conn).await.unwrap();
    assert!(
        !store::completed_by(&mut conn, &current.lease)
            .await
            .unwrap()
    );
    store::complete(&mut conn, &current.lease).await.unwrap();
    assert!(
        store::completed_by(&mut conn, &current.lease)
            .await
            .unwrap()
    );
    assert!(!store::completed_by(&mut conn, &stale).await.unwrap());
    db.cleanup().await;
}

#[tokio::test]
async fn release_requeues_and_refunds_the_attempt() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    store::release(&mut conn, &c.lease).await.unwrap();
    let t = store::task(&mut conn, c.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), TaskStatus::Queued);
    assert_eq!(t.attempts, 0);
    assert_eq!(t.due_at, c.due_at); // keeps its place in line
    assert_eq!(t.lock_token, c.lease.lock_token());
    assert!(t.last_error.is_none()); // Queued carries no lock fields
    let a = store::attempts(&mut conn, c.lease.task_id()).await.unwrap();
    assert_eq!(a.len(), 1);
    assert_eq!(common::outcome(&a[0]), Some("released"));
    assert!(common::error_of(&a[0]).is_none());
    // The next claim reuses attempt_no 1 under a new token.
    let again = claim_one(&mut conn).await.unwrap();
    assert_eq!(
        (again.lease.attempt_no(), again.lease.lock_token()),
        (AttemptNo::FIRST, LockToken(2))
    );
    db.cleanup().await;
}

#[tokio::test]
async fn release_with_stale_or_expired_lease_is_lost_ownership() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    let stale = c.lease.clone();
    store::release(&mut conn, &c.lease).await.unwrap();
    let current = claim_one(&mut conn).await.unwrap();
    lost(store::release(&mut conn, &stale).await, &stale);
    db.expire_lease(current.lease.task_id()).await;
    lost(
        store::release(&mut conn, &current.lease).await,
        &current.lease,
    );
    let t = store::task(&mut conn, current.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((t.state.status(), t.attempts), (TaskStatus::Running, 1));
    db.cleanup().await;
}

#[derive(diesel::QueryableByName)]
struct At {
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    t0: chrono::DateTime<chrono::Utc>,
}

#[derive(diesel::QueryableByName)]
struct Times {
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    started_at: chrono::DateTime<chrono::Utc>,
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    finished_at: chrono::DateTime<chrono::Utc>,
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    completed_at: chrono::DateTime<chrono::Utc>,
}

/// A retry's `due_at` counts its delay from the statement, not from the caller's transaction start.
#[tokio::test]
async fn retry_due_at_counts_from_the_call_not_the_transaction() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    let (t0, outcome) = conn
        .transaction::<_, SchedulerError, _>(async |t| {
            diesel::sql_query("SELECT pg_sleep(0.2)").execute(t).await?;
            let t0 = diesel::sql_query("SELECT clock_timestamp() AS t0")
                .get_result::<At>(t)
                .await?
                .t0;
            let o = store::retry(t, &c.lease, "e", Duration::from_millis(100)).await?;
            Ok((t0, o))
        })
        .await
        .unwrap();
    let RetryOutcome::Queued { due_at } = outcome else {
        panic!("{outcome:?}");
    };
    assert!(
        due_at >= t0 + chrono::Duration::milliseconds(100),
        "due_at {due_at} t0 {t0}"
    );
    db.cleanup().await;
}

/// A transition in a transaction older than the claim records one time, after the claim.
#[tokio::test]
async fn a_transition_in_an_older_transaction_records_one_time_after_the_claim() {
    let db = TestDb::new().await;
    let mut a = db.pool.get().await.unwrap();
    let mut b = db.pool.get().await.unwrap();
    enqueue_key(&mut b, "k").await;
    let lease = a
        .transaction::<_, SchedulerError, _>(async |t| {
            diesel::sql_query("SELECT pg_sleep(0.2)").execute(t).await?;
            let c = claim_one(&mut b).await.unwrap();
            store::complete(t, &c.lease).await?;
            Ok(c.lease)
        })
        .await
        .unwrap();
    let mut conn = db.pool.get().await.unwrap();
    let r = diesel::sql_query(
        "SELECT a.started_at, a.finished_at, t.completed_at FROM queue_tasks t \
         JOIN queue_task_attempts a ON a.task_id = t.id WHERE t.id = $1",
    )
    .bind::<diesel::sql_types::BigInt, _>(lease.task_id().0)
    .get_result::<Times>(&mut conn)
    .await
    .unwrap();
    assert_eq!(r.completed_at, r.finished_at);
    assert!(
        r.finished_at >= r.started_at,
        "{} < {}",
        r.finished_at,
        r.started_at
    );
    db.cleanup().await;
}

#[tokio::test]
async fn closing_a_closed_attempt_is_an_invariant() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut other = db.pool.get().await.unwrap();
    diesel::sql_query(
        "UPDATE queue_task_attempts SET finished_at = statement_timestamp(), \
         outcome = 'released' WHERE task_id = $1",
    )
    .bind::<diesel::sql_types::BigInt, _>(c.lease.task_id())
    .execute(&mut other)
    .await
    .unwrap();
    let mut conn = db.pool.get().await.unwrap();
    let r = store::complete(&mut conn, &c.lease).await;
    assert!(matches!(r, Err(SchedulerError::Invariant(_))), "{r:?}");
    let t = store::task(&mut conn, c.lease.task_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), TaskStatus::Running);
    let a = store::attempts(&mut conn, c.lease.task_id()).await.unwrap();
    assert_eq!(common::outcome(&a[0]), Some("released"));
    db.cleanup().await;
}

#[derive(diesel::QueryableByName)]
struct Finished {
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    finished_at: chrono::DateTime<chrono::Utc>,
}

/// A positive delay below one microsecond rounds up, so the retry is not immediate.
#[tokio::test]
async fn a_sub_microsecond_retry_delay_is_not_immediate() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    let out = store::retry(&mut conn, &c.lease, "e", Duration::from_nanos(500))
        .await
        .unwrap();
    let RetryOutcome::Queued { due_at } = out else {
        panic!("{out:?}");
    };
    let f = diesel::sql_query("SELECT finished_at FROM queue_task_attempts")
        .get_result::<Finished>(&mut conn)
        .await
        .unwrap();
    assert_eq!(due_at - f.finished_at, chrono::Duration::microseconds(1));
    db.cleanup().await;
}

/// Shutdown drops transaction futures. A connection whose transaction future was dropped must
/// not come back from the pool inside that transaction: the next borrower's writes would sit
/// uncommitted in it. Nor may its locks wait for a next borrower, which may never come after a
/// shutdown. `pool` must hold at most one connection, so the second `acquire` cannot be served by
/// another one.
async fn assert_a_dropped_transaction_is_not_reused<P: SchedulerPool>(db: &TestDb, pool: P) {
    let mut conn = pool.acquire().await.unwrap();
    let pid = common::backend_pid(&mut conn).await;
    let mut lock = db.lock_table("queue_workers").await;
    let transaction = conn.transaction::<(), diesel::result::Error, _>(async |c| {
        enqueue_key(c, "abandoned").await;
        c.batch_execute("SELECT count(*) FROM queue_workers").await
    });
    // `select!` drops the transaction future once the backend waits on the lock.
    tokio::select! {
        _ = transaction => panic!("the transaction ended before it blocked"),
        () = db.wait_until_lock_blocked(pid) => {}
    }
    lock.batch_execute("COMMIT").await.unwrap();
    drop(conn);
    let session = format!("SELECT count(*) AS n FROM pg_stat_activity WHERE pid = {pid}");
    tokio::time::timeout(Duration::from_secs(5), async {
        while db.scalar(&session).await > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the pool kept the abandoned transaction open");

    let mut conn = tokio::time::timeout(Duration::from_secs(5), pool.acquire())
        .await
        .expect("the pool never returned a connection")
        .unwrap();
    enqueue_key(&mut conn, "next").await;
    // `db.pool` is a separate connection, so it sees only what was committed.
    let stored =
        |key: &str| format!("SELECT count(*) AS n FROM queue_tasks WHERE task_key = '{key}'");
    assert_eq!(
        db.scalar(&stored("next")).await,
        1,
        "the next borrower's enqueue was not committed"
    );
    assert_eq!(
        db.scalar(&stored("abandoned")).await,
        0,
        "the abandoned transaction's write was committed"
    );
    let depth =
        AnsiTransactionManager::transaction_manager_status_mut(&mut *conn).transaction_depth();
    assert!(matches!(depth, Ok(None)), "{depth:?}");
}

#[tokio::test]
async fn a_dropped_transaction_is_not_reused() {
    let db = TestDb::new().await;
    let pool = db.sized_pool(1);
    assert_a_dropped_transaction_is_not_reused(&db, pool.clone()).await;
    pool.close();
    db.cleanup().await;
}

#[cfg(feature = "bb8")]
#[tokio::test]
async fn a_dropped_transaction_is_not_reused_by_bb8() {
    let db = TestDb::new().await;
    let pool = diesel_async::pooled_connection::bb8::Pool::builder()
        .max_size(1)
        .build(db.manager())
        .await
        .unwrap();
    assert_a_dropped_transaction_is_not_reused(&db, pool).await;
    db.cleanup().await;
}

/// A transition given a budget bounds even its first read: with the task table locked, it fails
/// within the budget instead of waiting for the lock.
#[tokio::test]
async fn complete_within_waits_at_most_its_budget() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    let mut lock = db.lock_table("queue_tasks").await;
    let started = std::time::Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        store::complete_within(&mut conn, &c.lease, Some(Duration::from_millis(200))),
    )
    .await
    .expect("complete_within ignored its budget");
    assert!(result.is_err(), "{result:?}");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
    lock.batch_execute("COMMIT").await.unwrap();
    drop(conn);
    db.cleanup().await;
}

/// The lease keeper's heartbeat bounds its first read by `lock_wait` too.
#[tokio::test]
async fn heartbeat_bounded_waits_at_most_lock_wait_for_a_locked_table() {
    let db = TestDb::new().await;
    let c = claimed(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    let mut lock = db.lock_table("queue_tasks").await;
    let started = std::time::Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        store::heartbeat_bounded(
            &mut conn,
            &c.lease,
            common::lease(Duration::from_secs(60)),
            Duration::from_millis(200),
            &CancellationToken::new(),
        ),
    )
    .await
    .expect("heartbeat_bounded ignored lock_wait");
    assert!(result.is_err(), "{result:?}");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
    lock.batch_execute("COMMIT").await.unwrap();
    drop(conn);
    db.cleanup().await;
}

/// Dead-lettering a poisoned claim, given a budget, ends within it with the table locked.
#[tokio::test]
async fn dead_letter_within_waits_at_most_its_budget() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    // A 300-character key violates the CHECK; dropping it first simulates a hand-edited
    // database, as the claim tests do.
    db.drop_constraint("queue_tasks", "queue_tasks_task_key_identifier")
        .await;
    db.scalar(
        "WITH t AS (INSERT INTO queue_tasks (task_key, task_name) \
         VALUES (repeat('x', 300), 'email') RETURNING id), p AS (\
         INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t) \
         SELECT id AS n FROM t",
    )
    .await;
    let mut batch = store::claim(
        &mut conn,
        &WorkerId::generate(),
        &pg_task_scheduler::QueueName::default(),
        &names(),
        NonZeroU32::new(1).unwrap(),
        common::lease(Duration::from_secs(60)),
    )
    .await
    .unwrap();
    let poisoned = batch.poisoned.pop().expect("a poisoned claim");
    let mut lock = db.lock_table("queue_tasks").await;
    let started = std::time::Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        store::dead_letter_within(&mut conn, &poisoned, Some(Duration::from_millis(200))),
    )
    .await
    .expect("dead_letter_within ignored its budget");
    assert!(result.is_err(), "{result:?}");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
    lock.batch_execute("COMMIT").await.unwrap();
    drop(conn);
    db.cleanup().await;
}

#[tokio::test]
async fn replay_clears_an_error_committed_while_it_waits_for_the_task() {
    let db = TestDb::new().await;
    let mut setup = db.pool.get().await.unwrap();
    enqueue_key(&mut setup, "replay-race").await;
    let id = pg_task_scheduler::TaskId(db.scalar("SELECT id AS n FROM queue_tasks").await);
    store::cancel(
        &mut setup,
        id,
        &"op".try_into().unwrap(),
        &"stop".try_into().unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_task_errors")
            .await,
        0
    );
    drop(setup);

    let mut a = db.pool.get().await.unwrap();
    let (failed_tx, failed_rx) = tokio::sync::oneshot::channel();
    let (commit_tx, commit_rx) = tokio::sync::oneshot::channel();
    let a = tokio::spawn(async move {
        a.transaction::<(), SchedulerError, _>(async move |t| {
            assert!(
                pg_task_scheduler::replay(
                    t,
                    id,
                    &"op".try_into().unwrap(),
                    &"again".try_into().unwrap()
                )
                .await?
            );
            common::claim_and_fail_in_transaction(t, "email", "boom").await;
            failed_tx.send(()).unwrap();
            commit_rx.await.unwrap();
            Ok(())
        })
        .await
    });
    failed_rx.await.unwrap();

    let mut b = db.pool.get().await.unwrap();
    let b_pid = common::backend_pid(&mut b).await;
    let waiting = tokio::spawn(async move {
        assert!(
            pg_task_scheduler::replay(
                &mut b,
                id,
                &"op".try_into().unwrap(),
                &"concurrent".try_into().unwrap()
            )
            .await
            .unwrap()
        );
    });
    db.wait_until_lock_blocked(b_pid).await;
    commit_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), a)
        .await
        .expect("the first replay transaction did not commit")
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("the waiting replay did not finish")
        .unwrap();

    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_tasks WHERE status = 'queued'")
            .await,
        1
    );
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_task_errors")
            .await,
        0
    );
    db.cleanup().await;
}
