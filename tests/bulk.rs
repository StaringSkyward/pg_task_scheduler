mod common;

use std::num::NonZeroU32;
use std::time::Duration;

use common::TestDb;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::SimpleAsyncConnection;
use pg_task_scheduler::QueueName;
use pg_task_scheduler::SchedulerError;
use pg_task_scheduler::TaskId;
use pg_task_scheduler::TaskName;
use pg_task_scheduler::WorkerId;
use pg_task_scheduler::store::BULK_BUDGET;
use pg_task_scheduler::store::BulkAction;
use pg_task_scheduler::store::BulkFilter;
use pg_task_scheduler::store::BulkOutcome;
use pg_task_scheduler::store::BulkStop;
use pg_task_scheduler::store::CancelOutcome;
use pg_task_scheduler::store::Count;
use pg_task_scheduler::store::ErrorFilter;
use pg_task_scheduler::store::{self};

fn filter(name: &str) -> BulkFilter {
    BulkFilter {
        task_name: TaskName::try_from(name).unwrap(),
        queue: None,
    }
}

async fn run_bulk(
    conn: &mut AsyncPgConnection,
    action: &BulkAction,
    filter: &BulkFilter,
    operator: &pg_task_scheduler::OperatorName,
    reason: &pg_task_scheduler::ActionReason,
    budget: Duration,
) -> Result<(i64, BulkOutcome), SchedulerError> {
    let id = store::start_bulk(conn, action, filter, operator, reason).await?;
    let out = store::resume_bulk(conn, id, budget).await?.unwrap();
    Ok((id, out))
}

/// Insert `n` rows named `name` in `status` (terminal statuses need `completed_at`).
async fn insert_many(db: &TestDb, name: &str, status: &str, err: &str, n: i64) {
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute(&format!(
        "{}; INSERT INTO queue_task_errors (task_id, last_error) \
         SELECT id, '{err}' FROM queue_tasks \
         WHERE task_key LIKE '{name}-{status}-{err}-%'",
        common::with_payloads(&format!(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             SELECT '{name}-{status}-{err}-' || g, '{name}', '{status}', \
                    CASE WHEN '{status}' IN ('queued','running') THEN NULL ELSE now() END \
             FROM generate_series(1, {n}) g"
        ))
    ))
    .await
    .unwrap();
}

async fn count(db: &TestDb, name: &str, status: &str) -> i64 {
    db.scalar(&format!(
        "SELECT count(*) AS n FROM queue_tasks WHERE task_name = '{name}' AND status = '{status}'"
    ))
    .await
}

#[tokio::test]
async fn cancel_matching_cancels_queued_and_running_of_that_name_only() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    insert_many(&db, "a", "queued", "", 3).await;
    insert_many(&db, "b", "queued", "", 2).await;
    let claimed = store::claim(
        &mut conn,
        &WorkerId::generate(),
        &QueueName::default(),
        &[pg_task_scheduler::TaskName::try_from("a").unwrap()],
        NonZeroU32::new(1).unwrap(),
        common::lease(Duration::from_secs(60)),
    )
    .await
    .unwrap()
    .ready;
    assert_eq!(claimed.len(), 1);

    let (id, out) = run_bulk(
        &mut conn,
        &BulkAction::Cancel,
        &filter("a"),
        &"ops".try_into().unwrap(),
        &"why".try_into().unwrap(),
        store::BULK_BUDGET,
    )
    .await
    .unwrap();
    assert_eq!((out.affected, out.stopped), (3, BulkStop::ShortBatch));
    assert_eq!(count(&db, "a", "cancelled").await, 3);
    assert_eq!(count(&db, "b", "queued").await, 2);
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_admin_actions")
            .await,
        1
    );
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_action_tasks m \
             JOIN queue_tasks t ON t.id = m.task_id \
             WHERE t.task_name = 'a' AND m.action_id = {}",
            id
        ))
        .await,
        3
    );
    // The running one's attempt was closed.
    assert_eq!(
        db.scalar(
            "SELECT count(*) AS n FROM queue_task_attempts WHERE outcome = 'cancelled' \
             AND finished_at IS NOT NULL"
        )
        .await,
        1
    );
    drop(conn);
    db.cleanup().await;
}

#[tokio::test]
async fn cancel_matching_ignores_tasks_enqueued_after_it_started() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    insert_many(&db, "a", "queued", "", 5).await;
    let id = store::start_bulk(
        &mut conn,
        &BulkAction::Cancel,
        &filter("a"),
        &"ops".try_into().unwrap(),
        &"why".try_into().unwrap(),
    )
    .await
    .unwrap();
    conn.batch_execute(&common::with_payloads(
        "INSERT INTO queue_tasks (task_key, task_name) VALUES ('late', 'a')",
    ))
    .await
    .unwrap();
    let out = store::resume_bulk(&mut conn, id, BULK_BUDGET)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(out.affected, 5);

    let bound = db
        .scalar(&format!(
            "SELECT max_task_id AS n FROM queue_admin_actions WHERE id = {}",
            id
        ))
        .await;
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_action_tasks \
             WHERE action_id = {} AND task_id > {bound}",
            id
        ))
        .await,
        0
    );
    let after = format!("task_name = 'a' AND id > {bound}");
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_tasks WHERE {after}"
        ))
        .await,
        1
    );
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_tasks WHERE {after} AND status <> 'queued'"
        ))
        .await,
        0
    );
    drop(conn);
    db.cleanup().await;
}

#[tokio::test]
async fn bulk_stops_at_budget_and_continues() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    insert_many(&db, "a", "queued", "", 1200).await;
    let (id, first) = run_bulk(
        &mut conn,
        &BulkAction::Cancel,
        &filter("a"),
        &common::op(),
        &common::why(),
        Duration::ZERO,
    )
    .await
    .unwrap();
    assert_eq!(
        (first.affected, first.stopped),
        (500, BulkStop::BudgetSpent)
    );
    let mut total = first.affected;
    loop {
        let o = store::resume_bulk(&mut conn, id, Duration::ZERO)
            .await
            .unwrap()
            .unwrap();
        total += o.affected;
        if o.stopped == BulkStop::ShortBatch {
            break;
        }
    }
    assert_eq!(total, 1200);
    assert_eq!(count(&db, "a", "cancelled").await, 1200);
    drop(conn);
    db.cleanup().await;
}

#[tokio::test]
async fn replay_matching_filters_by_last_error() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    insert_many(&db, "a", "dead", "x", 2).await;
    insert_many(&db, "a", "dead", "y", 1).await;
    insert_many(&db, "a", "cancelled", "x", 1).await;
    let action = BulkAction::Replay {
        error: ErrorFilter::Exact("x".into()),
    };
    let (_id, out) = run_bulk(
        &mut conn,
        &action,
        &filter("a"),
        &"ops".try_into().unwrap(),
        &"why".try_into().unwrap(),
        store::BULK_BUDGET,
    )
    .await
    .unwrap();
    assert_eq!((out.affected, out.stopped), (3, BulkStop::ShortBatch));
    assert_eq!(count(&db, "a", "queued").await, 3);
    assert_eq!(count(&db, "a", "dead").await, 1);
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_task_errors")
            .await,
        1
    );
    drop(conn);
    db.cleanup().await;
}

#[tokio::test]
async fn replay_deletes_the_error_row() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    insert_many(&db, "a", "dead", "boom", 1).await;
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_task_errors")
            .await,
        1
    );
    let action = BulkAction::Replay {
        error: ErrorFilter::Any,
    };
    let (_id, out) = run_bulk(
        &mut conn,
        &action,
        &filter("a"),
        &"ops".try_into().unwrap(),
        &"why".try_into().unwrap(),
        BULK_BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(out.affected, 1);
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_task_errors")
            .await,
        0
    );
    drop(conn);
    db.cleanup().await;
}

/// A candidate locked by a failure's transaction is skipped by that call; the next call sees
/// the committed failure and replays the task, clearing its error.
#[tokio::test]
async fn resume_bulk_skips_a_locked_candidate_then_replays_it() {
    let db = TestDb::new().await;
    let mut setup = db.pool.get().await.unwrap();
    setup
        .batch_execute(&common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             VALUES ('replay-race', 'a', 'cancelled', now())",
        ))
        .await
        .unwrap();
    let id = db
        .scalar("SELECT id AS n FROM queue_tasks WHERE task_key = 'replay-race'")
        .await;
    insert_many(&db, "other", "dead", "keep", 1).await;
    drop(setup);

    let mut a = db.pool.get().await.unwrap();
    let (failed_tx, failed_rx) = tokio::sync::oneshot::channel();
    let (commit_tx, commit_rx) = tokio::sync::oneshot::channel();
    let a = tokio::spawn(async move {
        a.transaction::<(), SchedulerError, _>(async move |t| {
            assert!(
                pg_task_scheduler::replay(
                    t,
                    TaskId(id),
                    &"op".try_into().unwrap(),
                    &"again".try_into().unwrap()
                )
                .await?
            );
            let claimed = store::claim(
                t,
                &WorkerId::generate(),
                &QueueName::default(),
                &[TaskName::try_from("a").unwrap()],
                NonZeroU32::MIN,
                common::lease(Duration::from_secs(60)),
            )
            .await
            .unwrap()
            .ready
            .pop()
            .unwrap();
            store::fail_permanently(t, &claimed.lease, "boom").await?;
            failed_tx.send(()).unwrap();
            commit_rx.await.unwrap();
            Ok(())
        })
        .await
    });
    failed_rx.await.unwrap();

    let mut b = db.pool.get().await.unwrap();
    let action = BulkAction::Replay {
        error: ErrorFilter::Any,
    };
    let action_id = store::start_bulk(
        &mut b,
        &action,
        &filter("a"),
        &"op".try_into().unwrap(),
        &"concurrent".try_into().unwrap(),
    )
    .await
    .unwrap();
    // The first transaction still holds the row, so this call skips it.
    let out = store::resume_bulk(&mut b, action_id, BULK_BUDGET)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((out.affected, out.stopped), (0, BulkStop::ShortBatch));

    commit_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(20), a)
        .await
        .expect("the first replay transaction did not commit")
        .unwrap()
        .unwrap();
    // The next call sees the committed failure and replays the task; its apply statement
    // rechecks the filter and deletes the error.
    let out = store::resume_bulk(&mut b, action_id, BULK_BUDGET)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((out.affected, out.stopped), (1, BulkStop::ShortBatch));
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_tasks WHERE id = {id} AND status = 'queued'"
        ))
        .await,
        1
    );
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_task_errors WHERE task_id = {id}"
        ))
        .await,
        0
    );
    assert_eq!(
        db.scalar(
            "SELECT count(*) AS n FROM queue_task_errors e \
             JOIN queue_tasks t ON t.id = e.task_id \
             WHERE t.task_name = 'other' AND e.last_error = 'keep'",
        )
        .await,
        1
    );
    db.cleanup().await;
}

/// A session default of REPEATABLE READ does not leak into `resume_bulk`'s batch transaction:
/// the apply runs at READ COMMITTED, so it gets the fresh snapshot its recheck needs.
///
/// A failure still in flight locks the candidate, so the first call skips it; after the failure
/// commits, the next call replays the task and clears its error. The probe trigger records the
/// apply transaction's isolation, which stays `read committed` under the session's
/// `repeatable read` default. What is not proven: a commit landing between the candidate and
/// apply statements of one batch, which needs a hook inside `run_batches` that production does
/// not have. The raw-statement tests above cover those rechecks.
#[tokio::test]
async fn resume_bulk_runs_batches_read_committed_under_a_repeatable_read_default() {
    let db = TestDb::new().await;
    let mut setup = db.pool.get().await.unwrap();
    setup
        .batch_execute(&common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             VALUES ('rr-race', 'a', 'cancelled', now())",
        ))
        .await
        .unwrap();
    let id = db
        .scalar("SELECT id AS n FROM queue_tasks WHERE task_key = 'rr-race'")
        .await;
    drop(setup);

    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute(
        "CREATE TABLE isolation_probe (default_iso text NOT NULL, tx_iso text NOT NULL); \
         CREATE FUNCTION isolation_probe() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
           INSERT INTO isolation_probe VALUES ( \
             current_setting('default_transaction_isolation'), \
             current_setting('transaction_isolation')); \
           RETURN NEW; \
         END $$; \
         CREATE TRIGGER isolation_probe BEFORE UPDATE ON queue_tasks \
           FOR EACH ROW EXECUTE FUNCTION isolation_probe(); \
         SET default_transaction_isolation = 'repeatable read'",
    )
    .await
    .unwrap();

    let mut a = db.pool.get().await.unwrap();
    let (failed_tx, failed_rx) = tokio::sync::oneshot::channel();
    let (commit_tx, commit_rx) = tokio::sync::oneshot::channel();
    let a = tokio::spawn(async move {
        a.transaction::<(), SchedulerError, _>(async move |t| {
            assert!(
                pg_task_scheduler::replay(
                    t,
                    TaskId(id),
                    &"op".try_into().unwrap(),
                    &"again".try_into().unwrap()
                )
                .await?
            );
            let claimed = store::claim(
                t,
                &WorkerId::generate(),
                &QueueName::default(),
                &[TaskName::try_from("a").unwrap()],
                NonZeroU32::MIN,
                common::lease(Duration::from_secs(60)),
            )
            .await
            .unwrap()
            .ready
            .pop()
            .unwrap();
            store::fail_permanently(t, &claimed.lease, "boom").await?;
            failed_tx.send(()).unwrap();
            commit_rx.await.unwrap();
            Ok(())
        })
        .await
    });
    failed_rx.await.unwrap();

    let action = BulkAction::Replay {
        error: ErrorFilter::Any,
    };
    let action_id = store::start_bulk(
        &mut conn,
        &action,
        &filter("a"),
        &"op".try_into().unwrap(),
        &"concurrent".try_into().unwrap(),
    )
    .await
    .unwrap();
    // The failure's transaction still holds the row, so this call skips it and runs no apply.
    let out = store::resume_bulk(&mut conn, action_id, BULK_BUDGET)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((out.affected, out.stopped), (0, BulkStop::ShortBatch));

    commit_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(20), a)
        .await
        .expect("the first replay transaction did not commit")
        .unwrap()
        .unwrap();
    let out = store::resume_bulk(&mut conn, action_id, BULK_BUDGET)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((out.affected, out.stopped), (1, BulkStop::ShortBatch));
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_task_errors WHERE task_id = {id}"
        ))
        .await,
        0
    );
    assert_eq!(
        db.scalar(
            "SELECT count(*) AS n FROM isolation_probe \
             WHERE default_iso = 'repeatable read' AND tx_iso = 'read committed'"
        )
        .await,
        1
    );
    drop(conn);
    db.cleanup().await;
}

/// `Exact("")`, `Missing` and `Exact("x")` each select only their own task, in the count, the
/// replay and the audit row. Each filter has its own task name with all three dead rows, so
/// every count and replay sees `''`, NULL and `'x'` side by side.
#[tokio::test]
async fn error_filters_select_only_their_own_group() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let filters = [
        ("e", ErrorFilter::Exact(String::new()), "empty"),
        ("m", ErrorFilter::Missing, "null"),
        ("x", ErrorFilter::Exact("x".into()), "x"),
    ];
    for (name, ..) in &filters {
        conn.batch_execute(&format!(
            "{}; INSERT INTO queue_task_errors (task_id, last_error) \
             SELECT id, CASE task_key WHEN '{name}-empty' THEN '' ELSE 'x' END \
             FROM queue_tasks WHERE task_key IN ('{name}-empty', '{name}-x')",
            common::with_payloads(&format!(
                "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
                 VALUES ('{name}-empty', '{name}', 'dead', now()), \
                        ('{name}-null', '{name}', 'dead', now()), \
                        ('{name}-x', '{name}', 'dead', now())"
            ))
        ))
        .await
        .unwrap();
    }
    // Every count first, while all nine rows are dead.
    for (name, error, _) in &filters {
        let n = store::count_replayable(&mut conn, &filter(name), error, NonZeroU32::MAX)
            .await
            .unwrap();
        assert_eq!(n, 1, "{error:?}");
    }
    for (name, error, key) in &filters {
        let action = BulkAction::Replay {
            error: error.clone(),
        };
        let (_id, out) = run_bulk(
            &mut conn,
            &action,
            &filter(name),
            &common::op(),
            &common::why(),
            BULK_BUDGET,
        )
        .await
        .unwrap();
        assert_eq!(out.affected, 1, "{error:?}");
        let queued: Vec<String> = diesel_async::RunQueryDsl::load::<Key>(
            diesel::sql_query(format!(
                "SELECT task_key FROM queue_tasks WHERE task_name = '{name}' AND status = 'queued'"
            )),
            &mut conn,
        )
        .await
        .unwrap()
        .into_iter()
        .map(|k| k.task_key)
        .collect();
        assert_eq!(queued, [format!("{name}-{key}")], "{error:?}");
    }
    // Each audit row reads back the filter it ran with, newest first.
    let nz = |n| NonZeroU32::new(n).unwrap();
    let recorded: Vec<_> = store::admin_actions(&mut conn, None, nz(10), nz(10))
        .await
        .unwrap()
        .into_iter()
        .map(|a| match a.target {
            store::AdminActionTarget::Bulk {
                action: store::BulkAction::Replay { error },
                ..
            } => error,
            t => panic!("not a bulk replay: {t:?}"),
        })
        .collect();
    let ran: Vec<_> = filters.into_iter().rev().map(|(_, e, _)| e).collect();
    assert_eq!(recorded, ran);
    drop(conn);
    db.cleanup().await;
}

#[derive(diesel::QueryableByName)]
struct Key {
    #[diesel(sql_type = diesel::sql_types::Text)]
    task_key: String,
}

#[tokio::test]
async fn counts_are_capped() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    insert_many(&db, "a", "queued", "", 30).await;
    insert_many(&db, "a", "dead", "x", 30).await;
    assert_eq!(
        store::count_cancellable(&mut conn, &filter("a"), NonZeroU32::new(10).unwrap())
            .await
            .unwrap(),
        10
    );
    assert_eq!(
        store::count_cancellable(&mut conn, &filter("a"), NonZeroU32::new(100).unwrap())
            .await
            .unwrap(),
        30
    );
    assert_eq!(
        store::count_replayable(
            &mut conn,
            &filter("a"),
            &ErrorFilter::Exact("x".into()),
            NonZeroU32::new(10).unwrap()
        )
        .await
        .unwrap(),
        10
    );
    drop(conn);
    db.cleanup().await;
}

#[tokio::test]
async fn concurrent_bulk_cancels_split_the_work() {
    let db = TestDb::new().await;
    insert_many(&db, "a", "queued", "", 1200).await;
    let mut c1 = db.pool.get().await.unwrap();
    let mut c2 = db.pool.get().await.unwrap();
    let f = filter("a");
    let action = BulkAction::Cancel;
    let (op, one, two) = (
        common::op(),
        "one".try_into().unwrap(),
        "two".try_into().unwrap(),
    );
    let (r1, r2) = tokio::join!(
        run_bulk(&mut c1, &action, &f, &op, &one, store::BULK_BUDGET),
        run_bulk(&mut c2, &action, &f, &op, &two, store::BULK_BUDGET),
    );
    let ((_, o1), (_, o2)) = (r1.unwrap(), r2.unwrap());
    assert_eq!(o1.affected + o2.affected, 1200);
    assert_eq!(count(&db, "a", "cancelled").await, 1200);
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_admin_actions")
            .await,
        2
    );
    drop((c1, c2));
    db.cleanup().await;
}

#[tokio::test]
async fn bulk_cancel_that_skips_a_locked_row_reports_short_batch() {
    let db = TestDb::new().await;
    insert_many(&db, "x", "queued", "", 1).await;
    let mut holder = db.pool.get().await.unwrap();
    holder
        .batch_execute("BEGIN; SELECT 1 FROM queue_tasks WHERE task_name = 'x' FOR UPDATE")
        .await
        .unwrap();
    let mut conn = db.pool.get().await.unwrap();
    let (_id, out) = run_bulk(
        &mut conn,
        &BulkAction::Cancel,
        &filter("x"),
        &"op".try_into().unwrap(),
        &"r".try_into().unwrap(),
        BULK_BUDGET,
    )
    .await
    .unwrap();
    assert_eq!((out.affected, out.stopped), (0, BulkStop::ShortBatch));
    assert_eq!(count(&db, "x", "queued").await, 1);
    holder.batch_execute("ROLLBACK").await.unwrap();
    db.cleanup().await;
}

#[derive(diesel::QueryableByName)]
struct Act {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    id: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    max_task_id: i64,
}

#[derive(diesel::QueryableByName)]
struct Cnt {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    n: i64,
}

#[derive(diesel::QueryableByName)]
struct Locked {
    #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::BigInt>)]
    ids: Vec<i64>,
}

/// A bulk replay action over every task named `n`, as `replay_matching` starts one.
async fn replay_action(conn: &mut AsyncPgConnection) -> Act {
    use diesel_async::RunQueryDsl;
    diesel::sql_query(
        "INSERT INTO queue_admin_actions \
             (action, task_name, error_filter, max_task_id, operator, reason) \
         SELECT 'replay', 'n', 'any', max(id), 'op', 'why' FROM queue_tasks \
         RETURNING id, max_task_id",
    )
    .get_result::<Act>(conn)
    .await
    .unwrap()
}

/// Lock `act`'s next `REPLAY_BATCH` candidates under `mode`/`text`; returns their ids.
async fn lock_candidates(
    conn: &mut AsyncPgConnection,
    act: &Act,
    name: &str,
    mode: &str,
    text: Option<&str>,
) -> Vec<i64> {
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Nullable;
    use diesel::sql_types::Text;
    use diesel_async::RunQueryDsl;
    diesel::sql_query(store::REPLAY_BATCH)
        .bind::<Text, _>(name)
        .bind::<Nullable<Text>, _>(None::<String>)
        .bind::<Text, _>(mode)
        .bind::<Nullable<Text>, _>(text)
        .bind::<BigInt, _>(act.max_task_id)
        .bind::<BigInt, _>(act.id)
        .bind::<BigInt, _>(500_i64)
        .get_result::<Locked>(conn)
        .await
        .unwrap()
        .ids
}

/// Apply `act` to the locked `ids` under `mode`/`text`; returns how many it replayed.
async fn apply_candidates(
    conn: &mut AsyncPgConnection,
    act: &Act,
    mode: &str,
    text: Option<&str>,
    ids: &[i64],
) -> i64 {
    use diesel::sql_types::Array;
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Nullable;
    use diesel::sql_types::Text;
    use diesel_async::RunQueryDsl;
    diesel::sql_query(store::REPLAY_BATCH_APPLY)
        .bind::<Array<BigInt>, _>(ids)
        .bind::<Text, _>(mode)
        .bind::<Nullable<Text>, _>(text)
        .bind::<BigInt, _>(act.id)
        .get_result::<Cnt>(conn)
        .await
        .unwrap()
        .n
}

/// One `REPLAY_BATCH` lock of `act` and its apply, as `resume_bulk` does; returns how many it
/// replayed.
async fn replay_batch(conn: &mut AsyncPgConnection, act: &Act) -> i64 {
    conn.build_transaction()
        .read_committed()
        .run::<i64, SchedulerError, _>(async |conn| {
            let ids = lock_candidates(conn, act, "n", "any", None).await;
            if ids.is_empty() {
                return Ok(0);
            }
            Ok(apply_candidates(conn, act, "any", None, &ids).await)
        })
        .await
        .unwrap()
}

/// A `Missing` sweep that locked its candidate before a concurrent failure commits skips the
/// task: the apply rechecks the error filter in a fresh snapshot.
#[tokio::test]
async fn bulk_replay_missing_skips_task_that_acquired_error_before_lock() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute(&common::with_payloads(
        "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
         VALUES ('missing-race', 'n', 'dead', now())",
    ))
    .await
    .unwrap();
    let id = db.scalar("SELECT id AS n FROM queue_tasks").await;
    let action = BulkAction::Replay {
        error: ErrorFilter::Missing,
    };
    let action_id = store::start_bulk(
        &mut conn,
        &action,
        &filter("n"),
        &common::op(),
        &common::why(),
    )
    .await
    .unwrap();
    let act = Act {
        id: action_id,
        max_task_id: id,
    };
    // The FK would block the concurrent insert behind our FOR UPDATE lock. Dropping it lets the
    // test commit the new error while the lock is held, standing in for the real race where the
    // failure commits after the candidate snapshot but before the lock.
    db.drop_constraint("queue_task_errors", "queue_task_errors_task_id_fkey")
        .await;
    let replayed = conn
        .build_transaction()
        .read_committed()
        .run::<i64, SchedulerError, _>(async |conn| {
            let ids = lock_candidates(conn, &act, "n", "missing", None).await;
            assert_eq!(ids, [id]);
            let mut writer = db.pool.get().await.unwrap();
            writer
                .batch_execute(&format!(
                    "INSERT INTO queue_task_errors (task_id, last_error) VALUES ({id}, 'late')"
                ))
                .await
                .unwrap();
            drop(writer);
            Ok(apply_candidates(conn, &act, "missing", None, &ids).await)
        })
        .await
        .unwrap();
    assert_eq!(replayed, 0);
    assert_eq!(count(&db, "n", "dead").await, 1);
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_task_errors \
             WHERE task_id = {id} AND last_error = 'late'"
        ))
        .await,
        1
    );
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_action_tasks WHERE action_id = {action_id}"
        ))
        .await,
        0
    );
    drop(conn);
    db.cleanup().await;
}

/// An `Exact("old")` sweep that locked its candidate before the error changes to `"new"` skips
/// the task: the apply rechecks the exact match in a fresh snapshot.
#[tokio::test]
async fn bulk_replay_exact_skips_task_whose_error_changed_before_lock() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    insert_many(&db, "n", "dead", "old", 1).await;
    let id = db.scalar("SELECT id AS n FROM queue_tasks").await;
    let action = BulkAction::Replay {
        error: ErrorFilter::Exact("old".into()),
    };
    let action_id = store::start_bulk(
        &mut conn,
        &action,
        &filter("n"),
        &common::op(),
        &common::why(),
    )
    .await
    .unwrap();
    let act = Act {
        id: action_id,
        max_task_id: id,
    };
    let replayed = conn
        .build_transaction()
        .read_committed()
        .run::<i64, SchedulerError, _>(async |conn| {
            let ids = lock_candidates(conn, &act, "n", "exact", Some("old")).await;
            assert_eq!(ids, [id]);
            let mut writer = db.pool.get().await.unwrap();
            writer
                .batch_execute(&format!(
                    "UPDATE queue_task_errors SET last_error = 'new' WHERE task_id = {id}"
                ))
                .await
                .unwrap();
            drop(writer);
            Ok(apply_candidates(conn, &act, "exact", Some("old"), &ids).await)
        })
        .await
        .unwrap();
    assert_eq!(replayed, 0);
    assert_eq!(count(&db, "n", "dead").await, 1);
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_task_errors \
             WHERE task_id = {id} AND last_error = 'new'"
        ))
        .await,
        1
    );
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_action_tasks WHERE action_id = {action_id}"
        ))
        .await,
        0
    );
    drop(conn);
    db.cleanup().await;
}

/// A task another resume of the same action recorded before the apply is skipped, so it is not
/// replayed twice and the membership insert does not conflict.
#[tokio::test]
async fn bulk_replay_rechecks_membership_after_lock() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    insert_many(&db, "n", "dead", "e", 1).await;
    let id = db.scalar("SELECT id AS n FROM queue_tasks").await;
    let action = BulkAction::Replay {
        error: ErrorFilter::Any,
    };
    let action_id = store::start_bulk(
        &mut conn,
        &action,
        &filter("n"),
        &common::op(),
        &common::why(),
    )
    .await
    .unwrap();
    let act = Act {
        id: action_id,
        max_task_id: id,
    };
    let replayed = conn
        .build_transaction()
        .read_committed()
        .run::<i64, SchedulerError, _>(async |conn| {
            let ids = lock_candidates(conn, &act, "n", "any", None).await;
            assert_eq!(ids, [id]);
            let mut writer = db.pool.get().await.unwrap();
            writer
                .batch_execute(&format!(
                    "INSERT INTO queue_admin_action_tasks (action_id, action, task_id) \
                     VALUES ({action_id}, 'replay', {id})"
                ))
                .await
                .unwrap();
            drop(writer);
            Ok(apply_candidates(conn, &act, "any", None, &ids).await)
        })
        .await
        .unwrap();
    assert_eq!(replayed, 0);
    assert_eq!(count(&db, "n", "dead").await, 1);
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_action_tasks WHERE action_id = {action_id}"
        ))
        .await,
        1
    );
    drop(conn);
    db.cleanup().await;
}

/// A task replayed by an action that fails again before a later batch is not replayed twice.
#[tokio::test]
async fn a_replayed_task_that_fails_again_is_not_replayed_by_the_same_action() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute(&common::with_payloads(
        "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
         SELECT 'k' || g, 'n', 'dead', now() - interval '1 hour' \
         FROM generate_series(1, 501) g",
    ))
    .await
    .unwrap();
    let act = replay_action(&mut conn).await;
    assert_eq!(replay_batch(&mut conn, &act).await, 500);
    conn.batch_execute(
        "WITH failed AS (\
             UPDATE queue_tasks SET status = 'dead', completed_at = clock_timestamp() \
             WHERE id = (SELECT min(id) FROM queue_tasks WHERE status = 'queued') RETURNING id\
         ) INSERT INTO queue_task_errors (task_id, last_error) SELECT id, 'again' FROM failed",
    )
    .await
    .unwrap();
    assert_eq!(replay_batch(&mut conn, &act).await, 1);
    assert_eq!(replay_batch(&mut conn, &act).await, 0);
    db.cleanup().await;
}

/// Another action cancelling a task this action replayed does not make it match again.
#[tokio::test]
async fn a_task_cancelled_by_another_action_is_not_replayed_again() {
    let db = TestDb::new().await;
    insert_many(&db, "n", "dead", "e", 1).await;
    let id = TaskId(db.scalar("SELECT id AS n FROM queue_tasks").await);
    let mut conn = db.pool.get().await.unwrap();
    let act = replay_action(&mut conn).await;
    assert_eq!(replay_batch(&mut conn, &act).await, 1);
    assert_eq!(
        store::cancel(
            &mut conn,
            id,
            &"op".try_into().unwrap(),
            &"other".try_into().unwrap()
        )
        .await
        .unwrap(),
        CancelOutcome::Cancelled
    );
    assert_eq!(replay_batch(&mut conn, &act).await, 0);
    assert_eq!(count(&db, "n", "cancelled").await, 1);
    drop(conn);
    db.cleanup().await;
}

/// Lock `act`'s next `CANCEL_BATCH` candidates over every task named `n`; returns their ids.
async fn lock_cancellable(conn: &mut AsyncPgConnection, act: &Act) -> Vec<i64> {
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Nullable;
    use diesel::sql_types::Text;
    use diesel_async::RunQueryDsl;
    diesel::sql_query(store::CANCEL_BATCH)
        .bind::<Text, _>("n")
        .bind::<Nullable<Text>, _>(None::<String>)
        .bind::<BigInt, _>(act.max_task_id)
        .bind::<BigInt, _>(act.id)
        .bind::<BigInt, _>(500_i64)
        .get_result::<Locked>(conn)
        .await
        .unwrap()
        .ids
}

/// Apply `act`'s cancel to the locked `ids`; returns how many it cancelled.
async fn apply_cancel(conn: &mut AsyncPgConnection, act: &Act, ids: &[i64]) -> i64 {
    use diesel::sql_types::Array;
    use diesel::sql_types::BigInt;
    use diesel_async::RunQueryDsl;
    diesel::sql_query(store::CANCEL_BATCH_APPLY)
        .bind::<Array<BigInt>, _>(ids)
        .bind::<BigInt, _>(act.id)
        .get_result::<Cnt>(conn)
        .await
        .unwrap()
        .n
}

/// One `CANCEL_BATCH` lock of a bulk cancel action and its apply, as `resume_bulk` does; returns
/// how many it cancelled.
async fn cancel_batch(conn: &mut AsyncPgConnection, act: &Act) -> i64 {
    conn.build_transaction()
        .read_committed()
        .run::<i64, SchedulerError, _>(async |conn| {
            let ids = lock_cancellable(conn, act).await;
            if ids.is_empty() {
                return Ok(0);
            }
            Ok(apply_cancel(conn, act, &ids).await)
        })
        .await
        .unwrap()
}

/// A task another resume of the same action recorded before the apply is skipped: the apply
/// rechecks membership in a later snapshot, so it neither cancels it nor violates the key.
#[tokio::test]
async fn bulk_cancel_rechecks_membership_after_lock() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    insert_many(&db, "n", "queued", "", 1).await;
    let id = db.scalar("SELECT id AS n FROM queue_tasks").await;
    let action_id = store::start_bulk(
        &mut conn,
        &BulkAction::Cancel,
        &filter("n"),
        &common::op(),
        &common::why(),
    )
    .await
    .unwrap();
    let act = Act {
        id: action_id,
        max_task_id: id,
    };
    let cancelled = conn
        .build_transaction()
        .read_committed()
        .run::<i64, SchedulerError, _>(async |conn| {
            let ids = lock_cancellable(conn, &act).await;
            assert_eq!(ids, [id]);
            let mut writer = db.pool.get().await.unwrap();
            writer
                .batch_execute(&format!(
                    "INSERT INTO queue_admin_action_tasks (action_id, action, task_id) \
                     VALUES ({action_id}, 'cancel', {id})"
                ))
                .await
                .unwrap();
            drop(writer);
            Ok(apply_cancel(conn, &act, &ids).await)
        })
        .await
        .unwrap();
    assert_eq!(cancelled, 0);
    assert_eq!(count(&db, "n", "queued").await, 1);
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_action_tasks WHERE action_id = {action_id}"
        ))
        .await,
        1
    );
    drop(conn);
    db.cleanup().await;
}

/// Another action replaying a task this action cancelled does not make it match again.
#[tokio::test]
async fn a_task_replayed_by_another_action_is_not_cancelled_again() {
    use diesel_async::RunQueryDsl;
    let db = TestDb::new().await;
    insert_many(&db, "n", "queued", "", 1).await;
    let id = TaskId(db.scalar("SELECT id AS n FROM queue_tasks").await);
    let mut conn = db.pool.get().await.unwrap();
    let act = diesel::sql_query(
        "INSERT INTO queue_admin_actions (action, task_name, max_task_id, operator, reason) \
         SELECT 'cancel', 'n', max(id), 'op', 'why' FROM queue_tasks \
         RETURNING id, max_task_id",
    )
    .get_result::<Act>(&mut conn)
    .await
    .unwrap();
    assert_eq!(cancel_batch(&mut conn, &act).await, 1);
    assert!(
        pg_task_scheduler::replay(
            &mut conn,
            id,
            &"op".try_into().unwrap(),
            &"other".try_into().unwrap()
        )
        .await
        .unwrap()
    );
    assert_eq!(cancel_batch(&mut conn, &act).await, 0);
    assert_eq!(count(&db, "n", "queued").await, 1);
    drop(conn);
    db.cleanup().await;
}

#[tokio::test]
async fn a_bulk_sweep_changes_a_task_committed_after_it_started() {
    let db = TestDb::new().await;
    let mut a = db.pool.get().await.unwrap();
    a.batch_execute("BEGIN").await.unwrap();
    a.batch_execute(&common::with_payloads(
        "INSERT INTO queue_tasks (task_key, task_name) VALUES ('a-1', 'a')",
    ))
    .await
    .unwrap();
    let mut b = db.pool.get().await.unwrap();
    b.batch_execute(&common::with_payloads(
        "INSERT INTO queue_tasks (task_key, task_name) VALUES ('a-2', 'a')",
    ))
    .await
    .unwrap();

    let mut conn = db.pool.get().await.unwrap();
    let id = store::start_bulk(
        &mut conn,
        &BulkAction::Cancel,
        &filter("a"),
        &common::op(),
        &common::why(),
    )
    .await
    .unwrap();
    assert_eq!(
        db.scalar(&format!(
            "SELECT max_task_id AS n FROM queue_admin_actions WHERE id = {id}"
        ))
        .await,
        2
    );
    assert_eq!(count(&db, "a", "queued").await, 1);

    a.batch_execute("COMMIT").await.unwrap();
    let out = store::resume_bulk(&mut conn, id, BULK_BUDGET)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((out.affected, out.stopped), (2, BulkStop::ShortBatch));
    assert_eq!(count(&db, "a", "cancelled").await, 2);
    drop((a, b, conn));
    db.cleanup().await;
}

#[tokio::test]
async fn a_failed_resume_keeps_the_action_resumable() {
    let db = TestDb::new().await;
    insert_many(&db, "a", "queued", "", 1).await;
    let pool = db.pool_with_options(4, "-c lock_timeout=100ms");
    let mut conn = pool.get().await.unwrap();
    let id = store::start_bulk(
        &mut conn,
        &BulkAction::Cancel,
        &filter("a"),
        &common::op(),
        &common::why(),
    )
    .await
    .unwrap();

    let mut lock = db.lock_table("queue_admin_action_tasks").await;
    let failed = tokio::time::timeout(
        Duration::from_secs(20),
        store::resume_bulk(&mut conn, id, BULK_BUDGET),
    )
    .await
    .expect("resume_bulk ignored the session lock_timeout");
    assert!(failed.is_err(), "{failed:?}");
    lock.batch_execute("COMMIT").await.unwrap();

    let out = store::resume_bulk(&mut conn, id, BULK_BUDGET)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((out.affected, out.stopped), (1, BulkStop::ShortBatch));
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_admin_actions")
            .await,
        1
    );
    drop((conn, lock));
    pool.close();
    db.cleanup().await;
}

#[tokio::test]
async fn batches_before_a_failure_stay_applied_and_resume_does_not_repeat_them() {
    let db = TestDb::new().await;
    let total = store::BULK_BATCH + 1;
    insert_many(&db, "a", "queued", "", total).await;
    let mut conn = db.pool.get().await.unwrap();
    let id = store::start_bulk(
        &mut conn,
        &BulkAction::Cancel,
        &filter("a"),
        &common::op(),
        &common::why(),
    )
    .await
    .unwrap();
    conn.batch_execute(&format!(
        "CREATE FUNCTION fail_second_bulk_batch() RETURNS trigger \
         LANGUAGE plpgsql AS $$ \
         BEGIN \
           IF (SELECT count(*) FROM queue_admin_action_tasks) >= {batch} THEN \
             RAISE EXCEPTION 'second batch refused'; \
           END IF; \
           RETURN NULL; \
         END \
         $$; \
         CREATE TRIGGER fail_second_bulk_batch \
         BEFORE INSERT ON queue_admin_action_tasks \
         FOR EACH STATEMENT EXECUTE FUNCTION fail_second_bulk_batch()",
        batch = store::BULK_BATCH
    ))
    .await
    .unwrap();

    let failed = tokio::time::timeout(
        Duration::from_secs(20),
        store::resume_bulk(&mut conn, id, Duration::MAX),
    )
    .await
    .expect("resume_bulk did not reach the failing second batch");
    let error = failed.expect_err("the second batch should fail");
    assert!(
        format!("{error:?}").contains("second batch refused"),
        "{error:?}"
    );
    assert_eq!(count(&db, "a", "cancelled").await, store::BULK_BATCH);
    assert_eq!(count(&db, "a", "queued").await, 1);
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_action_tasks WHERE action_id = {id}"
        ))
        .await,
        store::BULK_BATCH
    );
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_tasks t \
             JOIN queue_admin_action_tasks m ON m.task_id = t.id \
             WHERE m.action_id = {id} AND t.status = 'cancelled'"
        ))
        .await,
        store::BULK_BATCH
    );
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_tasks t \
             LEFT JOIN queue_admin_action_tasks m \
               ON m.task_id = t.id AND m.action_id = {id} \
             WHERE t.task_name = 'a' AND m.task_id IS NULL AND t.status = 'queued'"
        ))
        .await,
        1
    );

    conn.batch_execute("DROP TRIGGER fail_second_bulk_batch ON queue_admin_action_tasks")
        .await
        .unwrap();
    let rest = store::resume_bulk(&mut conn, id, Duration::MAX)
        .await
        .unwrap();
    assert_eq!(
        rest,
        Some(BulkOutcome {
            affected: 1,
            stopped: BulkStop::ShortBatch,
        })
    );
    assert_eq!(count(&db, "a", "cancelled").await, total);
    assert_eq!(count(&db, "a", "queued").await, 0);
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_action_tasks WHERE action_id = {id}"
        ))
        .await,
        total
    );
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(DISTINCT task_id) AS n FROM queue_admin_action_tasks \
             WHERE action_id = {id}"
        ))
        .await,
        total
    );
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_admin_actions")
            .await,
        1
    );
    let actions = store::admin_actions(
        &mut conn,
        None,
        NonZeroU32::MIN,
        NonZeroU32::new(10_000).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(actions.len(), 1);
    assert_eq!(
        actions[0].affected,
        Count {
            value: total,
            capped: false,
        }
    );
    drop(conn);
    db.cleanup().await;
}

#[tokio::test]
async fn bulk_calls_refuse_a_caller_transaction() {
    let db = TestDb::new().await;
    insert_many(&db, "a", "queued", "", 1).await;
    let mut conn = db.pool.get().await.unwrap();
    let id = store::start_bulk(
        &mut conn,
        &BulkAction::Cancel,
        &filter("a"),
        &common::op(),
        &common::why(),
    )
    .await
    .unwrap();
    conn.transaction::<(), SchedulerError, _>(async |c| {
        let started = store::start_bulk(
            c,
            &BulkAction::Cancel,
            &filter("a"),
            &"op".try_into().unwrap(),
            &"again".try_into().unwrap(),
        )
        .await;
        assert!(
            matches!(started, Err(SchedulerError::Config(_))),
            "{started:?}"
        );
        let resumed = store::resume_bulk(c, id, BULK_BUDGET).await;
        assert!(
            matches!(resumed, Err(SchedulerError::Config(_))),
            "{resumed:?}"
        );
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_admin_actions")
            .await,
        1
    );
    drop(conn);
    db.cleanup().await;
}

/// Continue runs more batches of the same action: one audit row, whose count covers both calls.
#[tokio::test]
async fn resume_bulk_continues_the_same_action() {
    let db = TestDb::new().await;
    insert_many(&db, "a", "dead", "e", 1100).await;
    let mut conn = db.pool.get().await.unwrap();
    let action = BulkAction::Replay {
        error: ErrorFilter::Any,
    };
    let (id, first) = run_bulk(
        &mut conn,
        &action,
        &filter("a"),
        &common::op(),
        &common::why(),
        Duration::ZERO,
    )
    .await
    .unwrap();
    assert_eq!(
        (first.affected, first.stopped),
        (500, BulkStop::BudgetSpent)
    );
    let rest = store::resume_bulk(&mut conn, id, BULK_BUDGET)
        .await
        .unwrap();
    assert_eq!(
        rest,
        Some(BulkOutcome {
            affected: 600,
            stopped: BulkStop::ShortBatch,
        })
    );
    assert_eq!(count(&db, "a", "queued").await, 1100);
    let nz = |n| NonZeroU32::new(n).unwrap();
    let actions = store::admin_actions(&mut conn, None, nz(10), nz(10_000))
        .await
        .unwrap();
    assert_eq!(actions.len(), 1);
    assert_eq!(
        actions[0].affected,
        Count {
            value: 1100,
            capped: false
        }
    );
    assert_eq!(
        store::resume_bulk(&mut conn, id + 1, BULK_BUDGET)
            .await
            .unwrap(),
        None
    );
    drop(conn);
    db.cleanup().await;
}

/// An action that changed nothing has no membership rows, and reads as 0, not as missing.
#[tokio::test]
async fn an_empty_replay_reads_zero_affected() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let action = BulkAction::Replay {
        error: ErrorFilter::Any,
    };
    let (_id, out) = run_bulk(
        &mut conn,
        &action,
        &filter("a"),
        &common::op(),
        &common::why(),
        BULK_BUDGET,
    )
    .await
    .unwrap();
    assert_eq!((out.affected, out.stopped), (0, BulkStop::ShortBatch));
    let nz = |n| NonZeroU32::new(n).unwrap();
    let actions = store::admin_actions(&mut conn, None, nz(10), nz(10_000))
        .await
        .unwrap();
    assert_eq!(actions.len(), 1);
    assert_eq!(
        actions[0].affected,
        Count {
            value: 0,
            capped: false
        }
    );
    drop(conn);
    db.cleanup().await;
}

#[tokio::test]
async fn a_failed_wakeup_replays_nothing() {
    let db = TestDb::new().await;
    insert_many(&db, "a", "dead", "e", 1).await;
    let id = db
        .scalar("SELECT id AS n FROM queue_tasks WHERE task_name = 'a'")
        .await;
    let mut conn = db.conn_with_failing_notify().await;
    let r = pg_task_scheduler::replay(
        &mut conn,
        pg_task_scheduler::TaskId(id),
        &common::op(),
        &common::why(),
    )
    .await;
    assert!(r.is_err(), "{r:?}");
    let action = BulkAction::Replay {
        error: ErrorFilter::Any,
    };
    let r = run_bulk(
        &mut conn,
        &action,
        &filter("a"),
        &common::op(),
        &common::why(),
        BULK_BUDGET,
    )
    .await;
    assert!(r.is_err(), "{r:?}");
    assert_eq!(count(&db, "a", "dead").await, 1);
    db.cleanup().await;
}

/// The 501st task's update blocks on an advisory lock, so batch 1 (500) has committed when the
/// resume future is dropped. The strict batch bounds end its session, release batch 2's row lock,
/// and leave batch 1 committed. A one-task replay with no host bound first proves the bulk
/// transaction itself installs the 30 s bounds.
#[tokio::test]
async fn dropped_bulk_replay_releases_locks_and_keeps_prior_batches() {
    let db = TestDb::new().await;
    db.capture_settings("queue_tasks", "UPDATE").await;

    insert_many(&db, "probe", "dead", "boom", 1).await;
    let mut conn = db.pool.get().await.unwrap();
    let action = BulkAction::Replay {
        error: ErrorFilter::Any,
    };
    let probe_id = store::start_bulk(
        &mut conn,
        &action,
        &filter("probe"),
        &"op".try_into().unwrap(),
        &"install".try_into().unwrap(),
    )
    .await
    .unwrap();
    store::resume_bulk(&mut conn, probe_id, BULK_BUDGET)
        .await
        .unwrap()
        .unwrap();
    db.assert_captured_settings("30s", "30s", "30s").await;
    drop(conn);

    let total = store::BULK_BATCH + 1;
    insert_many(&db, "a", "dead", "boom", total).await;

    let mut setup = db.pool.get().await.unwrap();
    setup
        .batch_execute(&format!(
            "CREATE SEQUENCE replay_update_calls;
             CREATE FUNCTION block_last_replay_batch() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF nextval('replay_update_calls') = {total} THEN
                     PERFORM pg_advisory_xact_lock(919191);
                 END IF;
                 RETURN NEW;
             END $$;
             CREATE TRIGGER block_last_replay_batch BEFORE UPDATE ON queue_tasks
             FOR EACH ROW EXECUTE FUNCTION block_last_replay_batch()"
        ))
        .await
        .unwrap();
    drop(setup);

    let mut blocker = db.pool.get().await.unwrap();
    blocker
        .batch_execute("SELECT pg_advisory_lock(919191)")
        .await
        .unwrap();

    let strict = db.pool_with_options(
        1,
        "-c lock_timeout=2000 -c statement_timeout=2000 \
         -c idle_in_transaction_session_timeout=200",
    );
    let mut conn = strict.get().await.unwrap();
    let action_id = store::start_bulk(
        &mut conn,
        &action,
        &filter("a"),
        &common::op(),
        &common::why(),
    )
    .await
    .unwrap();
    let pid = common::backend_pid(&mut conn).await;
    let resume =
        tokio::spawn(async move { store::resume_bulk(&mut conn, action_id, Duration::MAX).await });
    db.wait_until_task_count("a", "queued", store::BULK_BATCH)
        .await;
    let id = db
        .scalar("SELECT id AS n FROM queue_tasks WHERE task_name = 'a' AND status = 'dead'")
        .await;
    db.wait_until_task_lock_held(id).await;
    resume.abort();
    let joined = resume.await;
    assert!(
        joined.unwrap_err().is_cancelled(),
        "the resume task completed instead of being cancelled"
    );
    db.wait_until_task_lock_free(id).await;
    db.wait_until_backend_gone(pid).await;

    assert_eq!(count(&db, "a", "queued").await, store::BULK_BATCH);
    assert_eq!(count(&db, "a", "dead").await, 1);
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_action_tasks WHERE action_id = {action_id}"
        ))
        .await,
        store::BULK_BATCH
    );

    blocker
        .batch_execute("SELECT pg_advisory_unlock(919191)")
        .await
        .unwrap();
    drop(blocker);
    strict.close();
    db.cleanup().await;
}

/// `start_bulk`'s action insert runs in a transaction bounded by the core's 30 s action timeout.
#[tokio::test]
async fn start_bulk_bounds_its_insert() {
    let db = TestDb::new().await;
    db.capture_settings("queue_admin_actions", "INSERT").await;
    let mut conn = db.pool.get().await.unwrap();
    store::start_bulk(
        &mut conn,
        &BulkAction::Cancel,
        &filter("a"),
        &common::op(),
        &common::why(),
    )
    .await
    .unwrap();
    db.assert_captured_settings("30s", "30s", "30s").await;
    drop(conn);
    db.cleanup().await;
}
