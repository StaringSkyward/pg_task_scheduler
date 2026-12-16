mod common;
use std::num::NonZeroU32;

use common::TestDb;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use pg_task_scheduler::SchedulerError;
use pg_task_scheduler::TaskId;
use pg_task_scheduler::TaskStatus;
use pg_task_scheduler::replay;
use pg_task_scheduler::store::AdminActionKind;
use pg_task_scheduler::store::AdminActionTarget;
use pg_task_scheduler::store::BulkAction;
use pg_task_scheduler::store::Count;
use pg_task_scheduler::store::ErrorFilter;
use pg_task_scheduler::store::QueueAction;
use pg_task_scheduler::store::TaskAction;
use pg_task_scheduler::store::{self};

fn nz(n: u32) -> NonZeroU32 {
    NonZeroU32::new(n).unwrap()
}

#[derive(diesel::QueryableByName)]
struct Flag {
    #[diesel(sql_type = diesel::sql_types::Bool)]
    flag: bool,
}

async fn flag(conn: &mut AsyncPgConnection, sql: &str) -> bool {
    diesel::sql_query(sql)
        .get_result::<Flag>(conn)
        .await
        .unwrap()
        .flag
}

async fn exec(db: &TestDb, sql: &str) {
    let mut conn = db.pool.get().await.unwrap();
    diesel::sql_query(sql).execute(&mut conn).await.unwrap();
}

async fn insert_task(db: &TestDb, status: &str) -> i64 {
    exec(
        db,
        &common::with_payloads(&format!(
            "INSERT INTO queue_tasks (task_key, task_name, status, attempts, completed_at) \
             VALUES ('k', 'email', '{status}', 3, now())"
        )),
    )
    .await;
    exec(
        db,
        "INSERT INTO queue_task_errors (task_id, last_error) \
         SELECT id, 'boom' FROM queue_tasks WHERE task_key = 'k'",
    )
    .await;
    db.scalar("SELECT max(id) AS n FROM queue_tasks").await
}

async fn insert_keyed_task(db: &TestDb, key: &str) -> i64 {
    exec(
        db,
        &common::with_payloads(&format!(
            "INSERT INTO queue_tasks (task_key, task_name, status, attempts, completed_at) \
             VALUES ('{key}', 'email', 'cancelled', 3, now())"
        )),
    )
    .await;
    exec(
        db,
        &format!(
            "INSERT INTO queue_task_errors (task_id, last_error) \
             SELECT id, 'boom' FROM queue_tasks WHERE task_key = '{key}'"
        ),
    )
    .await;
    db.scalar(&format!(
        "SELECT id AS n FROM queue_tasks WHERE task_key = '{key}'"
    ))
    .await
}

#[tokio::test]
async fn replay_of_cancelled_task_requeues_it() {
    let db = TestDb::new().await;
    let id = insert_task(&db, "cancelled").await;
    let mut conn = db.pool.get().await.unwrap();
    assert!(
        replay(
            &mut conn,
            pg_task_scheduler::TaskId(id),
            &"ops".try_into().unwrap(),
            &"again".try_into().unwrap()
        )
        .await
        .unwrap()
    );
    let t = store::task(&mut conn, pg_task_scheduler::TaskId(id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), TaskStatus::Queued);
    assert_eq!(t.attempts, 0);
    assert_eq!(t.last_error, None);
    let action_id = db
        .scalar("SELECT id AS n FROM queue_admin_actions WHERE action = 'replay'")
        .await;
    let a = store::task_actions(&mut conn, TaskId(id), nz(10))
        .await
        .unwrap();
    assert_eq!(a.len(), 1);
    assert_eq!(a[0].id, action_id);
    db.cleanup().await;
}

/// The task page lists every action that changed the task, single or bulk, newest first, each
/// with its capped count of changed tasks.
#[tokio::test]
async fn the_task_page_lists_single_and_bulk_actions() {
    let db = TestDb::new().await;
    exec(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name) VALUES ('k1', 'email'), ('k2', 'email')",
        ),
    )
    .await;
    let t1 = TaskId(db.scalar("SELECT min(id) AS n FROM queue_tasks").await);
    let t2 = TaskId(db.scalar("SELECT max(id) AS n FROM queue_tasks").await);
    let mut conn = db.pool.get().await.unwrap();
    let filter = store::BulkFilter {
        task_name: pg_task_scheduler::TaskName::try_from("email").unwrap(),
        queue: None,
    };
    let id = store::start_bulk(
        &mut conn,
        &BulkAction::Cancel,
        &filter,
        &"ops".try_into().unwrap(),
        &"bulk".try_into().unwrap(),
    )
    .await
    .unwrap();
    let bulk = store::resume_bulk(&mut conn, id, store::BULK_BUDGET)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bulk.affected, 2);
    assert!(
        replay(
            &mut conn,
            t1,
            &"ops".try_into().unwrap(),
            &"again".try_into().unwrap()
        )
        .await
        .unwrap()
    );
    let single_id = db
        .scalar("SELECT id AS n FROM queue_admin_actions WHERE reason = 'again'")
        .await;
    let named = db
        .scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_actions \
             WHERE id = {single_id} AND task_id = {}",
            t1.0
        ))
        .await;
    assert_eq!(named, 1);

    let a = store::task_actions(&mut conn, t1, nz(10)).await.unwrap();
    assert_eq!(a.len(), 2);
    assert!(matches!(
        a[0].target,
        AdminActionTarget::Task {
            action: TaskAction::Replay,
            task_id,
            ..
        } if task_id == t1
    ));
    assert_eq!(
        a[0].affected,
        Count {
            value: 1,
            capped: false
        }
    );
    assert_eq!(a[1].id, id);
    assert!(matches!(
        a[1].target,
        AdminActionTarget::Bulk {
            action: BulkAction::Cancel,
            queue: None,
            ..
        }
    ));
    assert_eq!(
        a[1].affected,
        Count {
            value: 2,
            capped: false
        }
    );
    assert_eq!(a[1].reason, "bulk");
    // Only the bulk action changed t2; a cap of 1 marks its count capped.
    let a = store::task_actions(&mut conn, t2, nz(1)).await.unwrap();
    assert_eq!(a.len(), 1);
    assert_eq!(a[0].id, id);
    assert_eq!(
        a[0].affected,
        Count {
            value: 1,
            capped: true
        }
    );

    let all = store::admin_actions(&mut conn, None, nz(10), nz(10))
        .await
        .unwrap();
    assert_eq!(all.len(), 2);
    let older = store::admin_actions(&mut conn, Some(all[0].id), nz(10), nz(10))
        .await
        .unwrap();
    assert_eq!(older.len(), 1);
    assert_eq!(older[0].kind(), AdminActionKind::Cancel);
    db.cleanup().await;
}

#[tokio::test]
async fn bulk_replay_with_error_filter_records_it() {
    let db = TestDb::new().await;
    insert_task(&db, "dead").await;
    exec(&db, "UPDATE queue_task_errors SET last_error = 'x'").await;
    let mut conn = db.pool.get().await.unwrap();
    let filter = store::BulkFilter {
        task_name: pg_task_scheduler::TaskName::try_from("email").unwrap(),
        queue: None,
    };
    let action = BulkAction::Replay {
        error: ErrorFilter::Exact("x".into()),
    };
    let id = store::start_bulk(
        &mut conn,
        &action,
        &filter,
        &"ops".try_into().unwrap(),
        &"why".try_into().unwrap(),
    )
    .await
    .unwrap();
    let out = store::resume_bulk(&mut conn, id, store::BULK_BUDGET)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(out.affected, 1);
    let a = store::admin_actions(&mut conn, None, nz(10), nz(10))
        .await
        .unwrap();
    assert_eq!(a.len(), 1);
    let AdminActionTarget::Bulk {
        action: BulkAction::Replay { error },
        task_name,
        ..
    } = &a[0].target
    else {
        panic!("not a bulk replay: {:?}", a[0].target)
    };
    assert_eq!(error, &ErrorFilter::Exact("x".into()));
    assert_eq!(task_name.as_str(), "email");
    db.cleanup().await;
}

#[tokio::test]
async fn recent_actions_read_every_valid_imported_shape() {
    let db = TestDb::new().await;
    exec(
        &db,
        "INSERT INTO queue_admin_actions \
             (action, task_id, task_name, queue, error_filter, max_task_id, operator, reason) \
         VALUES \
             ('replay', 11, 'n', 'q', NULL, NULL, 'op', 'single replay'), \
             ('cancel', 12, 'n', 'q', NULL, NULL, 'op', 'single cancel'), \
             ('replay', NULL, 'n', NULL, 'any', 100, 'op', 'bulk replay'), \
             ('cancel', NULL, 'n', 'q', NULL, 100, 'op', 'bulk cancel'), \
             ('pause', NULL, NULL, 'q', NULL, NULL, 'op', 'pause'), \
             ('resume', NULL, NULL, 'q', NULL, NULL, 'op', 'resume')",
    )
    .await;
    exec(
        &db,
        "INSERT INTO queue_admin_action_tasks (action_id, action, task_id) \
         SELECT id, action, 99 FROM queue_admin_actions WHERE max_task_id IS NOT NULL",
    )
    .await;

    let mut conn = db.pool.get().await.unwrap();
    let actions = store::admin_actions(&mut conn, None, nz(10), nz(10))
        .await
        .unwrap();
    assert_eq!(
        actions
            .iter()
            .map(|a| a.reason.as_str())
            .collect::<Vec<_>>(),
        [
            "resume",
            "pause",
            "bulk cancel",
            "bulk replay",
            "single cancel",
            "single replay",
        ]
    );
    assert!(matches!(
        actions[0].target,
        AdminActionTarget::Queue {
            action: QueueAction::Resume,
            ..
        }
    ));
    assert!(matches!(
        actions[1].target,
        AdminActionTarget::Queue {
            action: QueueAction::Pause,
            ..
        }
    ));
    assert!(matches!(
        actions[2].target,
        AdminActionTarget::Bulk {
            action: BulkAction::Cancel,
            max_task_id: 100,
            ..
        }
    ));
    assert!(matches!(
        actions[3].target,
        AdminActionTarget::Bulk {
            action: BulkAction::Replay {
                error: ErrorFilter::Any
            },
            max_task_id: 100,
            ..
        }
    ));
    assert!(matches!(
        actions[4].target,
        AdminActionTarget::Task {
            action: TaskAction::Cancel,
            task_id: TaskId(12),
            ..
        }
    ));
    assert!(matches!(
        actions[5].target,
        AdminActionTarget::Task {
            action: TaskAction::Replay,
            task_id: TaskId(11),
            ..
        }
    ));
    for (index, affected) in [(0, 0), (1, 0), (2, 1), (3, 1), (4, 1), (5, 1)] {
        assert_eq!(
            actions[index].affected,
            Count {
                value: affected,
                capped: false,
            }
        );
    }
    db.cleanup().await;
}

/// A replay dropped while its error delete waits on a lock gets its session ended by the
/// transaction's strict bounds, releasing the task row lock it already holds.
#[tokio::test]
async fn dropped_replay_releases_task_lock_within_timeout() {
    let db = TestDb::new().await;
    db.capture_settings("queue_tasks", "UPDATE").await;

    // With no host timeouts, the replay itself installs the 30 s transaction bounds. This fails
    // if queue::replay stops calling set_timeouts.
    let id = insert_keyed_task(&db, "install").await;
    let mut conn = db.pool.get().await.unwrap();
    assert!(
        replay(
            &mut conn,
            TaskId(id),
            &"ops".try_into().unwrap(),
            &"install".try_into().unwrap()
        )
        .await
        .unwrap()
    );
    db.assert_captured_settings("30s", "30s", "30s").await;

    // A second replay is dropped while its error delete waits on another session. The stricter
    // host statement/idle bounds end the abandoned session; the row-lock probe proves the lock
    // was held before the abort and is released, and pg_stat_activity proves the backend ended.
    exec(&db, "TRUNCATE captured_settings").await;
    let id = insert_keyed_task(&db, "dropped").await;
    let mut blocker = db.pool.get().await.unwrap();
    blocker
        .batch_execute(&format!(
            "BEGIN; SELECT 1 FROM queue_task_errors WHERE task_id = {id} FOR UPDATE"
        ))
        .await
        .unwrap();

    let strict = db.pool_with_options(
        1,
        "-c lock_timeout=2000 -c statement_timeout=2000 \
         -c idle_in_transaction_session_timeout=200",
    );
    let mut conn = strict.get().await.unwrap();
    let pid = common::backend_pid(&mut conn).await;
    let task = tokio::spawn(async move {
        replay(
            &mut conn,
            TaskId(id),
            &"ops".try_into().unwrap(),
            &"dropped".try_into().unwrap(),
        )
        .await
    });
    db.wait_until_task_lock_held(pid, id).await;
    task.abort();
    let joined = task.await;
    assert!(
        joined.unwrap_err().is_cancelled(),
        "the replay task completed instead of being cancelled"
    );
    db.wait_until_task_lock_free(id).await;
    db.wait_until_backend_gone(pid).await;

    blocker.batch_execute("ROLLBACK").await.unwrap();
    drop(blocker);
    strict.close();
    db.cleanup().await;
}

/// A top-level replay keeps a stricter host timeout, composes a mixed host setting with the 30 s
/// bound, and leaves the session's own settings unchanged. A nested replay keeps the caller's
/// longer transaction-local bounds.
#[tokio::test]
async fn replay_keeps_stricter_host_timeouts_and_restores_session() {
    let db = TestDb::new().await;
    db.capture_settings("queue_tasks", "UPDATE").await;

    // Strict host: every host bound is smaller than 30 s and is kept.
    let id = insert_keyed_task(&db, "strict").await;
    let strict = db.pool_with_options(
        1,
        "-c lock_timeout=250 -c statement_timeout=300 \
         -c idle_in_transaction_session_timeout=350",
    );
    let mut conn = strict.get().await.unwrap();
    assert!(
        replay(
            &mut conn,
            TaskId(id),
            &"ops".try_into().unwrap(),
            &"strict".try_into().unwrap()
        )
        .await
        .unwrap()
    );
    db.assert_captured_settings("250ms", "300ms", "350ms").await;
    assert!(
        flag(
            &mut conn,
            "SELECT (current_setting('lock_timeout')::interval = interval '250ms' \
               AND current_setting('statement_timeout')::interval = interval '300ms' \
               AND current_setting('idle_in_transaction_session_timeout')::interval \
                   = interval '350ms') AS flag"
        )
        .await
    );
    strict.close();

    // Mixed host: only the stricter lock bound is kept; the looser statement bound and the
    // disabled idle bound both compose to the replay's 30 s.
    exec(&db, "TRUNCATE captured_settings").await;
    let id = insert_keyed_task(&db, "mixed").await;
    let mixed = db.pool_with_options(
        1,
        "-c lock_timeout=250 -c statement_timeout=60000 \
         -c idle_in_transaction_session_timeout=0",
    );
    let mut conn = mixed.get().await.unwrap();
    assert!(
        replay(
            &mut conn,
            TaskId(id),
            &"ops".try_into().unwrap(),
            &"mixed".try_into().unwrap()
        )
        .await
        .unwrap()
    );
    db.assert_captured_settings("250ms", "30s", "30s").await;
    assert!(
        flag(
            &mut conn,
            "SELECT (current_setting('lock_timeout')::interval = interval '250ms' \
               AND current_setting('statement_timeout')::interval = interval '60s' \
               AND current_setting('idle_in_transaction_session_timeout')::interval \
                   = interval '0') AS flag"
        )
        .await
    );
    mixed.close();

    // Nested: the outer transaction's longer local bounds survive the inner replay untouched.
    exec(&db, "TRUNCATE captured_settings").await;
    let id = insert_keyed_task(&db, "nested").await;
    let mut conn = db.pool.get().await.unwrap();
    conn.transaction::<bool, SchedulerError, _>(async |conn| {
        conn.batch_execute(
            "SET LOCAL lock_timeout = '45s'; \
             SET LOCAL statement_timeout = '45s'; \
             SET LOCAL idle_in_transaction_session_timeout = '45s'",
        )
        .await?;
        replay(
            conn,
            TaskId(id),
            &"ops".try_into().unwrap(),
            &"nested".try_into().unwrap(),
        )
        .await
    })
    .await
    .unwrap();
    db.assert_captured_settings("45s", "45s", "45s").await;
    assert!(
        flag(
            &mut conn,
            "SELECT (current_setting('lock_timeout')::interval = interval '0' \
               AND current_setting('statement_timeout')::interval = interval '0' \
               AND current_setting('idle_in_transaction_session_timeout')::interval \
                   = interval '0') AS flag"
        )
        .await
    );

    // Top level with no host timeout installs 30 s and leaks none after commit.
    exec(&db, "TRUNCATE captured_settings").await;
    let id = insert_keyed_task(&db, "default").await;
    assert!(
        replay(
            &mut conn,
            TaskId(id),
            &"ops".try_into().unwrap(),
            &"default".try_into().unwrap()
        )
        .await
        .unwrap()
    );
    db.assert_captured_settings("30s", "30s", "30s").await;
    assert!(
        flag(
            &mut conn,
            "SELECT (current_setting('lock_timeout')::interval = interval '0' \
               AND current_setting('statement_timeout')::interval = interval '0' \
               AND current_setting('idle_in_transaction_session_timeout')::interval \
                   = interval '0') AS flag"
        )
        .await
    );

    drop(conn);
    db.cleanup().await;
}

/// A schedule action writes its audit row only when it changed the schedule; the row names the
/// job and the schedule, and survives the schedule's deletion.
#[cfg(feature = "cron")]
#[tokio::test]
async fn schedule_actions_are_audited_only_when_they_change_something() {
    use pg_task_scheduler::JobId;
    use pg_task_scheduler::ScheduleName;
    use pg_task_scheduler::jobs::Applied;
    use pg_task_scheduler::store::ScheduleAction;

    let db = TestDb::new().await;
    let id = JobId(
        db.insert_job(
            "nightly",
            "0 3 * * *",
            chrono::Utc::now() + chrono::Duration::hours(1),
        )
        .await,
    );
    let (op, why) = (common::op(), common::why());
    let mut conn = db.pool.get().await.unwrap();
    for (outcome, want) in [
        (
            store::pause_schedule(&mut conn, id, &op, &why).await,
            Applied::Changed,
        ),
        (
            store::pause_schedule(&mut conn, id, &op, &why).await,
            Applied::Unchanged,
        ),
        (
            store::resume_schedule(&mut conn, id, &op, &why).await,
            Applied::Changed,
        ),
        (
            store::delete_schedule(&mut conn, id, &op, &why).await,
            Applied::Changed,
        ),
        (
            store::delete_schedule(&mut conn, id, &op, &why).await,
            Applied::NotFound,
        ),
    ] {
        assert_eq!(outcome.unwrap(), want);
    }
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_actions WHERE job_id = '{}' \
             AND schedule_name = 'nightly' AND operator = 'op' AND reason = 'why'",
            id.0
        ))
        .await,
        3
    );
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_admin_actions")
            .await,
        3
    );

    let actions = store::admin_actions(&mut conn, None, nz(10), nz(10))
        .await
        .unwrap();
    let name = ScheduleName::try_from("nightly").unwrap();
    let targets: Vec<AdminActionTarget> = actions.iter().rev().map(|a| a.target.clone()).collect();
    assert_eq!(
        targets,
        [
            ScheduleAction::Pause,
            ScheduleAction::Resume,
            ScheduleAction::Delete
        ]
        .map(|action| {
            AdminActionTarget::Schedule {
                action,
                job_id: id,
                name: name.clone(),
            }
        })
    );
    assert_eq!(
        actions.iter().rev().map(|a| a.kind()).collect::<Vec<_>>(),
        [
            AdminActionKind::Pause,
            AdminActionKind::Resume,
            AdminActionKind::Delete
        ]
    );
    for a in &actions {
        assert_eq!(
            a.affected,
            Count {
                value: 0,
                capped: false
            }
        );
    }
    drop(conn);
    db.cleanup().await;
}

/// The audit insert shares the schedule change's transaction: when it fails, the delete is
/// rolled back.
#[cfg(feature = "cron")]
#[tokio::test]
async fn a_failed_audit_insert_rolls_back_the_schedule_delete() {
    use pg_task_scheduler::JobId;
    use pg_task_scheduler::jobs;

    let db = TestDb::new().await;
    let id = JobId(
        db.insert_job(
            "nightly",
            "0 3 * * *",
            chrono::Utc::now() + chrono::Duration::hours(1),
        )
        .await,
    );
    db.install(
        "CREATE FUNCTION refuse_schedule_audit() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'schedule audit refused'; END $$; \
         CREATE TRIGGER refuse_schedule_audit BEFORE INSERT ON queue_admin_actions \
         FOR EACH ROW WHEN (NEW.job_id IS NOT NULL) EXECUTE FUNCTION refuse_schedule_audit()",
    )
    .await;
    let mut conn = db.pool.get().await.unwrap();
    let err = store::delete_schedule(&mut conn, id, &common::op(), &common::why())
        .await
        .unwrap_err();
    assert!(matches!(err, SchedulerError::Database(_)), "{err:?}");
    assert!(jobs::get(&mut conn, id).await.unwrap().is_some());
    drop(conn);
    db.cleanup().await;
}

/// A top-level schedule action installs the 30 s transaction bounds.
#[cfg(feature = "cron")]
#[tokio::test]
async fn schedule_actions_bound_their_transactions() {
    use pg_task_scheduler::JobId;
    use pg_task_scheduler::jobs::Applied;

    let db = TestDb::new().await;
    let id = JobId(
        db.insert_job(
            "nightly",
            "0 3 * * *",
            chrono::Utc::now() + chrono::Duration::hours(1),
        )
        .await,
    );
    db.capture_settings("scheduler_job_pauses", "INSERT").await;
    let mut conn = db.pool.get().await.unwrap();
    assert_eq!(
        store::pause_schedule(&mut conn, id, &common::op(), &common::why())
            .await
            .unwrap(),
        Applied::Changed
    );
    db.assert_captured_settings("30s", "30s", "30s").await;
    drop(conn);
    db.cleanup().await;
}
