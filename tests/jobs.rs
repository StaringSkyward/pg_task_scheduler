#![cfg(feature = "cron")]
mod common;

use chrono::SubsecRound;
use chrono::Utc;
use common::TestDb;
use common::YEARLY;
use diesel::result::DatabaseErrorKind;
use diesel::result::Error as DieselError;
use diesel_async::RunQueryDsl;
use pg_task_scheduler::CronExpression;
use pg_task_scheduler::JobId;
use pg_task_scheduler::JobLifecycle;
use pg_task_scheduler::MaxAttempts;
use pg_task_scheduler::QueueName;
use pg_task_scheduler::ScheduleName;
use pg_task_scheduler::SchedulerError;
use pg_task_scheduler::StoredCron;
use pg_task_scheduler::Task;
use pg_task_scheduler::TaskName;
use pg_task_scheduler::jobs::Applied;
use pg_task_scheduler::jobs::CreateJob;
use pg_task_scheduler::jobs::ScheduleUpdate;
use pg_task_scheduler::jobs::{self};
use pg_task_scheduler::store;

fn spec(name: &str, task_name: &str, cron: &str) -> CreateJob {
    spec_with(name, task_name, cron, JobLifecycle::Active)
}

fn spec_with(name: &str, task_name: &str, cron: &str, lifecycle: JobLifecycle) -> CreateJob {
    CreateJob::new(
        ScheduleName::try_from(name).unwrap(),
        TaskName::try_from(task_name).unwrap(),
        CronExpression::parse(cron).unwrap(),
        MaxAttempts::try_from(3u32).unwrap(),
        lifecycle,
        serde_json::json!({"k": "v"}),
    )
    .unwrap()
}

struct Report;
impl Task for Report {
    const NAME: &'static str = "report";
    const QUEUE: &'static str = "reports";
    type Args = serde_json::Value;
}

#[tokio::test]
async fn create_sets_future_next_run() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let job = jobs::create(&mut conn, spec("digest", "digest", YEARLY))
        .await
        .unwrap();
    assert!(job.next_run_at > Utc::now());
    db.cleanup().await;
}

#[tokio::test]
async fn schedules_list_even_when_their_args_are_unreadable() {
    let db = TestDb::new().await;
    let id = db
        .insert_job(
            "odd",
            "*/5 * * * *",
            Utc::now() + chrono::Duration::hours(1),
        )
        .await;
    db.make_job_args_unreadable(id).await;
    let mut conn = db.pool.get().await.unwrap();
    let all = jobs::list(&mut conn).await.unwrap();
    assert_eq!(all.len(), 1);
    assert!(jobs::get(&mut conn, all[0].id).await.unwrap().is_some());
    db.cleanup().await;
}

#[tokio::test]
async fn ensure_job_inserts_then_reconciles_config() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let a = jobs::ensure_job(&mut conn, spec("sync", "sync", YEARLY))
        .await
        .unwrap();
    assert!(a.next_run_at > Utc::now()); // insert path: cursor in the future
    let b = jobs::ensure_job(&mut conn, spec("sync", "sync", "0 * * * *"))
        .await
        .unwrap();
    assert_eq!(a.id, b.id); // idempotent by name — same row
    assert_eq!(b.cron.as_str(), "0 * * * *"); // config reconciled on conflict
    db.cleanup().await;
}

#[tokio::test]
async fn ensure_job_preserves_due_cursor_and_no_slot_skipped() {
    let db = TestDb::new().await;
    // An existing job whose next_run_at is already due (in the past).
    let past = Utc::now() - chrono::Duration::minutes(5);
    let id = db.insert_job("sync", "*/5 * * * *", past).await;
    // Read the cursor back from the DB so the comparison is at DB (microsecond)
    // precision and cannot flake on sub-microsecond truncation.
    let before = db.job_next_run_at(id).await;

    // ensure_job with a CHANGED cron must NOT advance the cursor.
    let mut conn = db.pool.get().await.unwrap();
    let job = jobs::ensure_job(&mut conn, spec("sync", "sync", YEARLY))
        .await
        .unwrap();
    assert_eq!(job.id, JobId(id)); // updated the existing row
    assert_eq!(job.cron.as_str(), YEARLY); // config reconciled
    let after = db.job_next_run_at(id).await;
    assert_eq!(after, before, "cursor must be preserved, not advanced");
    assert!(
        after < Utc::now(),
        "cursor still due — the slot was not skipped"
    );

    // The materializer catches up the missed slot: the occurrence IS created.
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 1);
    assert_eq!(db.task_ids(id).await.len(), 1);
    db.cleanup().await;
}

#[tokio::test]
async fn ensure_job_preserves_is_paused_on_conflict() {
    let db = TestDb::new().await;
    // An existing job that an operator has paused.
    let id = db
        .insert_job_full(
            "p",
            "p",
            "*/5 * * * *",
            Utc::now() + chrono::Duration::hours(1),
            3,
            true,
        )
        .await;
    // ensure_job with an Active spec (the spec() default) must NOT resume it.
    let mut conn = db.pool.get().await.unwrap();
    jobs::ensure_job(&mut conn, spec("p", "p", "*/5 * * * *"))
        .await
        .unwrap();
    assert!(
        db.is_paused(id).await,
        "ensure_job must not resurrect a paused job"
    );
    db.cleanup().await;
}

#[tokio::test]
async fn pause_resume_list_get_delete() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let job = jobs::create(&mut conn, spec("p", "p", "*/5 * * * *"))
        .await
        .unwrap();
    assert_eq!(
        jobs::pause(&mut conn, job.id).await.unwrap(),
        Applied::Changed
    );
    assert_eq!(
        jobs::get(&mut conn, job.id)
            .await
            .unwrap()
            .unwrap()
            .lifecycle,
        JobLifecycle::Paused
    );
    assert_eq!(
        jobs::resume(&mut conn, job.id).await.unwrap(),
        Applied::Changed
    );
    assert_eq!(
        jobs::get(&mut conn, job.id)
            .await
            .unwrap()
            .unwrap()
            .lifecycle,
        JobLifecycle::Active
    );
    assert_eq!(jobs::list(&mut conn).await.unwrap().len(), 1);
    assert_eq!(
        jobs::delete(&mut conn, job.id).await.unwrap(),
        Applied::Changed
    );
    assert!(jobs::get(&mut conn, job.id).await.unwrap().is_none());
    db.cleanup().await;
}

#[tokio::test]
async fn pausing_twice_is_changed_then_unchanged() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let job = jobs::create(&mut conn, spec("p2", "p2", "*/5 * * * *"))
        .await
        .unwrap();
    assert_eq!(
        jobs::pause(&mut conn, job.id).await.unwrap(),
        Applied::Changed
    );
    assert_eq!(
        jobs::pause(&mut conn, job.id).await.unwrap(),
        Applied::Unchanged
    );
    db.cleanup().await;
}

#[tokio::test]
async fn resuming_twice_is_changed_then_unchanged() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let job = jobs::create(&mut conn, spec("r2", "r2", "*/5 * * * *"))
        .await
        .unwrap();
    assert_eq!(
        jobs::resume(&mut conn, job.id).await.unwrap(),
        Applied::Unchanged
    );
    assert_eq!(
        jobs::pause(&mut conn, job.id).await.unwrap(),
        Applied::Changed
    );
    assert_eq!(
        jobs::resume(&mut conn, job.id).await.unwrap(),
        Applied::Changed
    );
    assert_eq!(
        jobs::resume(&mut conn, job.id).await.unwrap(),
        Applied::Unchanged
    );
    db.cleanup().await;
}

#[tokio::test]
async fn deleting_a_job_deletes_its_cursor() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let job = jobs::create(&mut conn, spec("gone", "gone", "*/5 * * * *"))
        .await
        .unwrap();
    let cursors = "SELECT count(*) AS n FROM scheduler_job_cursors";
    assert_eq!(db.scalar(cursors).await, 1);
    assert_eq!(
        jobs::delete(&mut conn, job.id).await.unwrap(),
        Applied::Changed
    );
    assert_eq!(db.scalar(cursors).await, 0);
    db.cleanup().await;
}

#[tokio::test]
async fn a_job_without_a_cursor_is_rejected() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let result = diesel::sql_query(
        "INSERT INTO scheduler_jobs (name, task_name, cron_expression) \
         VALUES ('orphan', 'orphan', '*/5 * * * *')",
    )
    .execute(&mut conn)
    .await;
    assert!(
        matches!(
            result,
            Err(DieselError::DatabaseError(
                DatabaseErrorKind::ForeignKeyViolation,
                _
            ))
        ),
        "{result:?}"
    );
    db.cleanup().await;
}

#[tokio::test]
async fn deleting_a_cursor_alone_is_rejected() {
    let db = TestDb::new().await;
    let id = db
        .insert_job(
            "orphan",
            "*/5 * * * *",
            Utc::now() + chrono::Duration::hours(1),
        )
        .await;
    let mut conn = db.pool.get().await.unwrap();
    let result = diesel::sql_query("DELETE FROM scheduler_job_cursors WHERE job_id = $1")
        .bind::<diesel::sql_types::Uuid, _>(id)
        .execute(&mut conn)
        .await;
    assert!(
        matches!(
            result,
            Err(DieselError::DatabaseError(
                DatabaseErrorKind::ForeignKeyViolation,
                _
            ))
        ),
        "{result:?}"
    );
    db.cleanup().await;
}

#[tokio::test]
async fn reschedule_reset_from_now_advances_to_future() {
    let db = TestDb::new().await;
    let past = Utc::now() - chrono::Duration::minutes(5);
    let id = db.insert_job("r", YEARLY, past).await;
    let mut conn = db.pool.get().await.unwrap();
    let job = jobs::reschedule(&mut conn, JobId(id), ScheduleUpdate::ResetFromNow)
        .await
        .unwrap()
        .expect("job exists");
    assert!(job.next_run_at > Utc::now(), "cursor reset into the future");
    db.cleanup().await;
}

#[tokio::test]
async fn reschedule_set_next_run_at_pins_instant() {
    let db = TestDb::new().await;
    let id = db
        .insert_job("r", "*/5 * * * *", Utc::now() + chrono::Duration::hours(1))
        .await;
    let target = Utc::now() + chrono::Duration::hours(6);
    let mut conn = db.pool.get().await.unwrap();
    jobs::reschedule(&mut conn, JobId(id), ScheduleUpdate::SetNextRunAt(target))
        .await
        .unwrap()
        .expect("job exists");
    // Read back from the DB; assert it landed ~6h out — clearly the pin, not the
    // original 1h. A range check avoids sub-microsecond truncation flakiness.
    let stored = db.job_next_run_at(id).await;
    assert!(stored > Utc::now() + chrono::Duration::hours(5));
    assert!(stored < Utc::now() + chrono::Duration::hours(7));
    db.cleanup().await;
}

#[tokio::test]
async fn set_next_run_at_rounds_up_to_the_microsecond() {
    let db = TestDb::new().await;
    let id = db
        .insert_job("r2", "*/5 * * * *", Utc::now() + chrono::Duration::hours(1))
        .await;
    let given: chrono::DateTime<Utc> = "2030-01-01T00:00:00.000000999Z".parse().unwrap();
    let mut conn = db.pool.get().await.unwrap();
    jobs::reschedule(&mut conn, JobId(id), ScheduleUpdate::SetNextRunAt(given))
        .await
        .unwrap()
        .expect("job exists");
    let want: chrono::DateTime<Utc> = "2030-01-01T00:00:00.000001Z".parse().unwrap();
    assert_eq!(db.job_next_run_at(id).await, want);
    db.cleanup().await;
}

#[tokio::test]
async fn reschedule_unknown_id_returns_none() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let missing = JobId(uuid::Uuid::new_v4());
    assert!(
        jobs::reschedule(&mut conn, missing, ScheduleUpdate::ResetFromNow)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        jobs::reschedule(&mut conn, missing, ScheduleUpdate::SetNextRunAt(Utc::now()))
            .await
            .unwrap()
            .is_none()
    );
    db.cleanup().await;
}

#[tokio::test]
async fn reschedule_reset_from_now_corrupt_cron_errors() {
    let db = TestDb::new().await;
    let id = db
        .insert_job(
            "c",
            "*/5 * * * *",
            Utc::now() - chrono::Duration::minutes(1),
        )
        .await;
    {
        use diesel_async::RunQueryDsl;
        let mut conn = db.pool.get().await.unwrap();
        diesel::sql_query("UPDATE scheduler_jobs SET cron_expression = 'garbage' WHERE id = $1")
            .bind::<diesel::sql_types::Uuid, _>(id)
            .execute(&mut conn)
            .await
            .unwrap();
    }
    let mut conn = db.pool.get().await.unwrap();
    let res = jobs::reschedule(&mut conn, JobId(id), ScheduleUpdate::ResetFromNow).await;
    assert!(matches!(res, Err(SchedulerError::CorruptJob { .. })));
    db.cleanup().await;
}

#[tokio::test]
async fn get_and_list_return_a_job_with_an_unparseable_cron() {
    let db = TestDb::new().await;
    let later = Utc::now() + chrono::Duration::hours(1);
    db.insert_job("a", "*/5 * * * *", later).await;
    let id = db.insert_job("c", "*/5 * * * *", later).await;
    db.set_cron(id, "garbage").await;
    let mut conn = db.pool.get().await.unwrap();
    let job = jobs::get(&mut conn, JobId(id)).await.unwrap().unwrap();
    assert!(
        matches!(&job.cron, StoredCron::Invalid { text, .. } if text == "garbage"),
        "{:?}",
        job.cron
    );
    assert!(!job.materializes());
    let all = jobs::list(&mut conn).await.unwrap();
    assert_eq!(all.len(), 2);
    assert!(matches!(all[0].cron, StoredCron::Valid(_)));
    assert_eq!(all[1].id, JobId(id));
    db.cleanup().await;
}

#[tokio::test]
async fn reschedule_set_next_run_at_works_on_an_unparseable_cron() {
    let db = TestDb::new().await;
    let id = db
        .insert_job("c", "*/5 * * * *", Utc::now() + chrono::Duration::hours(1))
        .await;
    db.set_cron(id, "garbage").await;
    let target = (Utc::now() + chrono::Duration::hours(6)).trunc_subsecs(6);
    let mut conn = db.pool.get().await.unwrap();
    let job = jobs::reschedule(&mut conn, JobId(id), ScheduleUpdate::SetNextRunAt(target))
        .await
        .unwrap()
        .expect("job exists");
    assert_eq!(job.next_run_at, target);
    db.cleanup().await;
}

/// A job named `name` the materializer has rejected: `cron` parses but never occurs.
async fn rejected_job(db: &TestDb, name: &str) -> uuid::Uuid {
    let id = db
        .insert_job(
            name,
            "0 0 31 2 *",
            Utc::now() - chrono::Duration::minutes(1),
        )
        .await;
    let mut conn = db.pool.get().await.unwrap();
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 0);
    assert!(db.rejection(id).await.is_some());
    id
}

#[tokio::test]
async fn ensure_job_clears_a_rejection_and_keeps_an_operator_pause() {
    let db = TestDb::new().await;
    let id = rejected_job(&db, "r").await;
    let mut conn = db.pool.get().await.unwrap();
    assert_eq!(
        jobs::pause(&mut conn, JobId(id)).await.unwrap(),
        Applied::Changed
    );
    let job = jobs::ensure_job(&mut conn, spec("r", "r", YEARLY))
        .await
        .unwrap();
    assert_eq!(job.rejection, None);
    assert_eq!(job.lifecycle, JobLifecycle::Paused);
    assert!(!job.materializes());
    // Once resumed, the next pass materializes the slot the rejection left due.
    assert_eq!(
        jobs::resume(&mut conn, JobId(id)).await.unwrap(),
        Applied::Changed
    );
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 1);
    assert_eq!(db.task_ids(id).await.len(), 1);
    db.cleanup().await;
}

#[tokio::test]
async fn ensure_job_inside_repeatable_read_or_serializable_is_a_config_error() {
    use diesel_async::AnsiTransactionManager;
    use diesel_async::TransactionManager;

    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }

    for isolation in ["REPEATABLE READ", "SERIALIZABLE"] {
        let db = TestDb::new().await;
        let id = rejected_job(&db, "r").await;
        let mut conn = db.pool.get().await.unwrap();
        let before = jobs::get(&mut conn, JobId(id)).await.unwrap().unwrap();
        AnsiTransactionManager::begin_transaction_sql(
            &mut *conn,
            &format!("BEGIN ISOLATION LEVEL {isolation}"),
        )
        .await
        .unwrap();
        let r = jobs::ensure_job(&mut conn, spec("r", "r", "*/5 * * * *")).await;
        assert!(matches!(r, Err(SchedulerError::Config(_))), "{r:?}");
        // Observe through the caller's transaction before rolling it back, so a write made
        // before the error cannot be hidden by the rollback.
        let job = jobs::get(&mut conn, JobId(id)).await.unwrap().unwrap();
        assert_eq!(job.cron.as_str(), "0 0 31 2 *");
        assert_eq!(job.updated_at, before.updated_at);
        let rejected: Count = diesel::sql_query(
            "SELECT count(*) AS n FROM scheduler_job_rejections WHERE job_id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(id)
        .get_result(&mut conn)
        .await
        .unwrap();
        assert_eq!(rejected.n, 1, "the rejection must be unchanged");
        AnsiTransactionManager::rollback_transaction(&mut *conn)
            .await
            .unwrap();
        db.cleanup().await;
    }
}

#[tokio::test]
async fn ensure_job_inside_read_committed_clears_a_rejection() {
    use diesel_async::AnsiTransactionManager;
    use diesel_async::TransactionManager;
    let db = TestDb::new().await;
    let id = rejected_job(&db, "r").await;
    let mut conn = db.pool.get().await.unwrap();
    AnsiTransactionManager::begin_transaction_sql(
        &mut *conn,
        "BEGIN ISOLATION LEVEL READ COMMITTED",
    )
    .await
    .unwrap();
    let job = jobs::ensure_job(&mut conn, spec("r", "r", "*/5 * * * *"))
        .await
        .unwrap();
    assert_eq!(job.rejection, None);
    AnsiTransactionManager::commit_transaction(&mut *conn)
        .await
        .unwrap();
    assert!(db.rejection(id).await.is_none());
    db.cleanup().await;
}

#[tokio::test]
async fn top_level_ensure_job_runs_read_committed_under_a_repeatable_read_session() {
    use diesel_async::RunQueryDsl;
    use diesel_async::SimpleAsyncConnection;
    let db = TestDb::new().await;
    let id = db
        .insert_job(
            "race",
            "*/5 * * * *",
            Utc::now() + chrono::Duration::hours(1),
        )
        .await;
    // A concurrent transaction holds the job row and is about to commit a rejection.
    let mut reject = db.pool.get().await.unwrap();
    reject
        .batch_execute(&format!(
            "BEGIN; SELECT 1 FROM scheduler_jobs WHERE id = '{id}' FOR SHARE"
        ))
        .await
        .unwrap();
    diesel::sql_query(
        "INSERT INTO scheduler_job_rejections (job_id, diagnostic) VALUES ($1, 'boom')",
    )
    .bind::<diesel::sql_types::Uuid, _>(id)
    .execute(&mut reject)
    .await
    .unwrap();
    // The repair runs at top level on a session that defaults to REPEATABLE READ.
    let mut repair = db.pool.get().await.unwrap();
    repair
        .batch_execute("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .await
        .unwrap();
    let pid = common::backend_pid(&mut repair).await;
    let repair = tokio::spawn(async move {
        jobs::ensure_job(&mut repair, spec("race", "race", "*/5 * * * *")).await
    });
    db.wait_until_lock_blocked(pid).await;
    reject.batch_execute("COMMIT").await.unwrap();
    let job = repair.await.unwrap().unwrap();
    assert_eq!(job.rejection, None);
    assert!(
        db.rejection(id).await.is_none(),
        "the concurrently committed rejection must not survive the repair"
    );
    db.cleanup().await;
}

#[tokio::test]
async fn resume_does_not_clear_a_rejection() {
    let db = TestDb::new().await;
    let id = rejected_job(&db, "r").await;
    let mut conn = db.pool.get().await.unwrap();
    assert_eq!(
        jobs::pause(&mut conn, JobId(id)).await.unwrap(),
        Applied::Changed
    );
    assert_eq!(
        jobs::resume(&mut conn, JobId(id)).await.unwrap(),
        Applied::Changed
    );
    let job = jobs::get(&mut conn, JobId(id)).await.unwrap().unwrap();
    assert_eq!(job.lifecycle, JobLifecycle::Active);
    assert!(job.rejection.is_some());
    assert!(matches!(job.cron, StoredCron::Valid(_)));
    assert!(!job.materializes());
    db.cleanup().await;
}

#[tokio::test]
async fn pause_resume_delete_missing_is_not_found() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let missing = JobId(uuid::Uuid::new_v4());
    assert_eq!(
        jobs::pause(&mut conn, missing).await.unwrap(),
        Applied::NotFound
    );
    assert_eq!(
        jobs::resume(&mut conn, missing).await.unwrap(),
        Applied::NotFound
    );
    assert_eq!(
        jobs::delete(&mut conn, missing).await.unwrap(),
        Applied::NotFound
    );
    db.cleanup().await;
}

#[tokio::test]
async fn ensure_job_reconciles_queue() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let a = jobs::ensure_job(&mut conn, spec("sync", "sync", "*/5 * * * *"))
        .await
        .unwrap();
    assert_eq!(a.queue, QueueName::default());
    let bulk = QueueName::try_from("bulk").unwrap();
    let b = jobs::ensure_job(&mut conn, spec("sync", "sync", "*/5 * * * *").queue(bulk))
        .await
        .unwrap();
    assert_eq!(b.queue.as_str(), "bulk");
    db.cleanup().await;
}

#[tokio::test]
async fn two_schedules_can_run_one_task() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let a = jobs::create(&mut conn, spec("digest-hourly", "digest", "0 * * * *"))
        .await
        .unwrap();
    let b = jobs::create(&mut conn, spec("digest-daily", "digest", "0 0 * * *"))
        .await
        .unwrap();
    assert_ne!(a.id, b.id);
    assert_eq!(
        (a.task_name.as_str(), b.task_name.as_str()),
        ("digest", "digest")
    );
    db.cleanup().await;
}

#[tokio::test]
async fn for_task_takes_name_and_queue_from_the_task() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let spec = CreateJob::for_task::<Report>(
        ScheduleName::try_from("nightly-report").unwrap(),
        CronExpression::parse("0 3 * * *").unwrap(),
        MaxAttempts::try_from(3u32).unwrap(),
        JobLifecycle::Active,
        serde_json::json!({}),
    )
    .unwrap();
    let job = jobs::create(&mut conn, spec).await.unwrap();
    assert_eq!(
        (job.task_name.as_str(), job.queue.as_str()),
        ("report", "reports")
    );
    db.cleanup().await;
}

#[tokio::test]
async fn created_paused_job_is_paused_and_ensure_keeps_it_paused() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let job = jobs::create(
        &mut conn,
        spec_with("p", "p", "*/5 * * * *", JobLifecycle::Paused),
    )
    .await
    .unwrap();
    assert_eq!(job.lifecycle, JobLifecycle::Paused);
    let again = jobs::ensure_job(&mut conn, spec("p", "p", "*/5 * * * *"))
        .await
        .unwrap();
    assert_eq!(again.lifecycle, JobLifecycle::Paused);
    db.cleanup().await;
}

#[tokio::test]
async fn concurrent_ensure_job_creates_one_job() {
    let db = TestDb::new().await;
    let (mut c1, mut c2) = (db.pool.get().await.unwrap(), db.pool.get().await.unwrap());
    let (a, b) = tokio::join!(
        jobs::ensure_job(
            &mut c1,
            spec_with("race", "race", "*/5 * * * *", JobLifecycle::Paused)
        ),
        jobs::ensure_job(
            &mut c2,
            spec_with("race", "race", "*/5 * * * *", JobLifecycle::Paused)
        ),
    );
    assert_eq!(a.unwrap().id, b.unwrap().id);
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM scheduler_job_pauses")
            .await,
        1
    );
    db.cleanup().await;
}

#[tokio::test]
async fn ensure_job_survives_a_concurrent_delete() {
    use diesel_async::SimpleAsyncConnection;
    let db = TestDb::new().await;
    let mut setup = db.pool.get().await.unwrap();
    let _ = jobs::create(&mut setup, spec("race", "race", "*/5 * * * *"))
        .await
        .unwrap();
    let mut holder = db.pool.get().await.unwrap();
    holder
        .batch_execute("BEGIN; SELECT 1 FROM scheduler_jobs WHERE name = 'race' FOR UPDATE")
        .await
        .unwrap();
    let mut racer = db.pool.get().await.unwrap();
    let pid = common::backend_pid(&mut racer).await;
    let handle = tokio::spawn(async move {
        jobs::ensure_job(&mut racer, spec("race", "race", "*/5 * * * *")).await
    });
    db.wait_until_lock_blocked(pid).await;
    holder
        .batch_execute("DELETE FROM scheduler_jobs WHERE name = 'race'; COMMIT")
        .await
        .unwrap();
    let job = handle.await.unwrap().unwrap();
    assert!(jobs::get(&mut setup, job.id).await.unwrap().is_some());
    db.cleanup().await;
}

#[tokio::test]
async fn recreated_schedule_is_not_paused() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let job = jobs::create(&mut conn, spec("again", "again", "*/5 * * * *"))
        .await
        .unwrap();
    let _ = jobs::pause(&mut conn, job.id).await.unwrap();
    let _ = jobs::delete(&mut conn, job.id).await.unwrap();
    let fresh = jobs::create(&mut conn, spec("again", "again", "*/5 * * * *"))
        .await
        .unwrap();
    assert_eq!(fresh.lifecycle, JobLifecycle::Active);
    db.cleanup().await;
}

#[test]
fn create_job_rejects_a_payload_the_worker_cannot_parse() {
    let deep = (0..140).fold(serde_json::json!([]), |v, _| serde_json::json!([v]));
    let r = CreateJob::new(
        ScheduleName::try_from("deep").unwrap(),
        TaskName::try_from("report").unwrap(),
        CronExpression::parse("* * * * *").unwrap(),
        MaxAttempts::try_from(3u32).unwrap(),
        JobLifecycle::Active,
        deep,
    );
    assert!(matches!(r, Err(SchedulerError::Serde(_))));
}

#[test]
fn for_task_rejects_args_that_do_not_round_trip() {
    #[derive(PartialEq, serde::Serialize, serde::Deserialize)]
    struct Reading {
        value: f64,
    }
    struct Measure;
    impl pg_task_scheduler::Task for Measure {
        const NAME: &'static str = "measure";
        type Args = Reading;
    }
    let r = CreateJob::for_task::<Measure>(
        ScheduleName::try_from("nan").unwrap(),
        CronExpression::parse("* * * * *").unwrap(),
        MaxAttempts::try_from(3u32).unwrap(),
        JobLifecycle::Active,
        Reading { value: f64::NAN },
    );
    assert!(matches!(r, Err(SchedulerError::Serde(_))));
}

#[tokio::test]
async fn for_task_rejects_args_whose_meaning_changes_in_jsonb() {
    #[derive(PartialEq, serde::Serialize, serde::Deserialize)]
    #[serde(untagged)]
    enum Amount {
        Count(u64),
        Ratio(f64),
    }
    struct Measure;
    impl Task for Measure {
        const NAME: &'static str = "measure";
        type Args = Amount;
    }
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let spec = || {
        CreateJob::for_task::<Measure>(
            ScheduleName::try_from("ratio").unwrap(),
            CronExpression::parse("* * * * *").unwrap(),
            MaxAttempts::try_from(3u32).unwrap(),
            JobLifecycle::Active,
            Amount::Ratio(1e18),
        )
        .unwrap()
    };
    let created = jobs::create(&mut conn, spec()).await;
    assert!(
        matches!(created, Err(SchedulerError::PayloadNotPreserved)),
        "{created:?}"
    );
    let ensured = jobs::ensure_job(&mut conn, spec()).await;
    assert!(
        matches!(ensured, Err(SchedulerError::PayloadNotPreserved)),
        "{ensured:?}"
    );
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM scheduler_jobs").await,
        0
    );
    db.cleanup().await;
}

#[test]
fn for_task_rejects_non_finite_floats_inside_an_option() {
    struct Reading;
    impl Task for Reading {
        const NAME: &'static str = "reading";
        type Args = Option<f64>;
    }
    let r = CreateJob::for_task::<Reading>(
        ScheduleName::try_from("inf").unwrap(),
        CronExpression::parse("* * * * *").unwrap(),
        MaxAttempts::try_from(3u32).unwrap(),
        JobLifecycle::Active,
        Some(f64::INFINITY),
    );
    assert!(
        matches!(r, Err(SchedulerError::PayloadNotPreserved)),
        "{r:?}"
    );
}
