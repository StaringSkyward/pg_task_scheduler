mod common;

use std::num::NonZeroU32;
use std::time::Duration;

use common::TestDb;
use diesel_async::SimpleAsyncConnection;
use pg_task_scheduler::QueueName;
use pg_task_scheduler::SchedulerError;
use pg_task_scheduler::TaskId;
use pg_task_scheduler::TaskName;
use pg_task_scheduler::TaskStatus;
use pg_task_scheduler::WorkerId;
use pg_task_scheduler::store::AdminActionKind;
use pg_task_scheduler::store::ErrorFilter;
use pg_task_scheduler::store::FailedFilter;
use pg_task_scheduler::store::FailedStatus;
use pg_task_scheduler::store::QueuedCursor;
use pg_task_scheduler::store::{self};

fn nz(n: u32) -> NonZeroU32 {
    NonZeroU32::new(n).unwrap()
}

async fn sql(db: &TestDb, stmt: &str) {
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute(stmt).await.unwrap();
}

async fn id_of(db: &TestDb, key: &str) -> TaskId {
    TaskId(
        db.scalar(&format!(
            "SELECT id AS n FROM queue_tasks WHERE task_key = '{key}'"
        ))
        .await,
    )
}

/// Collect ids across pages, failing (not hanging) if the cursor never ends.
macro_rules! walk {
    ($cursor:ident => $call:expr) => {{
        let mut seen = Vec::new();
        let mut next = None;
        let mut finished = false;
        for _ in 0..20 {
            let page = {
                let $cursor = next.as_ref();
                $call.await.unwrap()
            };
            seen.extend(ids(&page.items));
            next = page.next;
            if next.is_none() {
                finished = true;
                break;
            }
        }
        assert!(finished, "cursor still Some after 20 pages; seen {seen:?}");
        seen
    }};
}

fn ids(rows: &[store::TaskRow]) -> Vec<TaskId> {
    rows.iter().map(|r| r.id).collect()
}

#[tokio::test]
async fn queued_page_matches_claim_order_across_segments() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, priority, due_at) VALUES \
         ('p0', 'job', 0, now() - interval '5 min'), \
         ('p10new', 'job', 10, now() - interval '1 min'), \
         ('p10old', 'job', 10, now() - interval '3 min'), \
         ('late', 'job', 0, now() + interval '2 hour'), \
         ('soon', 'job', 5, now() + interval '1 hour')",
        ),
    )
    .await;
    let want = [
        id_of(&db, "p10old").await,
        id_of(&db, "p10new").await,
        id_of(&db, "p0").await,
        id_of(&db, "soon").await,
        id_of(&db, "late").await,
    ];
    let mut conn = db.pool.get().await.unwrap();
    let q = QueueName::default();
    let p1 = store::queued_page(&mut conn, &q, None, nz(2))
        .await
        .unwrap();
    assert_eq!(ids(&p1.items), want[0..2]);
    let c1 = p1.next.unwrap();
    assert!(c1.due);
    assert_eq!(c1.position, 2);
    // The second page straddles both segments.
    let p2 = store::queued_page(&mut conn, &q, Some(&c1), nz(2))
        .await
        .unwrap();
    assert_eq!(ids(&p2.items), want[2..4]);
    let c2 = p2.next.unwrap();
    assert!(!c2.due);
    assert_eq!(c2.position, 4);
    let p3 = store::queued_page(&mut conn, &q, Some(&c2), nz(2))
        .await
        .unwrap();
    assert_eq!(ids(&p3.items), want[4..]);
    assert!(p3.next.is_none());
    // An exactly-full last page has no next either.
    let all = store::queued_page(&mut conn, &q, None, nz(5))
        .await
        .unwrap();
    assert_eq!(ids(&all.items), want);
    assert!(all.next.is_none());
    let other = store::queued_page(
        &mut conn,
        &QueueName::try_from("other").unwrap(),
        None,
        nz(5),
    )
    .await
    .unwrap();
    assert!(other.items.is_empty() && other.next.is_none());
    db.cleanup().await;
}

#[tokio::test]
async fn running_page_orders_by_lease_expiry() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads("INSERT INTO queue_tasks (task_key, task_name, status, attempts, locked_by, locked_until) VALUES \
         ('late', 'job', 'running', 1, 'w', now() + interval '10 min'), \
         ('soon', 'job', 'running', 1, 'w', now() + interval '1 min'), \
         ('mid', 'job', 'running', 1, 'w', now() + interval '5 min'), \
         ('queued', 'job', 'queued', 0, NULL, NULL)"),
    )
    .await;
    let mut conn = db.pool.get().await.unwrap();
    let p1 = store::running_page(&mut conn, None, nz(2)).await.unwrap();
    assert_eq!(
        ids(&p1.items),
        [id_of(&db, "soon").await, id_of(&db, "mid").await]
    );
    let p2 = store::running_page(&mut conn, p1.next.as_ref(), nz(2))
        .await
        .unwrap();
    assert_eq!(ids(&p2.items), [id_of(&db, "late").await]);
    assert!(p2.next.is_none());
    db.cleanup().await;
}

#[tokio::test]
async fn done_and_failed_pages_newest_first_with_filters() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) VALUES \
         ('d1', 'a', 'done', now() - interval '3 min'), \
         ('d2', 'a', 'done', now() - interval '1 min'), \
         ('dead1', 'a', 'dead', now() - interval '4 min'), \
         ('dead2', 'b', 'dead', now() - interval '3 min'), \
         ('dead3', 'a', 'dead', now() - interval '2 min'), \
         ('dead4', 'a', 'dead', now() - interval '1 min'), \
         ('canc', 'a', 'cancelled', now())",
        ),
    )
    .await;
    sql(
        &db,
        "INSERT INTO queue_task_errors (task_id, last_error) \
         SELECT id, v.last_error FROM queue_tasks t JOIN (VALUES \
             ('dead1', 'x'), ('dead2', 'x'), ('dead3', 'y'), ('dead4', 'x')\
         ) v(task_key, last_error) ON v.task_key = t.task_key",
    )
    .await;
    let mut conn = db.pool.get().await.unwrap();
    let p1 = store::done_page(&mut conn, None, nz(1)).await.unwrap();
    assert_eq!(ids(&p1.items), [id_of(&db, "d2").await]);
    let p2 = store::done_page(&mut conn, p1.next.as_ref(), nz(1))
        .await
        .unwrap();
    assert_eq!(ids(&p2.items), [id_of(&db, "d1").await]);
    assert!(p2.next.is_none());
    assert_eq!(p2.items[0].state.status(), TaskStatus::Done);

    let f = FailedFilter {
        task_name: Some(TaskName::try_from("a").unwrap()),
        error: ErrorFilter::Exact("x".into()),
    };
    let p = store::failed_page(&mut conn, FailedStatus::Dead, &f, None, nz(10))
        .await
        .unwrap();
    assert_eq!(
        ids(&p.items),
        [id_of(&db, "dead4").await, id_of(&db, "dead1").await]
    );
    assert!(p.next.is_none());
    // Unfiltered, paged: newest first, then the cursor continues.
    let none = FailedFilter::default();
    let p1 = store::failed_page(&mut conn, FailedStatus::Dead, &none, None, nz(3))
        .await
        .unwrap();
    assert_eq!(p1.items.len(), 3);
    let p2 = store::failed_page(
        &mut conn,
        FailedStatus::Dead,
        &none,
        p1.next.as_ref(),
        nz(3),
    )
    .await
    .unwrap();
    assert_eq!(ids(&p2.items), [id_of(&db, "dead1").await]);
    assert!(p2.next.is_none());
    let c = store::failed_page(&mut conn, FailedStatus::Cancelled, &none, None, nz(10))
        .await
        .unwrap();
    assert_eq!(ids(&c.items), [id_of(&db, "canc").await]);
    db.cleanup().await;
}

/// `Missing` lists only the NULL `last_error`, and `Exact("")` only the empty one, with or
/// without a task name (`FAILED_BY_NAME` and `FAILED`).
#[tokio::test]
async fn failed_page_filters_missing_and_empty_apart() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) VALUES \
         ('empty', 'a', 'dead', now() - interval '3 min'), \
         ('null', 'a', 'dead', now() - interval '2 min'), \
         ('x', 'a', 'dead', now() - interval '1 min')",
        ),
    )
    .await;
    sql(
        &db,
        "INSERT INTO queue_task_errors (task_id, last_error) \
         SELECT id, v.last_error FROM queue_tasks t JOIN (VALUES ('empty', ''), ('x', 'x')) \
         v(task_key, last_error) ON v.task_key = t.task_key",
    )
    .await;
    let (empty, null, x) = (
        id_of(&db, "empty").await,
        id_of(&db, "null").await,
        id_of(&db, "x").await,
    );
    let mut conn = db.pool.get().await.unwrap();
    for task_name in [None, Some(TaskName::try_from("a").unwrap())] {
        for (error, want) in [
            (ErrorFilter::Missing, vec![null]),
            (ErrorFilter::Exact(String::new()), vec![empty]),
            (ErrorFilter::Exact("x".into()), vec![x]),
            (ErrorFilter::Any, vec![x, null, empty]),
        ] {
            let f = FailedFilter {
                task_name: task_name.clone(),
                error,
            };
            let p = store::failed_page(&mut conn, FailedStatus::Dead, &f, None, nz(10))
                .await
                .unwrap();
            assert_eq!(ids(&p.items), want, "{f:?}");
        }
    }
    db.cleanup().await;
}

#[tokio::test]
async fn task_detail_has_attempts_and_actions() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads("INSERT INTO queue_tasks (task_key, task_name) VALUES ('t', 'job')"),
    )
    .await;
    let id = id_of(&db, "t").await;
    let mut conn = db.pool.get().await.unwrap();
    let claimed = store::claim(
        &mut conn,
        &WorkerId::generate(),
        &QueueName::default(),
        &[pg_task_scheduler::TaskName::try_from("job").unwrap()],
        NonZeroU32::new(1).unwrap(),
        common::lease(Duration::from_secs(60)),
    )
    .await
    .unwrap()
    .ready
    .pop()
    .unwrap();
    store::retry(&mut conn, &claimed.lease, "boom", Duration::from_secs(3600))
        .await
        .unwrap();
    store::cancel(
        &mut conn,
        id,
        &"ops".try_into().unwrap(),
        &"why".try_into().unwrap(),
    )
    .await
    .unwrap();

    let cap = nz(10);
    let d = store::task_detail(&mut conn, id, cap)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d.task.state.status(), TaskStatus::Cancelled);
    assert_eq!(d.attempts.len(), 1);
    assert_eq!(common::outcome(&d.attempts[0]), Some("retry"));
    assert_eq!(d.actions[0].kind(), AdminActionKind::Cancel);
    assert!(
        store::task_detail(&mut conn, TaskId(id.0 + 1000), cap)
            .await
            .unwrap()
            .is_none()
    );
    db.cleanup().await;
}

/// Following the cursors visits a long history exactly once, newest first, whatever the page
/// size: attempt numbers repeat after a replay, and bulk and single actions interleave.
#[tokio::test]
async fn task_history_pages_visit_every_entry_once() {
    let db = TestDb::new().await;
    sql(&db, &common::long_history(40)).await;
    let mut conn = db.pool.get().await.unwrap();
    let id = id_of(&db, "long").await;
    let cap = nz(10);
    let mut attempts = store::attempts(&mut conn, id).await.unwrap();
    attempts.reverse();
    let tokens: Vec<_> = attempts.iter().map(|a| a.lock_token.0).collect();
    assert_eq!(tokens, (1..=40).rev().collect::<Vec<_>>());
    let actions = store::task_actions(&mut conn, id, cap).await.unwrap();
    assert_eq!(actions.len(), 40);

    // 40 is a multiple of 8 (the last page is full) and not of 7; 100 holds everything.
    for size in [1, 7, 8, 100] {
        let limit = nz(size);
        let (mut seen, mut after) = (Vec::new(), None);
        loop {
            let page = store::attempts_page(&mut conn, id, after, limit)
                .await
                .unwrap();
            assert!(!page.items.is_empty() && page.items.len() <= size as usize);
            seen.extend(page.items);
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(
            format!("{seen:?}"),
            format!("{attempts:?}"),
            "page size {size}"
        );

        let (mut seen, mut after) = (Vec::new(), None);
        loop {
            let page = store::task_actions_page(&mut conn, id, after, limit, cap)
                .await
                .unwrap();
            assert!(!page.items.is_empty() && page.items.len() <= size as usize);
            seen.extend(page.items);
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(
            format!("{seen:?}"),
            format!("{actions:?}"),
            "page size {size}"
        );
    }
    // A task with no history, and the largest limit.
    let none = TaskId(id.0 + 1000);
    let p = store::attempts_page(&mut conn, none, None, nz(u32::MAX))
        .await
        .unwrap();
    assert!(p.items.is_empty() && p.next.is_none());
    let p = store::task_actions_page(&mut conn, none, None, nz(u32::MAX), cap)
        .await
        .unwrap();
    assert!(p.items.is_empty() && p.next.is_none());
    db.cleanup().await;
}

/// Page boundaries fall inside a same-priority group: the `priority = p` keyset branch.
#[tokio::test]
async fn queued_page_resumes_inside_equal_priority_group() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, priority, due_at) VALUES \
         ('a', 'job', 10, now() - interval '5 min'), \
         ('b', 'job', 10, now() - interval '4 min'), \
         ('c', 'job', 10, now() - interval '3 min'), \
         ('d', 'job', 10, now() - interval '2 min'), \
         ('low', 'job', 0, now() - interval '9 min')",
        ),
    )
    .await;
    let want = [
        id_of(&db, "a").await,
        id_of(&db, "b").await,
        id_of(&db, "c").await,
        id_of(&db, "d").await,
        id_of(&db, "low").await,
    ];
    let mut conn = db.pool.get().await.unwrap();
    let q = QueueName::default();
    let seen = walk!(cursor => store::queued_page(&mut conn, &q, cursor, nz(1)));
    assert_eq!(seen, want);
    db.cleanup().await;
}

/// Equal priority and due_at: the id tiebreak decides, and no row is skipped or repeated.
#[tokio::test]
async fn queued_page_breaks_ties_by_id() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, priority, due_at) \
             SELECT 't' || g, 'job', 10, '2020-01-01' FROM generate_series(1, 5) g",
        ),
    )
    .await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, due_at) \
             SELECT 'f' || g, 'job', '2999-01-01' FROM generate_series(1, 3) g",
        ),
    )
    .await;
    let mut conn = db.pool.get().await.unwrap();
    let q = QueueName::default();
    let seen = walk!(cursor => store::queued_page(&mut conn, &q, cursor, nz(2)));
    let mut sorted = seen.clone();
    sorted.sort_by_key(|i| i.0);
    sorted.dedup();
    assert_eq!(seen.len(), 8);
    // Due group (ids ascending), then the future group (ids ascending).
    assert_eq!(seen, sorted);
    db.cleanup().await;
}

#[tokio::test]
async fn done_and_failed_pages_break_completed_at_ties_by_id() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             SELECT 'd' || g, 'a', 'done', '2020-01-01' FROM generate_series(1, 5) g",
        ),
    )
    .await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             SELECT 'x' || g, 'a', 'dead', '2020-01-01' FROM generate_series(1, 5) g",
        ),
    )
    .await;
    let mut conn = db.pool.get().await.unwrap();
    let done = walk!(cursor => store::done_page(&mut conn, cursor, nz(2)));
    let f = FailedFilter {
        task_name: Some(TaskName::try_from("a").unwrap()),
        error: ErrorFilter::Any,
    };
    let dead =
        walk!(cursor => store::failed_page(&mut conn, FailedStatus::Dead, &f, cursor, nz(2)));
    for seen in [done, dead] {
        let mut want = seen.clone();
        want.sort_by_key(|i| std::cmp::Reverse(i.0));
        want.dedup();
        assert_eq!(seen.len(), 5);
        assert_eq!(seen, want);
    }
    db.cleanup().await;
}

#[tokio::test]
async fn first_pages_include_timestamps_past_year_9999() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) VALUES \
         ('done', 'a', 'done', '10000-01-01 00:00:00+00'), \
         ('dead', 'a', 'dead', '10000-01-01 00:00:00+00')",
        ),
    )
    .await;
    let mut conn = db.pool.get().await.unwrap();
    let done = store::done_page(&mut conn, None, nz(10)).await.unwrap();
    assert_eq!(ids(&done.items), [id_of(&db, "done").await]);
    let dead = store::failed_page(
        &mut conn,
        FailedStatus::Dead,
        &FailedFilter::default(),
        None,
        nz(10),
    )
    .await
    .unwrap();
    assert_eq!(ids(&dead.items), [id_of(&db, "dead").await]);
    db.cleanup().await;
}

#[tokio::test]
async fn the_last_instant_chrono_can_hold_appears_on_a_first_page() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) VALUES \
         ('last', 'a', 'done', '262142-12-31 23:59:59.999999+00')",
        ),
    )
    .await;
    let mut conn = db.pool.get().await.unwrap();
    let done = store::done_page(&mut conn, None, nz(10)).await.unwrap();
    assert_eq!(ids(&done.items), [id_of(&db, "last").await]);
    db.cleanup().await;
}

#[tokio::test]
async fn largest_page_limit_does_not_overflow() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let page = store::running_page(&mut conn, None, NonZeroU32::MAX)
        .await
        .unwrap();
    assert!(page.items.is_empty() && page.next.is_none());
    db.cleanup().await;
}

#[tokio::test]
async fn queued_cursor_at_max_position_is_invalid() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, due_at) \
         SELECT 'k' || g, 'job', now() - interval '1 hour' FROM generate_series(1, 2) g",
        ),
    )
    .await;
    let mut conn = db.pool.get().await.unwrap();
    let after = QueuedCursor {
        due: true,
        priority: i32::MAX,
        due_at: chrono::Utc::now() - chrono::Duration::days(1),
        id: 0,
        position: i64::MAX,
    };
    let r = store::queued_page(&mut conn, &QueueName::default(), Some(&after), nz(1)).await;
    assert!(matches!(r, Err(SchedulerError::InvalidCursor(_))), "{r:?}");
    db.cleanup().await;
}
