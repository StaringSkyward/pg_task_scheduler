#[path = "../../tests/common/mod.rs"]
mod common;
use axum::Extension;
use axum::Router;
use axum::body::Body;
use axum::http::Request;
use axum::http::StatusCode;
use axum::http::header;
use common::TestDb;
use diesel_async::SimpleAsyncConnection;
use pg_task_scheduler_admin::AdminConfig;
use pg_task_scheduler_admin::Operator;
use pg_task_scheduler_admin::router;
use tower::ServiceExt;

async fn sql(db: &TestDb, stmt: &str) {
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute(stmt).await.unwrap();
}

fn app(db: &TestDb) -> Router {
    router(db.pool.clone(), AdminConfig::default())
        .layer(Extension(Operator::new("ops@example".into()).unwrap()))
}

async fn get(app: Router, uri: &str) -> (StatusCode, String, String) {
    let res = app
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let ctype = res
        .headers()
        .get(header::CONTENT_TYPE)
        .map(|v| v.to_str().unwrap().to_owned())
        .unwrap_or_default();
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, ctype, String::from_utf8(body.to_vec()).unwrap())
}

const DUE_EMAIL: &str = "WITH t AS (INSERT INTO queue_tasks (task_key, task_name, queue, due_at) \
    VALUES ('e1', 'send', 'email', now() - interval '1 minute') RETURNING id) \
    INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t";

/// A worker row serving `queue` (limit 4), seen now and finished a task 5s ago.
fn worker_sql(queue: &str, last_seen_at: &str, lost_after: &str) -> String {
    format!(
        "WITH w AS (\
             INSERT INTO queue_workers (worker_id, last_seen_at, lost_after) \
             VALUES ('w1', {last_seen_at}, {lost_after}) \
             RETURNING worker_id\
         ) \
         INSERT INTO queue_worker_statuses (worker_id, status) \
         SELECT worker_id, 'healthy' FROM w; \
         INSERT INTO queue_worker_labels (worker_id, label) VALUES ('w1', 'box'); \
         INSERT INTO queue_worker_queues (worker_id, queue, slot_limit, in_use) \
         VALUES ('w1', '{queue}', 4, 0); \
         INSERT INTO queue_worker_queue_finishes (worker_id, queue, last_finished_at) \
         VALUES ('w1', '{queue}', now() - interval '5 seconds'); \
         INSERT INTO queue_worker_task_names (worker_id, task_name) VALUES ('w1', 'send')"
    )
}

#[tokio::test]
async fn overview_empty_install_renders() {
    let db = TestDb::new().await;
    let (status, _, body) = get(app(&db), "/").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("No workers registered"), "{body}");
    db.cleanup().await;
}

/// The overview's queue-table cells for `queue`, keyed by column header, tags stripped.
fn queue_row(body: &str, queue: &str) -> std::collections::HashMap<String, String> {
    let strip = |html: &str| {
        let mut out = String::new();
        let mut in_tag = false;
        for c in html.chars() {
            match c {
                '<' => in_tag = true,
                '>' => in_tag = false,
                c if !in_tag => out.push(c),
                _ => {}
            }
        }
        out.trim().to_owned()
    };
    let table = body
        .split("<h2>Queues</h2>")
        .nth(1)
        .and_then(|t| t.split("</table>").next())
        .expect("queue table");
    let headers: Vec<String> = table
        .split("<th>")
        .skip(1)
        .map(|h| strip(h.split("</th>").next().unwrap()))
        .collect();
    let link = format!("href=\"/queued?queue={queue}\"");
    let row = table
        .split("<tr>")
        .find(|r| r.contains(&link))
        .expect("queue row");
    let cells = row
        .split("<td>")
        .skip(1)
        .map(|c| strip(c.split("</td>").next().unwrap()));
    headers.into_iter().zip(cells).collect()
}

#[tokio::test]
async fn overview_shows_queued_total_beside_due() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, queue, due_at) \
         SELECT 'k' || g, 'send', 'email', \
                CASE WHEN g <= 2 THEN now() - interval '1 minute' \
                     ELSE now() + interval '1 hour' END \
         FROM generate_series(1, 5) g",
        ),
    )
    .await;
    let (status, _, body) = get(app(&db), "/").await;
    assert_eq!(status, StatusCode::OK);
    let row = queue_row(&body, "email");
    assert_eq!(row.get("Queued").map(String::as_str), Some("5"), "{row:?}");
    assert_eq!(row.get("Due").map(String::as_str), Some("2"), "{row:?}");
    db.cleanup().await;
}

#[tokio::test]
async fn overview_alerts_unserved_queue() {
    let db = TestDb::new().await;
    sql(&db, DUE_EMAIL).await;
    let (status, _, body) = get(app(&db), "/").await;
    assert_eq!(status, StatusCode::OK);
    let alert = body.split("data-alert-key").nth(1).expect("alert present");
    assert!(alert.contains("email"), "{body}");
    assert!(body.contains("stalled"), "{body}");
    db.cleanup().await;
}

#[tokio::test]
async fn overview_shows_registered_worker_and_healthy_queue() {
    let db = TestDb::new().await;
    sql(&db, DUE_EMAIL).await;
    sql(
        &db,
        &worker_sql("email", "now()", "now() + interval '1 minute'"),
    )
    .await;
    let (_, _, body) = get(app(&db), "/").await;
    assert!(body.contains("box"), "{body}");
    assert!(body.contains("healthy"), "{body}");
    assert!(!body.contains("data-alert-key"), "{body}");
    db.cleanup().await;
}

#[tokio::test]
async fn lost_worker_does_not_serve_queue() {
    let db = TestDb::new().await;
    sql(&db, DUE_EMAIL).await;
    sql(
        &db,
        &worker_sql(
            "email",
            "now() - interval '1 minute'",
            "now() - interval '1 second'",
        ),
    )
    .await;
    let (_, _, body) = get(app(&db), "/").await;
    let alert = body.split("data-alert-key").nth(1).expect("alert present");
    assert!(alert.contains("email"), "{body}");
    assert!(body.contains("stalled"), "{body}");
    assert!(body.contains("no live worker"), "{body}");
    db.cleanup().await;
}

#[tokio::test]
async fn overview_links_respect_base_path() {
    let db = TestDb::new().await;
    sql(&db, DUE_EMAIL).await;
    let config = AdminConfig {
        base_path: "/admin".into(),
        ..Default::default()
    };
    let app = Router::new()
        .nest("/admin", router(db.pool.clone(), config))
        .layer(Extension(Operator::new("ops@example".into()).unwrap()));
    let (status, _, body) = get(app.clone(), "/admin").await;
    assert_eq!(status, StatusCode::OK);
    let mut seen = 0;
    for attr in ["href=\"", "src=\"", "action=\""] {
        for part in body.split(attr).skip(1) {
            let url = part.split('"').next().unwrap();
            assert!(url.starts_with("/admin/"), "{attr}{url}");
            seen += 1;
        }
    }
    assert!(seen >= 3, "{body}");
    let (status, ctype, _) = get(app.clone(), "/admin/assets/admin.css").await;
    assert_eq!(
        (status, ctype.as_str()),
        (StatusCode::OK, "text/css; charset=utf-8")
    );
    let (status, ctype, _) = get(app, "/admin/assets/admin.js").await;
    assert_eq!(
        (status, ctype.as_str()),
        (StatusCode::OK, "text/javascript; charset=utf-8")
    );
    db.cleanup().await;
}

#[tokio::test]
async fn overview_reports_database_error() {
    let db = TestDb::new().await;
    sql(&db, "DROP TABLE queue_tasks CASCADE").await;
    let (status, _, body) = get(app(&db), "/").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("Overview unavailable"), "{body}");
    assert!(!body.contains("healthy"), "{body}");
    db.cleanup().await;
}

#[tokio::test]
async fn overview_requires_operator() {
    let db = TestDb::new().await;
    let (status, _, _) = get(router(db.pool.clone(), AdminConfig::default()), "/").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    db.cleanup().await;
}

/// The `href` values on a page, with HTML entities of `&` undone.
fn hrefs(body: &str) -> Vec<String> {
    body.split("href=\"")
        .skip(1)
        .map(|p| p.split('"').next().unwrap().replace("&amp;", "&"))
        .collect()
}

/// Every `<td>` cell text of the first `<td>` column, in row order (ids here).
fn first_cells(body: &str, nth: usize) -> Vec<String> {
    body.split("<tr")
        .skip(2)
        .map(|r| {
            r.split("<td")
                .nth(nth + 1)
                .unwrap_or("")
                .trim_start_matches(|c| c != '>')[1..]
                .split("</td>")
                .next()
                .unwrap()
                .trim()
                .to_owned()
        })
        .collect()
}

#[tokio::test]
async fn queued_page_lists_in_dequeue_order_with_next_link() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, queue, priority, due_at) \
         SELECT 'k' || g, 'n', 'q', CASE WHEN g = 60 THEN 9 ELSE 0 END, \
                now() - interval '1 hour' + g * interval '1 second' \
         FROM generate_series(1, 60) g",
        ),
    )
    .await;
    let (status, _, body) = get(app(&db), "/queued?queue=q").await;
    assert_eq!(status, StatusCode::OK);
    let ids = first_cells(&body, 1);
    assert_eq!(ids.len(), 50, "{body}");
    // The highest priority task (last inserted) comes first.
    assert!(ids[0].contains(">60<"), "{ids:?}");
    let next = hrefs(&body)
        .into_iter()
        .find(|h| h.contains("position="))
        .expect("next link");
    let (status, _, body2) = get(app(&db), &next).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first_cells(&body2, 1).len(), 10, "{body2}");
    assert!(!hrefs(&body2).iter().any(|h| h.contains("position=")));
    // A malformed cursor is a 400.
    let (status, _, _) = get(app(&db), "/queued?queue=q&id=x&position=1").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    db.cleanup().await;
}

#[tokio::test]
async fn queued_without_queue_offers_known_queues() {
    let db = TestDb::new().await;
    sql(&db, DUE_EMAIL).await;
    let (status, _, body) = get(app(&db), "/queued").await;
    assert_eq!(status, StatusCode::OK);
    assert!(hrefs(&body).contains(&"/queued?queue=email".to_owned()));
    db.cleanup().await;
}

#[tokio::test]
async fn all_list_routes_resolve() {
    let db = TestDb::new().await;
    for p in [
        "/workers",
        "/running",
        "/completed",
        "/failed",
        "/cancelled",
    ] {
        let (status, _, _) = get(app(&db), p).await;
        assert_eq!(status, StatusCode::OK, "{p}");
    }
    db.cleanup().await;
}

const DEAD: &str = "WITH t AS (INSERT INTO queue_tasks (task_key, task_name, queue, status, completed_at) \
    VALUES ('d1', 'a', 'q', 'dead', now()), ('d2', 'b', 'q', 'dead', now()), \
           ('d3', 'a', 'q', 'dead', now()), ('c1', 'a', 'q', 'cancelled', now()) \
    RETURNING id, task_key), p AS (\
    INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t) \
    INSERT INTO queue_task_errors (task_id, last_error) \
    SELECT id, CASE WHEN task_key = 'd3' THEN 'other' ELSE 'boom' END FROM t WHERE task_key <> 'c1'";

#[tokio::test]
async fn failed_page_filters_by_group() {
    let db = TestDb::new().await;
    sql(&db, DEAD).await;
    let (_, _, body) = get(app(&db), "/failed").await;
    assert_eq!(first_cells(&body, 0).len(), 3, "{body}");
    let (_, _, body) = get(
        app(&db),
        "/failed?task_name=a&error_filter=exact&error=boom",
    )
    .await;
    assert_eq!(first_cells(&body, 0).len(), 1, "{body}");
    let (_, _, body) = get(app(&db), "/cancelled").await;
    assert_eq!(first_cells(&body, 0).len(), 1, "{body}");
    db.cleanup().await;
}

#[tokio::test]
async fn task_page_shows_attempts_and_404s() {
    let db = TestDb::new().await;
    sql(&db, DEAD).await;
    sql(
        &db,
        "INSERT INTO queue_task_attempts (task_id, attempt_no, lock_token, worker_id, finished_at, outcome, error) \
         SELECT id, 1, 1, 'worker-7', now(), 'dead', 'boom' FROM queue_tasks WHERE task_key = 'd1'",
    )
    .await;
    let (status, _, body) = get(app(&db), "/tasks/1").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.contains("<td>worker-7</td>"), "{body}");
    assert!(body.contains("<pre>"), "{body}");
    let (status, _, _) = get(app(&db), "/tasks/99999").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    db.cleanup().await;
}

/// The numbers `g` of every `{prefix}-g-` cell on a page, in row order.
fn marked(body: &str, prefix: &str) -> Vec<u32> {
    body.split(&format!("<td>{prefix}-"))
        .skip(1)
        .map(|cell| cell.split('-').next().unwrap().parse().unwrap())
        .collect()
}

/// A task released and replayed many times shows its newest attempts and actions first, a page
/// of each. Each table's link pages that table and keeps the other's place.
#[tokio::test]
async fn a_long_task_history_is_paged() {
    let db = TestDb::new().await;
    sql(&db, &common::long_history(120)).await;
    let next = |body: &str, text: &str| {
        let (before, _) = body.split_once(&format!("\">{text}</a>"))?;
        let (_, href) = before.rsplit_once("href=\"")?;
        Some(href.replace("&amp;", "&").replace("&#38;", "&"))
    };
    let newest_first = |from: u32, to: u32| (to..=from).rev().collect::<Vec<_>>();

    let (status, _, first) = get(app(&db), "/tasks/1").await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(marked(&first, "w"), newest_first(120, 71));
    assert_eq!(marked(&first, "r"), newest_first(120, 71));

    // Page the attempts once, then the actions to their end: the attempts stay where they were.
    let (_, _, second) = get(app(&db), &next(&first, "Older attempts").unwrap()).await;
    assert_eq!(marked(&second, "w"), newest_first(70, 21));
    assert_eq!(marked(&second, "r"), newest_first(120, 71));
    let (_, _, third) = get(app(&db), &next(&second, "Older actions").unwrap()).await;
    assert_eq!(marked(&third, "w"), newest_first(70, 21));
    assert_eq!(marked(&third, "r"), newest_first(70, 21));
    let (_, _, last) = get(app(&db), &next(&third, "Older actions").unwrap()).await;
    assert_eq!(marked(&last, "w"), newest_first(70, 21));
    assert_eq!(marked(&last, "r"), newest_first(20, 1));
    assert_eq!(next(&last, "Older actions"), None);
    let (_, _, last) = get(app(&db), &next(&last, "Older attempts").unwrap()).await;
    assert_eq!(marked(&last, "w"), newest_first(20, 1));
    assert_eq!(marked(&last, "r"), newest_first(20, 1));
    assert_eq!(next(&last, "Older attempts"), None);

    let (status, _, _) = get(app(&db), "/tasks/1?attempts_before=x").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    db.cleanup().await;
}

#[tokio::test]
async fn names_with_url_characters_round_trip() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, queue, due_at) \
         VALUES ('u1', 'a&b=c', 'eu/bulk & co #1', now() - interval '1 minute'), \
                ('u2', 'other', 'plain', now() - interval '1 minute')",
        ),
    )
    .await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, queue, status, completed_at) \
         VALUES ('u3', 'a&b=c', 'q', 'dead', now()), ('u4', 'a&b=c', 'q', 'dead', now())",
        ),
    )
    .await;
    sql(
        &db,
        "INSERT INTO queue_task_errors (task_id, last_error) \
         SELECT id, CASE task_key WHEN 'u3' THEN 'x&y' ELSE 'x' END \
         FROM queue_tasks WHERE task_key IN ('u3', 'u4')",
    )
    .await;
    let (_, _, body) = get(app(&db), "/").await;
    let links = hrefs(&body);
    let q = links
        .iter()
        .find(|h| h.contains("queued?queue=eu"))
        .expect("queue link");
    let (status, _, page) = get(app(&db), q).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first_cells(&page, 1).len(), 1, "{page}");
    assert!(page.contains("a&amp;b=c"), "{page}");
    // The failure group for error `x&y` lists exactly that task.
    let g = links
        .iter()
        .find(|h| h.contains("failed?task_name=") && h.contains("x%26y"))
        .expect("group link");
    let (status, _, page) = get(app(&db), g).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first_cells(&page, 0).len(), 1, "{page}");
    db.cleanup().await;
}

/// A dead letter with an invalid key opens, showing the raw key and why it is invalid.
#[tokio::test]
async fn task_page_shows_why_a_task_key_is_invalid() {
    let db = TestDb::new().await;
    // Simulates a database whose CHECK was dropped by hand, which `StoredTaskKey` still covers.
    db.drop_constraint("queue_tasks", "queue_tasks_task_key_identifier")
        .await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, queue, status, completed_at) \
         VALUES (repeat('k', 300), 'n', 'q', 'dead', now())",
        ),
    )
    .await;
    sql(
        &db,
        "INSERT INTO queue_task_errors (task_id, last_error) SELECT id, 'e' FROM queue_tasks",
    )
    .await;
    let (status, _, body) = get(app(&db), "/tasks/1").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains(&"k".repeat(300)), "{body}");
    assert!(
        body.contains(
            r#"<small class="invalid">invalid: identifier must be at most 255 characters</small>"#
        ),
        "{body}"
    );
    db.cleanup().await;
}

#[tokio::test]
async fn task_data_is_escaped() {
    let db = TestDb::new().await;
    sql(
        &db,
        "WITH t AS (INSERT INTO queue_tasks (task_key, task_name, queue, status, completed_at) \
         VALUES ('x1', 'n', 'q', 'dead', now()) RETURNING id), p AS (\
         INSERT INTO queue_task_payloads (task_id, payload) \
         SELECT id, '{\"x\":\"<script>alert(1)</script>\"}' FROM t) \
         INSERT INTO queue_task_errors (task_id, last_error) SELECT id, '<b>boom</b>' FROM t",
    )
    .await;
    sql(
        &db,
        "INSERT INTO queue_admin_actions (action, task_id, task_name, queue, operator, reason) \
         SELECT 'cancel', id, task_name, queue, 'op', '<i>r</i>' FROM queue_tasks",
    )
    .await;
    sql(
        &db,
        "WITH w AS (\
             INSERT INTO queue_workers (worker_id, lost_after) \
             VALUES ('w1', now() + interval '1 minute') RETURNING worker_id\
         ), s AS (\
             INSERT INTO queue_worker_statuses (worker_id, status) \
             SELECT worker_id, 'healthy' FROM w\
         ) \
         INSERT INTO queue_worker_labels (worker_id, label) \
         SELECT worker_id, '<u>w</u>' FROM w",
    )
    .await;
    for (path, want, raw) in [
        (
            "/tasks/1",
            ["&lt;script&gt;", "&lt;b&gt;boom", "&lt;i&gt;r"],
            ["<script>", "<b>boom", "<i>r"],
        ),
        (
            "/workers",
            ["&lt;u&gt;w", "&lt;u&gt;w", "&lt;u&gt;w"],
            ["<u>w", "<u>w", "<u>w"],
        ),
        (
            "/failed",
            ["&lt;b&gt;boom", "&lt;b&gt;boom", "&lt;b&gt;boom"],
            ["<b>boom", "<b>boom", "<b>boom"],
        ),
    ] {
        let (status, _, body) = get(app(&db), path).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        for (w, r) in want.iter().zip(raw) {
            assert!(body.contains(w), "{path} {w}\n{body}");
            assert!(!body.contains(r), "{path} {r}\n{body}");
        }
    }
    db.cleanup().await;
}

/// The failure groups' "Failed attempts" header names the span its capped scan covered.
#[tokio::test]
async fn failed_attempts_header_shows_covered_span() {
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
                  now(), 'retry', 'boom' \
           FROM generate_series(1, 3) g",
    )
    .await;
    let (_, _, body) = get(app(&db), "/").await;
    assert!(body.contains("<th>Failed attempts (1h)</th>"), "{body}");
    let config = AdminConfig {
        overview: pg_task_scheduler::store::OverviewParams {
            count_cap: std::num::NonZeroU32::new(2).unwrap(),
            ..Default::default()
        },
        ..Default::default()
    };
    let capped = router(db.pool.clone(), config)
        .layer(Extension(Operator::new("ops@example".into()).unwrap()));
    let (_, _, body) = get(capped, "/").await;
    assert!(body.contains("<th>Failed attempts (last 2m"), "{body}");
    db.cleanup().await;
}

/// A failure group whose retries lie beyond a capped scan shows `0+`, never an exact `0`.
#[tokio::test]
async fn a_failed_attempt_count_cut_short_at_zero_shows_0_plus() {
    let db = TestDb::new().await;
    sql(&db, common::RETRY_BEYOND_THE_CAP).await;
    let config = AdminConfig {
        overview: pg_task_scheduler::store::OverviewParams {
            count_cap: std::num::NonZeroU32::new(2).unwrap(),
            ..Default::default()
        },
        ..Default::default()
    };
    let capped = router(db.pool.clone(), config)
        .layer(Extension(Operator::new("ops@example".into()).unwrap()));
    let (_, _, body) = get(capped, "/").await;
    assert!(
        body.contains("<td><code>boom</code></td><td>1</td><td>0+</td>"),
        "{body}"
    );
    sql(
        &db,
        "DELETE FROM queue_task_attempts WHERE outcome = 'retry'",
    )
    .await;
    let (_, _, body) = get(app(&db), "/").await;
    assert!(
        body.contains("<td><code>boom</code></td><td>1</td><td>0</td>"),
        "{body}"
    );
    db.cleanup().await;
}

/// A schedule action is listed in recent actions by the schedule's name; it changed no task.
#[cfg(feature = "cron")]
#[tokio::test]
async fn overview_lists_a_schedule_action() {
    let db = TestDb::new().await;
    let id = db
        .insert_job(
            "nightly",
            "0 3 * * *",
            chrono::Utc::now() + chrono::Duration::hours(1),
        )
        .await;
    let mut conn = db.pool.get().await.unwrap();
    let applied = pg_task_scheduler::store::pause_schedule(
        &mut conn,
        pg_task_scheduler::JobId(id),
        &common::op(),
        &common::why(),
    )
    .await
    .unwrap();
    assert_eq!(applied, pg_task_scheduler::jobs::Applied::Changed);
    drop(conn);
    let (status, _, body) = get(app(&db), "/").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.contains("<td>pause schedule nightly</td><td>0</td><td>why</td>"),
        "{body}"
    );
    db.cleanup().await;
}
