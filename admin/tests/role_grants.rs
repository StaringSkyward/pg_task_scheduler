//! Runs the admin router under the exact PostgreSQL role documented in `admin/README.md`.
//!
//! The grant list is read from the README at run time, so this smoke test and the recipe
//! cannot drift. Set `PGTS_ADMIN_README` to a scratch copy to prove a missing grant fails.

#[path = "../../tests/common/mod.rs"]
mod common;

use std::future::Future;
use std::time::Duration;

use axum::Extension;
use axum::Router;
use axum::body::Body;
use axum::http::Method;
use axum::http::Request;
use axum::http::StatusCode;
use axum::http::header;
use common::TestDb;
use common::url_for_role;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::SimpleAsyncConnection;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::pooled_connection::deadpool::Pool;
use pg_task_scheduler_admin::AdminConfig;
use pg_task_scheduler_admin::Operator;
use pg_task_scheduler_admin::router;
use tower::ServiceExt;
use uuid::Uuid;

/// `## Database role`'s heading level.
const DATABASE_ROLE: &str = "## Database role";

/// The heading level of a Markdown ATX heading, if `line` is one.
fn heading_level(line: &str) -> Option<usize> {
    let line = line.trim_end();
    let hashes = line.bytes().take_while(|b| *b == b'#').count();
    if hashes == 0 || hashes > 6 {
        return None;
    }
    (line.as_bytes().get(hashes) == Some(&b' ')).then_some(hashes)
}

/// The lines under `## Database role`, stopping at the next heading of the same or higher level.
fn database_role_section(markdown: &str) -> Result<Vec<&str>, String> {
    let mut found = false;
    let mut lines = Vec::new();
    for line in markdown.lines() {
        if !found {
            if line.trim_end() == DATABASE_ROLE {
                found = true;
            }
            continue;
        }
        if heading_level(line).is_some_and(|level| level <= 2) {
            break;
        }
        lines.push(line);
    }
    if !found {
        return Err(format!("README is missing the `{DATABASE_ROLE}` section"));
    }
    if lines.iter().all(|line| line.trim().is_empty()) {
        return Err(format!("the `{DATABASE_ROLE}` section is empty"));
    }
    Ok(lines)
}

/// The content of the section's first ```sql fence, requiring a closing fence.
fn fenced_sql(section: &[&str]) -> Result<String, String> {
    let start = section
        .iter()
        .position(|line| line.trim_end() == "```sql")
        .ok_or_else(|| format!("the `{DATABASE_ROLE}` section has no ```sql block"))?;
    let end = section
        .iter()
        .skip(start + 1)
        .position(|line| line.trim_end() == "```")
        .ok_or_else(|| format!("the ```sql block in `{DATABASE_ROLE}` is unclosed"))?;
    Ok(section[start + 1..start + 1 + end].join("\n"))
}

/// The documented role. The harness's own starts with it, so a name PostgreSQL refuses (one
/// starting with `pg_`) fails here too.
const ADMIN_ROLE: &str = "task_admin";

/// The only non-GRANT statement the recipe may contain; the harness creates its own role.
const CREATE_ROLE_PLACEHOLDER: &str = "CREATE ROLE task_admin LOGIN PASSWORD '...'";

/// Remove line comments without touching quoted text. If a line has a quote before a `--`,
/// the line is left alone: the statement validator then rejects it as ambiguous.
fn strip_comments(sql: &str) -> String {
    sql.lines()
        .map(|line| {
            if line.trim_start().starts_with("--") {
                return "";
            }
            match line.find("--") {
                Some(at) if !line[..at].contains(['\'', '"']) => &line[..at],
                _ => line,
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The recipe's GRANT statements. GRANTs in the recipe are unquoted, so rejecting any quote
/// or residual `--` makes naive `;` splitting provably safe: a statement can no longer hide in
/// an escape string, a quoted identifier, or a comment. Only the exact documented CREATE ROLE
/// placeholder is skipped.
fn parse_recipe(markdown: &str) -> Result<Vec<String>, String> {
    let section = database_role_section(markdown)?;
    let sql = fenced_sql(&section)?;
    let stripped = strip_comments(&sql);
    let mut grants = Vec::new();
    for raw in stripped.split(';') {
        let statement = raw.trim();
        if statement.is_empty() {
            continue;
        }
        if statement == CREATE_ROLE_PLACEHOLDER {
            continue;
        }
        if !statement.starts_with("GRANT ") {
            return Err(format!(
                "`{DATABASE_ROLE}` has a non-GRANT statement: {statement}"
            ));
        }
        if statement.contains(['\'', '"']) || statement.contains("--") {
            return Err(format!(
                "`{DATABASE_ROLE}` has a quote or comment ambiguity in a GRANT: {statement}"
            ));
        }
        grants.push(statement.to_owned());
    }
    if grants.is_empty() {
        return Err(format!("`{DATABASE_ROLE}` has no GRANT statements"));
    }
    Ok(grants)
}

fn read_recipe() -> Result<String, String> {
    let path = std::env::var("PGTS_ADMIN_README")
        .unwrap_or_else(|_| concat!(env!("CARGO_MANIFEST_DIR"), "/README.md").to_owned());
    std::fs::read_to_string(&path).map_err(|e| format!("read {path}: {e}"))
}

/// The README's statement for a queue in a schema of its own, `task_queue`.
const SEARCH_PATH: &str = "ALTER ROLE task_admin SET search_path = task_queue;";

/// Apply the placeholder role and schema to the recipe's GRANT statements, as the README says to.
fn render(grants: &[String], role: &str, schema: &str) -> String {
    grants
        .iter()
        .map(|s| {
            s.replace(ADMIN_ROLE, role)
                .replace("SCHEMA public", &format!("SCHEMA \"{schema}\""))
                .replace("public.", &format!("\"{schema}\"."))
        })
        .collect::<Vec<_>>()
        .join(";\n")
}

/// The documented search path for `role`'s later logins.
fn search_path(role: &str, schema: &str) -> Result<String, String> {
    if !read_recipe()?.contains(SEARCH_PATH) {
        return Err(format!("README is missing `{SEARCH_PATH}`"));
    }
    Ok(SEARCH_PATH
        .replace(ADMIN_ROLE, role)
        .replace("task_queue", &format!("\"{schema}\"")))
}

/// The recipe's grants, keeping the cron grants only when their tables exist.
fn documented_grants(role: &str, schema: &str) -> Result<String, String> {
    let grants = parse_recipe(&read_recipe()?)?;
    let grants: Vec<String> = grants
        .into_iter()
        .filter(|s| cfg!(feature = "cron") || !s.contains("scheduler_"))
        .collect();
    Ok(render(&grants, role, schema))
}

/// The read-only subset: schema usage and table SELECTs.
fn select_grants(role: &str, schema: &str) -> Result<String, String> {
    let grants = parse_recipe(&read_recipe()?)?;
    let grants: Vec<String> = grants
        .into_iter()
        .filter(|s| {
            (cfg!(feature = "cron") || !s.contains("scheduler_"))
                && (s.starts_with("GRANT USAGE") || s.starts_with("GRANT SELECT"))
        })
        .collect();
    Ok(render(&grants, role, schema))
}

/// A pool of plain logins, like the standalone server's: only the role's own settings apply.
fn login_pool(url: &str) -> Pool<AsyncPgConnection> {
    Pool::builder(AsyncDieselConnectionManager::new(url))
        .build()
        .expect("role pool")
}

/// The cleanup deadline, applied both to the server session and to the whole future.
const CLEANUP_DEADLINE: Duration = Duration::from_secs(10);

/// Run `future`, turning a missed deadline into the caller's error type.
async fn with_deadline<F, T>(deadline: Duration, future: F) -> Result<T, String>
where
    F: Future<Output = Result<T, String>>,
{
    tokio::time::timeout(deadline, future)
        .await
        .map_err(|_| format!("cleanup timed out after {deadline:?}"))?
}

/// Remove the scratch schema and, when it was created, the role. Every step is attempted so a
/// failure still removes the rest.
async fn cleanup_sql(
    url: &str,
    schema: &str,
    role: &str,
    role_created: bool,
) -> Result<(), String> {
    let mut conn = AsyncPgConnection::establish(url)
        .await
        .map_err(|e| format!("cleanup connection: {e}"))?;
    let mut errors = Vec::new();
    if let Err(e) = conn
        .batch_execute("SET statement_timeout = '10s'; SET lock_timeout = '10s'")
        .await
    {
        errors.push(format!("set cleanup timeouts: {e}"));
    }
    if let Err(e) = conn
        .batch_execute(&format!(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '{role}'"
        ))
        .await
    {
        errors.push(format!("terminate role sessions: {e}"));
    }
    if let Err(e) = conn
        .batch_execute(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
        .await
    {
        errors.push(format!("drop schema: {e}"));
    }
    if role_created {
        if let Err(e) = conn.batch_execute(&format!("DROP OWNED BY {role}")).await {
            errors.push(format!("drop owned: {e}"));
        }
        if let Err(e) = conn
            .batch_execute(&format!("DROP ROLE IF EXISTS {role}"))
            .await
        {
            errors.push(format!("drop role: {e}"));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

/// Owns the scratch schema from `TestDb::bare()` and the role, so setup failures still clean up.
struct Harness {
    db: TestDb,
    url: String,
    role: String,
    password: String,
    role_created: bool,
    role_pool: Option<Pool<AsyncPgConnection>>,
    cleaned: bool,
}

impl Harness {
    async fn new(read_only: bool) -> Self {
        // The schema exists now; create the guard before installing migrations, creating the
        // role, granting, or seeding, any of which can fail.
        let db = TestDb::bare().await;
        let mut harness = Harness {
            url: common::database_url(),
            role: format!("{ADMIN_ROLE}_{}", Uuid::new_v4().simple()),
            password: Uuid::new_v4().simple().to_string(),
            role_created: false,
            role_pool: None,
            db,
            cleaned: false,
        };
        harness.setup(read_only).await;
        harness
    }

    async fn setup(&mut self, read_only: bool) {
        self.db
            .install(include_str!(
                "../../migrations/0001_create_queue_tables/up.sql"
            ))
            .await;
        self.db
            .install(include_str!("../../migrations/0003_admin/up.sql"))
            .await;
        #[cfg(feature = "cron")]
        self.db
            .install(include_str!(
                "../../migrations/0002_create_schedule_tables/up.sql"
            ))
            .await;

        let role = self.role.clone();
        let password = self.password.clone();
        let grants = if read_only {
            select_grants(&role, &self.db.schema)
        } else {
            documented_grants(&role, &self.db.schema)
        }
        .expect("parse README grants");
        let mut admin = self.db.pool.get().await.expect("admin connection");
        admin
            .batch_execute(&format!(
                "CREATE ROLE {role} LOGIN PASSWORD '{password}' \
                 NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS"
            ))
            .await
            .expect("create role");
        self.role_created = true;
        // These functions are PUBLIC-executable by default; revoke that in the scratch schema
        // only, so the recipe's explicit grants are actually required.
        admin
            .batch_execute(
                "REVOKE EXECUTE ON FUNCTION queue_is_identifier(text), \
                 queue_is_nonblank(text) FROM PUBLIC",
            )
            .await
            .expect("revoke PUBLIC execute");
        drop(admin);
        // A fresh session on the default search path, which does not name the queue's schema: the
        // operator who runs the recipe need not have set one.
        let mut grantor = AsyncPgConnection::establish(&self.url)
            .await
            .expect("grantor connection");
        grantor
            .batch_execute(&grants)
            .await
            .expect("apply documented grants");
        grantor
            .batch_execute(&search_path(&role, &self.db.schema).expect("README search path"))
            .await
            .expect("set documented search path");
        drop(grantor);
        seed(&self.db).await;
        self.role_pool = Some(login_pool(&url_for_role(&self.url, &role, &password)));
    }

    fn role(&self) -> &str {
        &self.role
    }

    fn close_pools(&mut self) {
        if let Some(pool) = self.role_pool.take() {
            pool.close();
        }
        self.db.pool.close();
    }

    /// Normal cleanup: every step runs, and any failure (including a timeout) is surfaced.
    async fn cleanup(mut self) -> Result<(), String> {
        self.close_pools();
        let result = with_deadline(
            CLEANUP_DEADLINE,
            cleanup_sql(&self.url, &self.db.schema, &self.role, self.role_created),
        )
        .await;
        self.cleaned = result.is_ok();
        result
    }
}

/// Best-effort cleanup when an assertion panics before `cleanup`. The thread is detached and
/// `Drop` waits at most the deadline plus a small margin, so a stuck cleanup cannot block.
impl Drop for Harness {
    fn drop(&mut self) {
        if self.cleaned {
            return;
        }
        self.close_pools();
        let url = self.url.clone();
        let schema = self.db.schema.clone();
        let role = self.role.clone();
        let role_created = self.role_created;
        let (done, finished) = std::sync::mpsc::channel();
        let _ = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("cleanup runtime");
            let _ = runtime.block_on(with_deadline(
                CLEANUP_DEADLINE,
                cleanup_sql(&url, &schema, &role, role_created),
            ));
            let _ = done.send(());
        });
        let _ = finished.recv_timeout(CLEANUP_DEADLINE + Duration::from_secs(2));
    }
}

async fn seed(db: &TestDb) {
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute(
        r#"
        -- one task in every state the pages and actions read
        WITH t AS (INSERT INTO queue_tasks (task_key, task_name, queue)
                   VALUES ('k-queued', 'queued-task', 'default') RETURNING id)
        INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t;

        WITH t AS (INSERT INTO queue_tasks
                   (task_key, task_name, queue, status, attempts, locked_by, locked_until)
                   VALUES ('k-running', 'running-task', 'default', 'running', 1, 'w1',
                           now() + interval '5 minutes') RETURNING id)
        INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t;

        INSERT INTO queue_task_attempts (task_id, attempt_no, lock_token, worker_id)
        SELECT id, 1, lock_token, 'w1' FROM queue_tasks WHERE task_key = 'k-running';

        WITH t AS (INSERT INTO queue_tasks
                   (task_key, task_name, queue, status, attempts, completed_at)
                   VALUES ('k-done', 'done-task', 'default', 'done', 1, now()) RETURNING id)
        INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t;

        WITH t AS (INSERT INTO queue_tasks
                   (task_key, task_name, queue, status, attempts, completed_at)
                   VALUES ('k-dead', 'dead-task', 'default', 'dead', 3, now()) RETURNING id)
        INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t;

        INSERT INTO queue_task_errors (task_id, last_error)
        SELECT id, 'boom' FROM queue_tasks WHERE task_key = 'k-dead';

        WITH t AS (INSERT INTO queue_tasks
                   (task_key, task_name, queue, status, completed_at)
                   VALUES ('k-cancelled', 'cancelled-task', 'default', 'cancelled', now())
                   RETURNING id)
        INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t;

        WITH t AS (INSERT INTO queue_tasks
                   (task_key, task_name, queue, status, attempts, completed_at)
                   VALUES ('k-api-dead', 'api-dead', 'default', 'dead', 3, now()) RETURNING id)
        INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t;

        INSERT INTO queue_task_errors (task_id, last_error)
        SELECT id, 'api boom' FROM queue_tasks WHERE task_key = 'k-api-dead';

        -- bulk targets
        WITH t AS (INSERT INTO queue_tasks (task_key, task_name, queue)
                   SELECT 'k-bc-' || g, 'bulk-cancel', 'default'
                   FROM generate_series(1, 2) g RETURNING id)
        INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t;

        WITH t AS (INSERT INTO queue_tasks
                   (task_key, task_name, queue, status, attempts, completed_at)
                   VALUES ('k-be', 'bulk-exact', 'default', 'dead', 3, now()) RETURNING id)
        INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t;

        INSERT INTO queue_task_errors (task_id, last_error)
        SELECT id, 'known' FROM queue_tasks WHERE task_key = 'k-be';

        WITH t AS (INSERT INTO queue_tasks
                   (task_key, task_name, queue, status, attempts, completed_at)
                   VALUES ('k-bm', 'bulk-missing', 'default', 'dead', 3, now()) RETURNING id)
        INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t;

        WITH t AS (INSERT INTO queue_tasks (task_key, task_name, queue)
                   VALUES ('k-oq', 'ops-task', 'ops-queue') RETURNING id)
        INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t;

        -- worker registry, one row per split relation; the reverse key needs both
        -- queue_workers and queue_worker_statuses in one statement
        WITH w AS (INSERT INTO queue_workers (worker_id, last_seen_at, lost_after)
                   VALUES ('w1', now(), now() + interval '5 minutes') RETURNING worker_id)
        INSERT INTO queue_worker_statuses (worker_id, status)
        SELECT worker_id, 'healthy' FROM w;
        INSERT INTO queue_worker_labels (worker_id, label) VALUES ('w1', 'box');
        INSERT INTO queue_worker_errors (worker_id, last_error) VALUES ('w1', 'worker boom');
        INSERT INTO queue_worker_queues (worker_id, queue, slot_limit, in_use)
        VALUES ('w1', 'default', 4, 1);
        INSERT INTO queue_worker_queue_finishes (worker_id, queue, last_finished_at)
        VALUES ('w1', 'default', now());
        INSERT INTO queue_worker_task_names (worker_id, task_name) VALUES ('w1', 'queued-task');

        -- an already paused queue, so the overview and workers queries read queue_pauses
        WITH a AS (INSERT INTO queue_admin_actions (action, queue, operator, reason)
                   VALUES ('pause', 'seed-paused', 'seed', 'already paused') RETURNING id)
        INSERT INTO queue_pauses (queue, action_id) SELECT 'seed-paused', id FROM a;
        "#,
    )
    .await
    .expect("seed");
}

fn app(pool: Pool<AsyncPgConnection>) -> Router {
    router(pool, AdminConfig::default())
        .layer(Extension(Operator::new("ops@example".into()).unwrap()))
}

struct Res {
    status: StatusCode,
    location: String,
    body: String,
}

async fn request(
    app: Router,
    method: Method,
    uri: &str,
    content_type: Option<&str>,
    body: String,
) -> Res {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        // The browser-authenticated header the CSRF guard accepts.
        .header("sec-fetch-site", "same-origin")
        .header(header::HOST, "admin.test");
    if let Some(content_type) = content_type {
        builder = builder.header(header::CONTENT_TYPE, content_type);
    }
    let res = app
        .oneshot(builder.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let location = res
        .headers()
        .get(header::LOCATION)
        .map(|v| v.to_str().unwrap().to_owned())
        .unwrap_or_default();
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    Res {
        status,
        location,
        body: String::from_utf8(body.to_vec()).unwrap(),
    }
}

async fn get(app: Router, uri: &str) -> Res {
    request(app, Method::GET, uri, None, String::new()).await
}

async fn post_form(app: Router, uri: &str, fields: &[(&str, &str)]) -> Res {
    request(
        app,
        Method::POST,
        uri,
        Some("application/x-www-form-urlencoded"),
        serde_urlencoded::to_string(fields).unwrap(),
    )
    .await
}

async fn id_of(db: &TestDb, task_key: &str) -> i64 {
    db.scalar(&format!(
        "SELECT id AS n FROM queue_tasks WHERE task_key = '{task_key}'"
    ))
    .await
}

async fn assert_ok(app: &Router, uri: &str) {
    let r = get(app.clone(), uri).await;
    assert_eq!(r.status, StatusCode::OK, "GET {uri}: {}", r.body);
}

#[tokio::test]
async fn documented_admin_role_runs_all_pages_and_actions() {
    let h = Harness::new(false).await;
    let app = app(h.role_pool.as_ref().expect("role pool").clone());
    let db = &h.db;

    // Both functions were revoked from PUBLIC in this schema, so the recipe's explicit
    // grants are what make the writes work.
    for function in ["queue_is_identifier(text)", "queue_is_nonblank(text)"] {
        let granted = db
            .scalar(&format!(
                "SELECT (CASE WHEN has_function_privilege('{role}', '{function}', 'EXECUTE') \
                 THEN 1 ELSE 0 END)::bigint AS n",
                role = h.role()
            ))
            .await;
        assert_eq!(
            granted, 1,
            "{function} is not executable by the documented role"
        );
    }

    // Every page and read-only API.
    for uri in [
        "/overview",
        "/workers",
        "/queued",
        "/running",
        "/completed",
        "/failed",
        "/cancelled",
        "/bulk?action=cancel&task_name=bulk-cancel",
        "/bulk?action=replay&task_name=bulk-exact&error_filter=exact&error=known",
        "/bulk?action=replay&task_name=bulk-missing&error_filter=missing",
    ] {
        assert_ok(&app, uri).await;
    }
    let queued = id_of(db, "k-queued").await;
    let dead = id_of(db, "k-dead").await;
    let api_dead = id_of(db, "k-api-dead").await;
    assert_ok(&app, &format!("/tasks/{queued}")).await;
    assert_ok(&app, &format!("/tasks/{dead}")).await;
    let r = get(app.clone(), &format!("/api/tasks/{queued}")).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.body);
    assert!(r.body.contains("queued-task"), "{}", r.body);

    // Single cancel (HTML).
    let r = post_form(
        app.clone(),
        &format!("/tasks/{queued}/cancel"),
        &[("reason", "smoke")],
    )
    .await;
    assert_eq!(r.status, StatusCode::SEE_OTHER, "{}", r.body);
    assert_eq!(r.location, format!("/tasks/{queued}"));

    // Single replay (HTML) of a dead task with an error row: needs DELETE queue_task_errors.
    let r = post_form(
        app.clone(),
        &format!("/tasks/{dead}/replay"),
        &[("reason", "smoke")],
    )
    .await;
    assert_eq!(r.status, StatusCode::SEE_OTHER, "{}", r.body);

    // Single replay (JSON).
    let r = request(
        app.clone(),
        Method::POST,
        &format!("/api/tasks/{api_dead}/replay"),
        Some("application/json"),
        serde_json::json!({ "reason": "smoke" }).to_string(),
    )
    .await;
    assert_eq!(r.status, StatusCode::NO_CONTENT, "{}", r.body);

    // Bulk cancel, then Continue on the same action.
    let r = post_form(
        app.clone(),
        "/bulk",
        &[
            ("action", "cancel"),
            ("task_name_base64", "YnVsay1jYW5jZWw="),
            ("queue_filter", "any"),
            ("confirm_name", "bulk-cancel"),
            ("reason", "smoke"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.body);
    assert!(r.body.contains("2 cancelled"), "{}", r.body);
    let action = db
        .scalar(
            "SELECT max(id) AS n FROM queue_admin_actions \
             WHERE action = 'cancel' AND task_name = 'bulk-cancel'",
        )
        .await
        .to_string();
    let r = post_form(app.clone(), "/bulk", &[("action_id", &action)]).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.body);

    // Bulk replay with an Exact filter, then Continue.
    let r = post_form(
        app.clone(),
        "/bulk",
        &[
            ("action", "replay"),
            ("task_name_base64", "YnVsay1leGFjdA=="),
            ("queue_filter", "any"),
            ("error_filter", "exact"),
            ("error_base64", "a25vd24="), // "known"
            ("confirm_name", "bulk-exact"),
            ("reason", "smoke"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.body);
    assert!(r.body.contains("1 replayed"), "{}", r.body);
    let action = db
        .scalar(
            "SELECT max(id) AS n FROM queue_admin_actions \
             WHERE action = 'replay' AND task_name = 'bulk-exact'",
        )
        .await
        .to_string();
    let r = post_form(app.clone(), "/bulk", &[("action_id", &action)]).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.body);

    // Bulk replay with a Missing filter.
    let r = post_form(
        app.clone(),
        "/bulk",
        &[
            ("action", "replay"),
            ("task_name_base64", "YnVsay1taXNzaW5n"),
            ("queue_filter", "any"),
            ("error_filter", "missing"),
            ("confirm_name", "bulk-missing"),
            ("reason", "smoke"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.body);
    assert!(r.body.contains("1 replayed"), "{}", r.body);

    // Queue pause and resume.
    let r = post_form(
        app.clone(),
        "/queues/pause",
        &[("queue_base64", "b3BzLXF1ZXVl"), ("reason", "smoke")],
    )
    .await;
    assert_eq!(r.status, StatusCode::SEE_OTHER, "{}", r.body);
    let r = post_form(
        app.clone(),
        "/queues/resume",
        &[("queue_base64", "b3BzLXF1ZXVl"), ("reason", "smoke")],
    )
    .await;
    assert_eq!(r.status, StatusCode::SEE_OTHER, "{}", r.body);

    #[cfg(feature = "cron")]
    {
        let job = db
            .insert_job(
                "smoke-job",
                "*/5 * * * *",
                chrono::Utc::now() + chrono::Duration::hours(1),
            )
            .await;
        let r = get(app.clone(), "/api/jobs").await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.body);
        assert!(r.body.contains("smoke-job"), "{}", r.body);
        // Each locks the job, changes it and writes its audit row.
        for action in ["pause", "resume", "delete"] {
            let uri = format!("/api/jobs/{job}/{action}");
            let r = request(
                app.clone(),
                Method::POST,
                &uri,
                Some("application/json"),
                serde_json::json!({ "reason": "smoke" }).to_string(),
            )
            .await;
            assert_eq!(r.status, StatusCode::NO_CONTENT, "{uri}: {}", r.body);
        }
        assert_eq!(
            db.scalar(&format!(
                "SELECT count(*) AS n FROM queue_admin_actions WHERE job_id = '{job}'"
            ))
            .await,
            3
        );
    }

    h.cleanup().await.expect("cleanup");
}

/// The full recipe lets the role act on the queue, never change its schema or rewrite the audit.
#[tokio::test]
async fn the_admin_role_cannot_alter_the_schema_or_the_audit() {
    let harness = Harness::new(false).await;
    let pool = harness.role_pool.clone().unwrap();
    for sql in [
        "CREATE TABLE extra (id INT)",
        "ALTER TABLE queue_tasks ADD COLUMN extra INT",
        "DROP INDEX queue_tasks_claim_idx",
        "TRUNCATE queue_pauses",
        "UPDATE queue_installation SET id = gen_random_uuid()",
        "UPDATE queue_admin_actions SET operator = 'someone else'",
        "DELETE FROM queue_admin_actions",
        "DELETE FROM queue_admin_action_tasks",
        "DELETE FROM queue_tasks",
    ] {
        let mut conn = pool.get().await.unwrap();
        let error = conn.batch_execute(sql).await.expect_err(sql).to_string();
        assert!(
            error.contains("permission denied") || error.contains("must be owner"),
            "{sql}: {error}"
        );
    }
    harness.cleanup().await.unwrap();
}

#[tokio::test]
async fn select_only_role_views_pages_and_cannot_mutate() {
    let h = Harness::new(true).await;
    let app = app(h.role_pool.as_ref().expect("role pool").clone());
    let queued = id_of(&h.db, "k-queued").await;

    for uri in [
        "/overview",
        "/workers",
        "/queued",
        format!("/tasks/{queued}").as_str(),
    ] {
        assert_ok(&app, uri).await;
    }

    // The write fails inside the handler and renders the error page; no panic escapes.
    let r = post_form(
        app.clone(),
        &format!("/tasks/{queued}/cancel"),
        &[("reason", "smoke")],
    )
    .await;
    assert_eq!(r.status, StatusCode::INTERNAL_SERVER_ERROR, "{}", r.body);
    assert!(
        r.body.to_lowercase().contains("permission denied"),
        "{}",
        r.body
    );
    assert_eq!(
        h.db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_tasks WHERE id = {queued} AND status = 'queued'"
        ))
        .await,
        1
    );

    h.cleanup().await.expect("cleanup");
}

#[cfg(test)]
mod parsing_tests {
    use std::time::Duration;

    use super::parse_recipe;
    use super::with_deadline;

    #[test]
    fn missing_section_is_an_error() {
        let err = parse_recipe("# Admin\n\n## Something else\n").unwrap_err();
        assert!(err.contains("missing"), "{err}");
    }

    #[test]
    fn empty_section_is_an_error() {
        let err = parse_recipe("## Database role\n\n## Next\n").unwrap_err();
        assert!(err.contains("empty") || err.contains("no ```sql"), "{err}");
    }

    #[test]
    fn unclosed_fence_is_an_error() {
        let markdown = "## Database role\n```sql\nGRANT SELECT ON queue_tasks TO task_admin;\n";
        let err = parse_recipe(markdown).unwrap_err();
        assert!(err.contains("unclosed"), "{err}");
    }

    #[test]
    fn missing_opening_fence_is_an_error() {
        let markdown = "## Database role\nGRANT SELECT ON queue_tasks TO task_admin;\n```\n";
        let err = parse_recipe(markdown).unwrap_err();
        assert!(err.contains("no ```sql"), "{err}");
    }

    #[test]
    fn fenced_block_without_grants_is_an_error() {
        let markdown = "## Database role\n```sql\n-- nothing here\n```\n";
        let err = parse_recipe(markdown).unwrap_err();
        assert!(err.contains("no GRANT"), "{err}");
    }

    #[test]
    fn non_grant_statement_is_rejected() {
        let markdown = "## Database role\n```sql\nDELETE FROM queue_tasks;\n```\n";
        let err = parse_recipe(markdown).unwrap_err();
        assert!(err.contains("non-GRANT"), "{err}");
    }

    #[test]
    fn same_line_non_grant_statement_is_rejected() {
        let markdown = "## Database role\n```sql\n\
            GRANT SELECT ON queue_tasks TO task_admin; DELETE FROM queue_tasks;\n\
            ```\n";
        let err = parse_recipe(markdown).unwrap_err();
        assert!(err.contains("non-GRANT"), "{err}");
    }

    #[test]
    fn escape_string_comment_trick_is_rejected() {
        let markdown = r#"## Database role
```sql
GRANT SELECT ON queue_tasks TO task_admin WHERE note = E'it\'s -- fine'; DELETE FROM queue_tasks;
```
"#;
        let err = parse_recipe(markdown).unwrap_err();
        assert!(err.contains("quote or comment ambiguity"), "{err}");
    }

    #[test]
    fn quoted_identifier_comment_trick_is_rejected() {
        let markdown = r#"## Database role
```sql
GRANT SELECT ON "queue--tasks" TO task_admin; DELETE FROM queue_tasks;
```
"#;
        let err = parse_recipe(markdown).unwrap_err();
        assert!(err.contains("quote or comment ambiguity"), "{err}");
    }

    #[test]
    fn comments_and_the_create_role_placeholder_are_accepted() {
        let markdown = "## Database role\n\
            ```sql\n\
            CREATE ROLE task_admin LOGIN PASSWORD '...';\n\
            GRANT USAGE ON SCHEMA public TO task_admin; -- inline comment\n\
            -- a full-line comment\n\
            GRANT SELECT ON queue_tasks TO task_admin;\n\
            ```\n\
            ## Next\n";
        let grants = parse_recipe(markdown).unwrap();
        assert_eq!(grants.len(), 2, "{grants:?}");
    }

    #[test]
    fn other_create_role_is_rejected() {
        let markdown = "## Database role\n```sql\n\
            CREATE ROLE someone_else LOGIN;\n\
            GRANT SELECT ON queue_tasks TO task_admin;\n\
            ```\n";
        let err = parse_recipe(markdown).unwrap_err();
        assert!(err.contains("non-GRANT"), "{err}");
    }

    #[tokio::test]
    async fn stalled_cleanup_returns_an_error_within_the_deadline() {
        let started = std::time::Instant::now();
        let err = with_deadline(Duration::from_millis(20), async {
            std::future::pending::<Result<(), String>>().await
        })
        .await
        .unwrap_err();
        assert!(err.contains("timed out"), "{err}");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "took {:?}",
            started.elapsed()
        );
    }
}
