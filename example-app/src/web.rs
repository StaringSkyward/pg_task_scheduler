//! The web role: the demo page, the enqueue buttons, and the embedded admin UI.

use std::error::Error;
use std::future::IntoFuture;
use std::time::Duration;

use askama::Template;
use axum::Form;
use axum::Router;
use axum::extract::Query;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Html;
use axum::response::IntoResponse;
use axum::response::Redirect;
use axum::response::Response;
use axum::routing::get;
use axum::routing::post;
use diesel_async::AsyncConnection;
use pg_task_scheduler::CreateJob;
use pg_task_scheduler::CronExpression;
use pg_task_scheduler::EnqueueOptions;
use pg_task_scheduler::Enqueued;
use pg_task_scheduler::JobLifecycle;
use pg_task_scheduler::MaxAttempts;
use pg_task_scheduler::ScheduleName;
use pg_task_scheduler::SchedulerError;
use pg_task_scheduler::Task;
use pg_task_scheduler::TaskKey;
use pg_task_scheduler::enqueue;
use pg_task_scheduler::jobs;
use pg_task_scheduler_admin::AdminConfig;
use pg_task_scheduler_admin::auth::BasicUser;
use pg_task_scheduler_admin::auth::{self};
use pg_task_scheduler_admin::router;
use serde::Deserialize;
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::Pool;
use crate::panel::Panel;
use crate::panel::{self};
use crate::tasks::AmountCents;
use crate::tasks::BulkImport;
use crate::tasks::BulkImportArgs;
use crate::tasks::Digest;
use crate::tasks::DigestArgs;
use crate::tasks::EmailArgs;
use crate::tasks::FlakyArgs;
use crate::tasks::FlakyDemo;
use crate::tasks::OrderArgs;
use crate::tasks::PlaceOrder;
use crate::tasks::SendEmail;
use crate::tasks::random_between;

/// What the banner shows after a button press. It travels in the query string of
/// the 303 redirect, so reloading the page never re-submits the form.
#[derive(Serialize, Deserialize, Default)]
pub struct Flash {
    pub kind: Option<FlashKind>,
    pub text: Option<String>,
    pub task: Option<i64>,
}

/// Banner colours: green, blue, amber and red.
#[derive(Serialize, Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
pub enum FlashKind {
    Enqueued,
    Existing,
    Conflict,
    Error,
}

impl Flash {
    fn new(kind: FlashKind, text: String, task: Option<i64>) -> Self {
        Flash {
            kind: Some(kind),
            text: Some(text),
            task,
        }
    }

    /// Derived, never read from the query, so a crafted URL cannot make the
    /// banner link anywhere else.
    fn link(&self) -> String {
        match self.task {
            Some(id) => format!("/admin/tasks/{id}"),
            None => "/admin".to_string(),
        }
    }
}

impl FlashKind {
    /// Only banners about a task that exists link to the admin UI.
    fn watchable(self) -> bool {
        matches!(self, FlashKind::Enqueued | FlashKind::Existing)
    }

    fn css(self) -> &'static str {
        match self {
            FlashKind::Enqueued => "enqueued",
            FlashKind::Existing => "existing",
            FlashKind::Conflict => "conflict",
            FlashKind::Error => "error",
        }
    }
}

fn back(flash: Flash) -> Result<Redirect, BoxError> {
    let query = serde_urlencoded::to_string(&flash)?;
    Ok(Redirect::to(&format!("/?{query}")))
}

#[derive(Template)]
#[template(path = "index.html")]
pub struct IndexPage {
    pub flash: Option<Flash>,
    /// `None` when the database read failed: the panel says so.
    pub panel: Option<Panel>,
}

async fn load_panel(pool: &Pool) -> Result<Panel, BoxError> {
    panel::load(&mut *pool.get().await?).await
}

async fn index(State(pool): State<Pool>, flash: Option<Query<Flash>>) -> Response {
    let panel = load_panel(&pool)
        .await
        .map_err(|e| tracing::warn!("loading the database panel: {e}"))
        .ok();
    // A malformed query is no banner, not a 400.
    match (IndexPage {
        flash: flash.map(|Query(f)| f),
        panel,
    })
    .render()
    {
        Ok(html) => Html(html).into_response(),
        Err(e) => (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

type BoxError = Box<dyn Error + Send + Sync>;

/// Turns a handler's result into the redirect: an error becomes the red banner.
/// A banner that cannot be encoded is a 500.
fn finish(result: Result<Flash, BoxError>) -> Result<Redirect, AppError> {
    Ok(back(result.unwrap_or_else(|e| {
        Flash::new(FlashKind::Error, e.to_string(), None)
    }))?)
}

/// A server error for the one failure `finish` cannot show as a banner.
struct AppError(BoxError);

impl From<BoxError> for AppError {
    fn from(e: BoxError) -> Self {
        AppError(e)
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        (StatusCode::INTERNAL_SERVER_ERROR, self.0.to_string()).into_response()
    }
}

async fn enqueue_emails(pool: &Pool) -> Result<Flash, BoxError> {
    let mut conn = pool.get().await?;
    // One transaction: all 100 tasks exist, or none do.
    conn.transaction::<_, BoxError, _>(async |c| {
        for i in 1..=100 {
            let args = EmailArgs {
                to: format!("user-{i}@example.com"),
                subject: format!("Welcome, user {i}"),
            };
            let key = TaskKey::try_from(format!("email:{}", Uuid::new_v4()))?;
            enqueue::<SendEmail>(c, key, args, EnqueueOptions::immediate()).await?;
        }
        Ok(())
    })
    .await?;
    let text = format!("Enqueued 100 \"{}\" tasks.", SendEmail::NAME);
    Ok(Flash::new(FlashKind::Enqueued, text, None))
}

async fn enqueue_bulk_import(pool: &Pool) -> Result<Flash, BoxError> {
    let mut conn = pool.get().await?;
    let key = TaskKey::try_from(format!("bulk-import:{}", Uuid::new_v4()))?;
    let task = enqueue::<BulkImport>(
        &mut conn,
        key,
        BulkImportArgs { rows: 10_000 },
        EnqueueOptions::immediate(),
    )
    .await?;
    let text = format!("Enqueued \"{}\" task #{}.", BulkImport::NAME, task.id().0);
    Ok(Flash::new(FlashKind::Enqueued, text, Some(task.id().0)))
}

async fn enqueue_flaky(pool: &Pool) -> Result<Flash, BoxError> {
    let mut conn = pool.get().await?;
    // One transaction: all 10 tasks exist, or none do.
    conn.transaction::<_, BoxError, _>(async |c| {
        for _ in 0..10 {
            let key = TaskKey::try_from(format!("flaky:{}", Uuid::new_v4()))?;
            enqueue::<FlakyDemo>(c, key, FlakyArgs {}, EnqueueOptions::immediate()).await?;
        }
        Ok(())
    })
    .await?;
    let text = format!(
        "Enqueued 10 \"{}\" tasks (they fail on purpose).",
        FlakyDemo::NAME
    );
    Ok(Flash::new(FlashKind::Enqueued, text, None))
}

async fn enqueue_orders(pool: &Pool) -> Result<Flash, BoxError> {
    let mut conn = pool.get().await?;
    // One transaction: all 5 tasks exist, or none do.
    conn.transaction::<_, BoxError, _>(async |c| {
        for _ in 0..5 {
            let key = TaskKey::try_from(format!("order:{}", Uuid::new_v4()))?;
            let args = OrderArgs {
                amount_cents: AmountCents::try_from(i32::try_from(random_between(500, 5000))?)?,
            };
            enqueue::<PlaceOrder>(c, key, args, EnqueueOptions::immediate()).await?;
        }
        Ok(())
    })
    .await?;
    let text = format!("Enqueued 5 \"{}\" tasks.", PlaceOrder::NAME);
    Ok(Flash::new(FlashKind::Enqueued, text, None))
}

/// The Order input is only a hint (`type=number`), and the number ends up in a
/// task key, so check it here: decimal digits only, 1 to 999,999.
pub fn parse_order_no(input: &str) -> Option<u32> {
    let s = input.trim();
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok().filter(|n| (1..=999_999).contains(n))
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum ReceiptVariant {
    Same,
    Changed,
}

impl ReceiptVariant {
    fn parse(s: &str) -> Option<Self> {
        match s {
            "same" => Some(Self::Same),
            "changed" => Some(Self::Changed),
            _ => None,
        }
    }
}

#[derive(Deserialize)]
struct ReceiptForm {
    // Missing fields default to "", so they take the red-banner path.
    #[serde(default)]
    order: String,
    /// `same` or `changed`.
    #[serde(default)]
    variant: String,
}

async fn enqueue_receipt(pool: &Pool, form: ReceiptForm) -> Result<Flash, BoxError> {
    let Some(n) = parse_order_no(&form.order) else {
        return Ok(Flash::new(
            FlashKind::Error,
            "Order must be a whole number from 1 to 999999.".into(),
            None,
        ));
    };
    let Some(variant) = ReceiptVariant::parse(&form.variant) else {
        return Ok(Flash::new(
            FlashKind::Error,
            "Variant must be same or changed.".into(),
            None,
        ));
    };
    let key = format!("receipt:order-{n}");
    let mut subject = format!("Receipt for order {n}");
    if variant == ReceiptVariant::Changed {
        subject.push_str(" (changed)");
    }
    let args = EmailArgs {
        to: format!("customer-{n}@example.com"),
        subject,
    };
    let mut conn = pool.get().await?;
    let result = enqueue::<SendEmail>(
        &mut conn,
        TaskKey::try_from(key.clone())?,
        args,
        EnqueueOptions::immediate(),
    )
    .await;
    Ok(match result {
        Ok(Enqueued::Inserted { id, .. }) => Flash::new(
            FlashKind::Enqueued,
            format!("Enqueued receipt task #{} for key {key}.", id.0),
            Some(id.0),
        ),
        Ok(Enqueued::Existing { id, .. }) => Flash::new(
            FlashKind::Existing,
            format!(
                "Already enqueued: key {key} is task #{}. No duplicate was created (existing task).",
                id.0
            ),
            Some(id.0),
        ),
        Err(SchedulerError::IdempotencyConflict(_)) => Flash::new(
            FlashKind::Conflict,
            format!(
                "Rejected: key {key} already exists with a different payload (idempotency conflict). The original task is unchanged."
            ),
            None,
        ),
        Err(e) => return Err(e.into()),
    })
}

async fn orders(State(pool): State<Pool>) -> Result<Redirect, AppError> {
    finish(enqueue_orders(&pool).await)
}

async fn receipt(
    State(pool): State<Pool>,
    Form(form): Form<ReceiptForm>,
) -> Result<Redirect, AppError> {
    finish(enqueue_receipt(&pool, form).await)
}

async fn emails(State(pool): State<Pool>) -> Result<Redirect, AppError> {
    finish(enqueue_emails(&pool).await)
}

async fn bulk_import(State(pool): State<Pool>) -> Result<Redirect, AppError> {
    finish(enqueue_bulk_import(&pool).await)
}

async fn flaky(State(pool): State<Pool>) -> Result<Redirect, AppError> {
    finish(enqueue_flaky(&pool).await)
}

pub async fn run(
    app_pool: Pool,
    admin_pool: Pool,
    admin_user: String,
    admin_password: String,
) -> Result<(), Box<dyn Error>> {
    // The digest job is created at startup. `ensure_job` is safe on every
    // restart: it never resurrects a job an operator paused. It is
    // last-writer-wins on the definition, so changing the schedule needs the
    // rollout order in the README's "Changing a task's arguments".
    let job = CreateJob::for_task::<Digest>(
        ScheduleName::try_from("digest")?,
        CronExpression::parse("*/5 * * * *")?,
        MaxAttempts::try_from(3u32)?,
        JobLifecycle::Active,
        DigestArgs {},
    )?;
    jobs::ensure_job(&mut *app_pool.get().await?, job).await?;

    // Fast refresh and a short cache, so the demo shows batches draining. The
    // defaults (10 s refresh, 5 s cache) suit production.
    let admin = router(
        admin_pool,
        AdminConfig {
            base_path: "/admin".into(),
            refresh_seconds: 2,
            overview_cache: Duration::from_secs(1),
            ..Default::default()
        },
    );
    // A real deployment stores only the hash (see `pg-task-admin hash-password`),
    // not the password. The demo hashes at startup to keep the .env simple.
    let admin = auth::with_basic_auth(
        admin,
        vec![BasicUser {
            name: admin_user,
            password_hash: auth::hash_password(&admin_password),
        }],
    )?;

    let app = Router::new()
        .route("/", get(index))
        .route("/enqueue/emails", post(emails))
        .route("/enqueue/bulk-import", post(bulk_import))
        .route("/enqueue/flaky", post(flaky))
        .route("/enqueue/orders", post(orders))
        .route("/enqueue/receipt", post(receipt))
        .with_state(app_pool.clone())
        // `/admin/` is a 404 under `.nest`, so send it to `/admin`.
        .route("/admin/", get(|| async { Redirect::to("/admin") }))
        .nest("/admin", admin);

    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await?;
    tracing::info!(
        "demo at http://localhost:8080 — admin login is ADMIN_USER / ADMIN_PASSWORD from .env"
    );
    serve(listener, app, app_pool, crate::shutdown_signal())
        .await
        .map_err(|e| -> Box<dyn Error> { Box::new(e) })
}

/// An error from [`serve`]: the HTTP server failed, or the outbox relay stopped unexpectedly.
#[derive(Debug)]
pub enum ServeError {
    Http(std::io::Error),
    RelayExited,
    RelayPanicked(tokio::task::JoinError),
}

impl std::fmt::Display for ServeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Http(e) => write!(f, "HTTP server failed: {e}"),
            Self::RelayExited => write!(f, "outbox relay exited unexpectedly"),
            Self::RelayPanicked(e) => write!(f, "outbox relay panicked: {e}"),
        }
    }
}

impl Error for ServeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Http(e) => Some(e),
            Self::RelayPanicked(e) => Some(e),
            Self::RelayExited => None,
        }
    }
}

/// Serves `app` until `shutdown` resolves, with the outbox relay beside it. One cancellation
/// token stops both accepting HTTP connections and starting new relay batches; in-flight
/// HTTP requests and relay batches drain before this returns.
pub async fn serve(
    listener: tokio::net::TcpListener,
    app: Router,
    app_pool: Pool,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), ServeError> {
    serve_with_relay(listener, app, shutdown, move |cancel| {
        crate::outbox::relay(app_pool, cancel)
    })
    .await
}

async fn serve_with_relay<F>(
    listener: tokio::net::TcpListener,
    app: Router,
    shutdown: impl Future<Output = ()> + Send + 'static,
    relay: impl FnOnce(CancellationToken) -> F,
) -> Result<(), ServeError>
where
    F: Future<Output = ()> + Send + 'static,
{
    enum Exit {
        Shutdown,
        Server(std::io::Result<()>),
        Relay(Result<(), tokio::task::JoinError>),
    }

    let cancel = CancellationToken::new();
    // Dropping this future (abort, or a failed sibling in `select!`/`try_join!`) still cancels
    // the spawned relay instead of detaching it running.
    let _cancel_on_drop = cancel.clone().drop_guard();
    let mut relay = tokio::spawn(relay(cancel.clone()));
    let server = axum::serve(listener, app)
        .with_graceful_shutdown(cancel.clone().cancelled_owned())
        .into_future();
    tokio::pin!(shutdown);
    tokio::pin!(server);
    let exit = tokio::select! {
        _ = shutdown.as_mut() => Exit::Shutdown,
        result = server.as_mut() => Exit::Server(result),
        result = &mut relay => Exit::Relay(result),
    };
    match exit {
        Exit::Shutdown => {
            cancel.cancel();
            let (served, relayed) = tokio::join!(server.as_mut(), relay);
            match relayed {
                Err(e) => Err(ServeError::RelayPanicked(e)),
                Ok(()) => served.map_err(ServeError::Http),
            }
        }
        Exit::Server(served) => {
            cancel.cancel();
            match relay.await {
                Err(e) => Err(ServeError::RelayPanicked(e)),
                Ok(()) => served.map_err(ServeError::Http),
            }
        }
        Exit::Relay(relayed) => {
            cancel.cancel();
            let _ = server.as_mut().await;
            match relayed {
                Err(e) => Err(ServeError::RelayPanicked(e)),
                Ok(()) => Err(ServeError::RelayExited),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use askama::Template;
    use diesel_async::RunQueryDsl;
    use diesel_async::SimpleAsyncConnection;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    use super::*;
    use crate::outbox::tests::TestDb;
    use crate::outbox::tests::insert_commands;
    use crate::outbox::tests::wait_for_count;

    #[test]
    fn parse_order_no_accepts_only_1_to_999999() {
        assert_eq!(parse_order_no("1001"), Some(1001));
        assert_eq!(parse_order_no(" 42 "), Some(42));
        assert_eq!(parse_order_no("999999"), Some(999_999));
        for bad in [
            "0",
            "-1",
            "+5",
            "1000000",
            "abc",
            "",
            "1e3",
            "12.5",
            "99999999999999999999",
        ] {
            assert_eq!(parse_order_no(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn receipt_variant_accepts_only_same_and_changed() {
        assert_eq!(ReceiptVariant::parse("same"), Some(ReceiptVariant::Same));
        assert_eq!(
            ReceiptVariant::parse("changed"),
            Some(ReceiptVariant::Changed)
        );
        assert_eq!(ReceiptVariant::parse("typo"), None);
        assert_eq!(ReceiptVariant::parse(""), None);
    }

    #[test]
    fn index_page_escapes_flash_text() {
        let page = IndexPage {
            flash: Some(Flash {
                kind: Some(FlashKind::Error),
                text: Some("<script>alert(1)</script>".into()),
                task: None,
            }),
            panel: None,
        };
        let html = page.render().unwrap();
        assert!(html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
        assert!(!html.contains("<script>alert(1)"));
        assert!(!html.contains("Watch in the admin UI"));
    }

    #[tokio::test]
    async fn serve_waits_for_an_in_flight_batch_on_shutdown() {
        let db = TestDb::new().await;
        let mut conn = db.pool.get().await.unwrap();
        diesel::sql_query(insert_commands(
            "(1, 'bad-command', 'orders', '{\"x\":1}'::jsonb)",
        ))
        .execute(&mut conn)
        .await
        .unwrap();
        drop(conn);
        // Stalls the batch's rejection insert. The relay's lock_timeout is 5 s; this lock
        // is held for well under a second.
        let mut locker = db.pool.get().await.unwrap();
        locker
            .batch_execute("BEGIN; LOCK TABLE outbox_rejected IN ACCESS EXCLUSIVE MODE")
            .await
            .unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let mut handle = tokio::spawn(serve(
            listener,
            Router::new(),
            db.pool.clone(),
            async move {
                rx.await.ok();
            },
        ));
        wait_for_count(
            &db,
            "SELECT count(*) AS n FROM pg_locks WHERE relation = 'outbox_rejected'::regclass AND NOT granted",
            1,
        )
        .await;
        tx.send(()).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut handle)
                .await
                .is_err(),
            "serve returned while its relay batch was still in flight"
        );

        locker.batch_execute("ROLLBACK").await.unwrap();
        drop(locker);
        tokio::time::timeout(Duration::from_secs(10), handle)
            .await
            .expect("serve did not return")
            .expect("serve panicked")
            .expect("serve failed");
        assert_eq!(
            db.scalar("SELECT count(*) AS n FROM outbox_rejected").await,
            1
        );
        assert_eq!(
            db.scalar("SELECT count(*) AS n FROM queue_outbox_pending")
                .await,
            0
        );
        db.cleanup().await;
    }

    #[tokio::test]
    async fn shutdown_stops_relay_before_draining_http() {
        let db = TestDb::new().await;
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let entered_handler = entered.clone();
        let release_handler = release.clone();
        let app = Router::new().route(
            "/",
            get(move || {
                let entered = entered_handler.clone();
                let release = release_handler.clone();
                async move {
                    entered.notify_one();
                    release.notified().await;
                    "ok"
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let relay_stopped = Arc::new(tokio::sync::Notify::new());
        let relay_stopped_wrapper = relay_stopped.clone();
        let relay_pool = db.pool.clone();
        let mut handle = tokio::spawn(serve_with_relay(
            listener,
            app,
            async move {
                shutdown_rx.await.ok();
            },
            move |cancel| {
                let relay_stopped = relay_stopped_wrapper.clone();
                async move {
                    crate::outbox::relay(relay_pool, cancel).await;
                    relay_stopped.notify_one();
                }
            },
        ));

        let client = tokio::spawn(async move {
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            stream
                .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let mut response = Vec::new();
            stream.read_to_end(&mut response).await.unwrap();
            response
        });

        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("request did not reach the handler");

        shutdown_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), relay_stopped.notified())
            .await
            .expect("relay did not stop after shutdown");
        let mut conn = db.pool.get().await.unwrap();
        diesel::sql_query(insert_commands(
            "(1, 'good-command', 'orders', '{\"order_id\":7,\"amount_cents\":5}'::jsonb)",
        ))
        .execute(&mut conn)
        .await
        .unwrap();
        drop(conn);

        // Past the relay's 2 s tick, while the request is still draining.
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut handle)
                .await
                .is_err(),
            "serve returned before the draining request completed"
        );
        assert_eq!(
            db.scalar("SELECT count(*) AS n FROM queue_outbox_pending")
                .await,
            1,
            "relay started a new batch after shutdown"
        );

        release.notify_one();
        let response = tokio::time::timeout(Duration::from_secs(5), client)
            .await
            .expect("client did not finish")
            .expect("client panicked");
        assert!(String::from_utf8_lossy(&response).starts_with("HTTP/1.1 200"));

        tokio::time::timeout(Duration::from_secs(10), handle)
            .await
            .expect("serve did not return")
            .expect("serve panicked")
            .expect("serve failed");
        db.cleanup().await;
    }

    #[tokio::test]
    async fn serve_reports_relay_panic_without_waiting_for_shutdown() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            serve_with_relay(
                listener,
                Router::new(),
                async move {
                    shutdown_rx.await.ok();
                },
                |_cancel| async {
                    panic!("injected relay panic");
                },
            ),
        )
        .await
        .expect("serve waited for shutdown");
        assert!(matches!(result, Err(ServeError::RelayPanicked(_))));
    }

    #[tokio::test]
    async fn serve_reports_relay_exit_without_waiting_for_shutdown() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            serve_with_relay(
                listener,
                Router::new(),
                async move {
                    shutdown_rx.await.ok();
                },
                |_cancel| async {},
            ),
        )
        .await
        .expect("serve waited for shutdown");
        assert!(matches!(result, Err(ServeError::RelayExited)));
    }

    #[tokio::test]
    async fn dropping_serve_cancels_the_relay() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
        let (stopped_tx, stopped_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(serve_with_relay(
            listener,
            Router::new(),
            async move {
                shutdown_rx.await.ok();
            },
            move |cancel| async move {
                started_tx.send(()).ok();
                cancel.cancelled().await;
                stopped_tx.send(()).ok();
            },
        ));

        tokio::time::timeout(Duration::from_secs(5), started_rx)
            .await
            .expect("relay did not start")
            .unwrap();

        handle.abort();
        let joined = tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("serve did not finish after abort");
        assert!(matches!(joined, Err(ref error) if error.is_cancelled()));

        tokio::time::timeout(Duration::from_secs(5), stopped_rx)
            .await
            .expect("relay did not observe cancellation after serve was dropped")
            .unwrap();
    }

    #[test]
    fn enqueued_banner_links_to_the_admin_ui() {
        let page = IndexPage {
            flash: Some(Flash::new(FlashKind::Enqueued, "ok".into(), None)),
            panel: None,
        };
        assert!(page.render().unwrap().contains(r#"href="/admin""#));
    }
}
