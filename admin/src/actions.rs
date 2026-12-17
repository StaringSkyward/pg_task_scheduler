//! Form actions: cancel, replay, queue pause/resume and bulk cancel/replay. Every POST
//! needs an `Operator` (recorded in the audit) and a non-empty `reason`.
#![allow(clippy::result_large_err)] // Err is the ready-to-send error page.

use askama::Template;
use axum::Form;
use axum::Router;
use axum::extract::Path;
use axum::extract::Query;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::response::Redirect;
use axum::response::Response;
use axum::routing::get;
use axum::routing::post;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use pg_task_scheduler::ActionReason;
use pg_task_scheduler::IdentifierError;
use pg_task_scheduler::QueueName;
use pg_task_scheduler::SchedulerError;
use pg_task_scheduler::SchedulerPool;
use pg_task_scheduler::TaskId;
use pg_task_scheduler::TaskName;
use pg_task_scheduler::replay;
use pg_task_scheduler::store::AdminAction;
use pg_task_scheduler::store::AdminActionTarget;
use pg_task_scheduler::store::BULK_BUDGET;
use pg_task_scheduler::store::BulkAction;
use pg_task_scheduler::store::BulkFilter;
use pg_task_scheduler::store::BulkOutcome;
use pg_task_scheduler::store::BulkStop;
use pg_task_scheduler::store::CancelOutcome;
use pg_task_scheduler::store::ErrorFilter;
use pg_task_scheduler::store::{self};
use serde::Deserialize;

use crate::AppState;
use crate::Operator;
use crate::db;
use crate::pages::ErrorPage;
use crate::pages::error_filter;
use crate::pages::render;

pub(crate) fn routes<P: SchedulerPool>() -> Router<AppState<P>> {
    Router::new()
        .route("/tasks/:id/cancel", post(cancel::<P>))
        .route("/tasks/:id/replay", post(replay_task::<P>))
        .route("/queues/pause", post(|s, o, f| queue(s, o, f, true)))
        .route("/queues/resume", post(|s, o, f| queue(s, o, f, false)))
        .route("/bulk", get(confirm::<P>).post(bulk::<P>))
}

/// The error page, never auto-refreshed: reloading a POST result would offer to resubmit it.
fn fail(
    state: &AppState<impl SchedulerPool>,
    status: StatusCode,
    msg: impl Into<String>,
) -> Response {
    render(
        ErrorPage {
            title: "Action failed",
            base: state.config.base_path.clone(),
            refresh: 0,
            error: msg.into(),
        },
        status,
    )
}

fn db_status(e: &SchedulerError) -> StatusCode {
    match e {
        SchedulerError::Pool(_) => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

fn db_fail(state: &AppState<impl SchedulerPool>, e: SchedulerError) -> Response {
    let status = db_status(&e);
    fail(state, status, e.to_string())
}

/// The trimmed reason, or the 400 response for a blank one or one holding a NUL.
fn reason<P: SchedulerPool>(state: &AppState<P>, r: &str) -> Result<ActionReason, Response> {
    ActionReason::try_from(r.trim()).map_err(|e| {
        let msg = match e {
            IdentifierError::ContainsNul => "A reason must not contain NUL characters.",
            _ => "A reason is required.",
        };
        fail(state, StatusCode::BAD_REQUEST, msg)
    })
}

#[derive(Deserialize)]
struct ReasonForm {
    #[serde(default)]
    reason: String,
}

async fn cancel<P: SchedulerPool>(
    State(state): State<AppState<P>>,
    op: Operator,
    Path(id): Path<i64>,
    Form(f): Form<ReasonForm>,
) -> Response {
    let reason = match reason(&state, &f.reason) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let mut conn = match db::acquire(&state.pool, state.config.statement_timeout).await {
        Ok(c) => c,
        Err(e) => return db_fail(&state, e),
    };
    match store::cancel(&mut conn, TaskId(id), op.name(), &reason).await {
        Ok(CancelOutcome::Cancelled) => to_task(&state, id),
        Ok(CancelOutcome::Busy) => fail(&state, StatusCode::CONFLICT, "Task is busy; try again."),
        Ok(CancelOutcome::NotCancellable) => fail(
            &state,
            StatusCode::CONFLICT,
            "Task is already finished or does not exist.",
        ),
        Err(e) => db_fail(&state, e),
    }
}

async fn replay_task<P: SchedulerPool>(
    State(state): State<AppState<P>>,
    op: Operator,
    Path(id): Path<i64>,
    Form(f): Form<ReasonForm>,
) -> Response {
    let reason = match reason(&state, &f.reason) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let mut conn = match db::acquire(&state.pool, state.config.statement_timeout).await {
        Ok(c) => c,
        Err(e) => return db_fail(&state, e),
    };
    match replay(&mut conn, TaskId(id), op.name(), &reason).await {
        Ok(true) => to_task(&state, id),
        Ok(false) => fail(
            &state,
            StatusCode::CONFLICT,
            "Task is not dead or cancelled, or does not exist.",
        ),
        Err(e) => db_fail(&state, e),
    }
}

/// Text as the forms carry it. A browser rewrites every line break in a form value to CRLF, so a
/// raw identifier or error could come back as a different one.
pub(crate) fn encode(text: &str) -> String {
    BASE64.encode(text)
}

/// The text an [`encode`]d field carries, or `None` if it is not exactly that encoding.
fn decode(encoded: &str) -> Option<String> {
    let bytes = BASE64.decode(encoded).ok()?;
    String::from_utf8(bytes).ok().filter(|t| !t.contains('\0'))
}

/// A name or an error for display, with the characters a page would show alike told apart: Rust's
/// escapes, so `\n` for a line break, `\t` for a tab, `\u{a0}` for a no-break space and `\\` for a
/// backslash. Quotes stay as they are. The stylesheet keeps repeated spaces.
pub(crate) fn visible(text: &str) -> String {
    let escaped = text.escape_debug().to_string();
    escaped.replace("\\\"", "\"").replace("\\'", "'")
}

/// Whether a task name can be typed to confirm a bulk action: a browser strips line breaks from a
/// text input.
pub(crate) fn can_type(task_name: &str) -> bool {
    !task_name.contains(['\n', '\r'])
}

fn to_task(state: &AppState<impl SchedulerPool>, id: i64) -> Response {
    Redirect::to(&format!("{}/tasks/{id}", state.config.base_path)).into_response()
}

/// A pause or resume: always one queue, [`encode`]d. A raw `queue` is refused, because its line
/// breaks cannot be trusted.
#[derive(Deserialize)]
struct QueueForm {
    queue: Option<String>,
    queue_base64: Option<String>,
    #[serde(default)]
    reason: String,
}

async fn queue<P: SchedulerPool>(
    State(state): State<AppState<P>>,
    op: Operator,
    Form(f): Form<QueueForm>,
    pause: bool,
) -> Response {
    let reason = match reason(&state, &f.reason) {
        Ok(r) => r,
        Err(e) => return e,
    };
    if f.queue.is_some() {
        return fail(&state, StatusCode::BAD_REQUEST, RAW_FIELD);
    }
    let queue = f.queue_base64.as_deref().and_then(decode);
    let Some(Ok(queue)) = queue.map(QueueName::try_from) else {
        return fail(&state, StatusCode::BAD_REQUEST, "Invalid queue_base64.");
    };
    let mut conn = match db::acquire(&state.pool, state.config.statement_timeout).await {
        Ok(c) => c,
        Err(e) => return db_fail(&state, e),
    };
    let r = if pause {
        store::pause_queue(&mut conn, &queue, op.name(), &reason).await
    } else {
        store::resume_queue(&mut conn, &queue, op.name(), &reason).await
    };
    match r {
        Ok(_) => Redirect::to(&format!("{}/overview", state.config.base_path)).into_response(),
        Err(e) => db_fail(&state, e),
    }
}

const RAW_FIELD: &str =
    "A form sends its names and error encoded. Open the action again from the overview.";

/// Query fields of the confirm link: an empty or absent `queue` means "any", and `error_filter`
/// and `error` read as `pages::error_filter`.
#[derive(Deserialize, Default)]
struct BulkParams {
    #[serde(default)]
    action: String,
    task_name: Option<String>,
    queue: Option<String>,
    error_filter: Option<String>,
    error: Option<String>,
    // Only a posted form has these: see `BulkForm`.
    task_name_base64: Option<String>,
    queue_filter: Option<String>,
    queue_base64: Option<String>,
    error_base64: Option<String>,
}

/// Fields of the bulk page's forms. A POST with an `action_id` (Continue) resumes that action,
/// and the other fields are ignored. A new action carries its names and error [`encode`]d, and
/// always says which queues it is for: `queue_filter` is `any`, or `exact` with a `queue_base64`.
#[derive(Deserialize, Default)]
struct BulkForm {
    #[serde(default)]
    action_id: String,
    #[serde(flatten)]
    params: BulkParams,
    #[serde(default)]
    confirm_name: String,
    #[serde(default)]
    reason: String,
}

struct Bulk {
    action: BulkAction,
    filter: BulkFilter,
}

/// The confirm link as the action it asks for, or the 400 message.
fn parse_link(p: &BulkParams) -> Result<Bulk, &'static str> {
    if p.task_name_base64.is_some()
        || p.queue_filter.is_some()
        || p.queue_base64.is_some()
        || p.error_base64.is_some()
    {
        return Err("queue_filter and the base64 fields are only for a posted form.");
    }
    let queue = p.queue.as_deref().filter(|q| !q.is_empty());
    bulk_of(p, p.task_name.as_deref(), queue, p.error.as_deref())
}

/// A posted form as the action it asks for, or the 400 message. Each encoded field is decoded
/// once, and one that is missing, contradictory or does not decode never widens the action.
fn parse_form(p: &BulkParams) -> Result<Bulk, &'static str> {
    if p.task_name.is_some() || p.queue.is_some() || p.error.is_some() {
        return Err(RAW_FIELD);
    }
    let task_name = p.task_name_base64.as_deref().and_then(decode);
    let queue = match (p.queue_filter.as_deref(), p.queue_base64.as_deref()) {
        (Some("any"), None) => None,
        (Some("exact"), Some(q)) => Some(decode(q).ok_or("Invalid queue_base64.")?),
        _ => return Err("A form needs one queue, or all queues. Open the action again."),
    };
    let error = match p.error_base64.as_deref() {
        Some(e) => Some(decode(e).ok_or("Invalid error_base64.")?),
        None => None,
    };
    bulk_of(p, task_name.as_deref(), queue.as_deref(), error.as_deref())
}

/// The action `p` names, on the decoded names and error; no `queue` means every queue.
fn bulk_of(
    p: &BulkParams,
    task_name: Option<&str>,
    queue: Option<&str>,
    error: Option<&str>,
) -> Result<Bulk, &'static str> {
    let error = error_filter(p.error_filter.as_deref(), error)?;
    let action = match (p.action.as_str(), error) {
        ("cancel", ErrorFilter::Any) => BulkAction::Cancel,
        ("cancel", _) => return Err("Cancel takes no error filter."),
        ("replay", error) => BulkAction::Replay { error },
        _ => return Err("Unknown action."),
    };
    let task_name =
        TaskName::try_from(task_name.unwrap_or_default()).map_err(|_| "Invalid task name.")?;
    let queue = queue
        .map(QueueName::try_from)
        .transpose()
        .map_err(|_| "Invalid queue name.")?;
    let b = Bulk {
        action,
        filter: BulkFilter { task_name, queue },
    };
    if !can_type(b.task_name()) {
        return Err(
            "This task name has a line break, which the confirmation box cannot hold. \
             Cancel or replay its tasks from their own pages.",
        );
    }
    Ok(b)
}

/// What `bulk_fields.html` and the confirm page read.
impl Bulk {
    fn verb(&self) -> &'static str {
        match self.action {
            BulkAction::Replay { .. } => "replay",
            BulkAction::Cancel => "cancel",
        }
    }

    fn task_name(&self) -> &str {
        self.filter.task_name.as_str()
    }

    fn queue(&self) -> Option<&str> {
        self.filter.queue.as_ref().map(QueueName::as_str)
    }

    fn error_filter(&self) -> &'static str {
        match &self.action {
            BulkAction::Replay {
                error: ErrorFilter::Missing,
            } => "missing",
            BulkAction::Replay {
                error: ErrorFilter::Exact(_),
            } => "exact",
            _ => "any",
        }
    }

    fn error(&self) -> Option<&str> {
        match &self.action {
            BulkAction::Replay {
                error: ErrorFilter::Exact(e),
            } => Some(e),
            _ => None,
        }
    }
}

#[derive(Template)]
#[template(path = "confirm.html")]
struct ConfirmPage<'a> {
    base: &'a str,
    refresh: u64,
    b: &'a Bulk,
    count: String,
}

#[derive(Template)]
#[template(path = "bulk_result.html")]
struct ResultPage<'a> {
    base: &'a str,
    refresh: u64,
    /// The action Run again would start, if it can: `None` when the failed lookup left it unknown
    /// or its task name cannot be confirmed.
    again: Option<&'a Bulk>,
    /// Run again's reason: the one this action was given.
    reason: &'a str,
    done: &'a str,
    action_id: i64,
    affected: Option<i64>,
    budget_spent: bool,
    failure: Option<String>,
}

async fn confirm<P: SchedulerPool>(
    State(state): State<AppState<P>>,
    Query(p): Query<BulkParams>,
) -> Response {
    let b = match parse_link(&p) {
        Ok(b) => b,
        Err(m) => return fail(&state, StatusCode::BAD_REQUEST, m),
    };
    let cap = state.config.overview.count_cap;
    let (action, filter) = (b.action.clone(), b.filter.clone());
    let n = db::read(&state.pool, state.config.statement_timeout, move |c| {
        Box::pin(async move {
            match &action {
                BulkAction::Replay { error } => {
                    store::count_replayable(c, &filter, error, cap).await
                }
                BulkAction::Cancel => store::count_cancellable(c, &filter, cap).await,
            }
        })
    })
    .await;
    match n {
        Ok(n) => render(
            ConfirmPage {
                base: &state.config.base_path,
                refresh: state.config.refresh_seconds,
                b: &b,
                count: if n >= i64::from(cap.get()) {
                    format!("{n}+")
                } else {
                    n.to_string()
                },
            },
            StatusCode::OK,
        ),
        Err(e) => db_fail(&state, e),
    }
}

async fn bulk<P: SchedulerPool>(
    State(state): State<AppState<P>>,
    op: Operator,
    Form(f): Form<BulkForm>,
) -> Response {
    if !f.action_id.is_empty() {
        return resume(&state, &op, &f.action_id).await;
    }
    let b = match parse_form(&f.params) {
        Ok(b) => b,
        Err(m) => return fail(&state, StatusCode::BAD_REQUEST, m),
    };
    if f.confirm_name != b.task_name() {
        return fail(
            &state,
            StatusCode::BAD_REQUEST,
            "Type the task name to confirm.",
        );
    }
    let reason = match reason(&state, &f.reason) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let mut conn = match db::acquire(&state.pool, state.config.statement_timeout).await {
        Ok(c) => c,
        Err(e) => return db_fail(&state, e),
    };
    let id = match store::start_bulk(&mut conn, &b.action, &b.filter, op.name(), &reason).await {
        Ok(id) => id,
        Err(e) => return db_fail(&state, e),
    };
    match store::resume_bulk(&mut conn, id, BULK_BUDGET).await {
        Ok(Some(o)) => result(&state, &b, reason.as_str(), id, o),
        Ok(None) => db_fail(
            &state,
            SchedulerError::Invariant("bulk action disappeared after start"),
        ),
        Err(e) => bulk_failure(&state, id, e),
    }
}

/// The bulk result page for a failed run, keeping the action id so Continue can retry it.
fn bulk_failure(
    state: &AppState<impl SchedulerPool>,
    action_id: i64,
    e: SchedulerError,
) -> Response {
    let status = db_status(&e);
    render(
        ResultPage {
            base: &state.config.base_path,
            refresh: 0,
            again: None,
            reason: "",
            done: "",
            action_id,
            affected: None,
            budget_spent: false,
            failure: Some(e.to_string()),
        },
        status,
    )
}

/// Continue: more batches of the bulk action `id`, under its own filter, operator and reason.
/// Its audit row names the operator who started it, so nobody else can run more of it.
async fn resume<P: SchedulerPool>(state: &AppState<P>, op: &Operator, id: &str) -> Response {
    let Ok(id) = id.parse::<i64>() else {
        return fail(state, StatusCode::BAD_REQUEST, "Invalid action id.");
    };
    let not_found = || fail(state, StatusCode::NOT_FOUND, "No bulk action has that id.");
    let cap = state.config.overview.count_cap;
    let found = match db::read(&state.pool, state.config.statement_timeout, move |c| {
        Box::pin(store::admin_action(c, id, cap))
    })
    .await
    {
        Ok(a) => a,
        // The failure page needs only the id: keeping it lets Continue retry the same action.
        Err(e) => return bulk_failure(state, id, e),
    };
    let Some(AdminAction {
        target:
            AdminActionTarget::Bulk {
                action,
                task_name,
                queue,
                ..
            },
        operator,
        reason,
        ..
    }) = found
    else {
        return not_found();
    };
    if operator != op.as_str() {
        return fail(
            state,
            StatusCode::FORBIDDEN,
            format!(
                "Action {id} was started by {operator}, and only they can continue it. \
                 Start your own bulk action from the overview instead."
            ),
        );
    }
    let b = Bulk {
        action,
        filter: BulkFilter { task_name, queue },
    };
    let mut conn = match db::acquire(&state.pool, state.config.statement_timeout).await {
        Ok(c) => c,
        Err(e) => return bulk_failure(state, id, e),
    };
    match store::resume_bulk(&mut conn, id, BULK_BUDGET).await {
        Ok(Some(o)) => result(state, &b, &reason, id, o),
        Ok(None) => not_found(),
        Err(e) => bulk_failure(state, id, e),
    }
}

fn result(
    state: &AppState<impl SchedulerPool>,
    b: &Bulk,
    reason: &str,
    action_id: i64,
    o: BulkOutcome,
) -> Response {
    render(
        ResultPage {
            base: &state.config.base_path,
            refresh: state.config.refresh_seconds,
            again: can_type(b.task_name()).then_some(b),
            reason,
            done: match b.action {
                BulkAction::Replay { .. } => "replayed",
                BulkAction::Cancel => "cancelled",
            },
            action_id,
            affected: Some(o.affected),
            budget_spent: o.stopped == BulkStop::BudgetSpent,
            failure: None,
        },
        StatusCode::OK,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(query: &str) -> Result<BulkAction, &'static str> {
        parse_link(&serde_urlencoded::from_str::<BulkParams>(query).unwrap()).map(|b| b.action)
    }

    #[test]
    fn parse_reads_the_error_filter_into_its_meaning() {
        let replay = |error| Ok(BulkAction::Replay { error });
        assert_eq!(
            parsed("action=replay&task_name=a&error_filter=exact&error="),
            replay(ErrorFilter::Exact(String::new()))
        );
        assert_eq!(
            parsed("action=replay&task_name=a&error_filter=missing"),
            replay(ErrorFilter::Missing)
        );
        assert_eq!(
            parsed("action=replay&task_name=a"),
            replay(ErrorFilter::Any)
        );
        assert_eq!(parsed("action=cancel&task_name=a"), Ok(BulkAction::Cancel));
    }

    #[test]
    fn parse_rejects_a_cancel_with_an_error_filter() {
        assert_eq!(
            parsed("action=cancel&task_name=a&error_filter=exact&error=x"),
            Err("Cancel takes no error filter.")
        );
        assert_eq!(
            parsed("action=replay&task_name=a&error_filter=exact"),
            Err("An exact error filter needs an error.")
        );
        assert_eq!(
            parsed("action=replay&task_name=a&error_filter=some"),
            Err("Unknown error filter.")
        );
        // An `error` without `exact` (an old link's shape) never widens to `any`.
        for q in [
            "action=replay&task_name=a&error=x",
            "action=replay&task_name=a&error_filter=missing&error=x",
            "action=cancel&task_name=a&error=",
        ] {
            assert_eq!(
                parsed(q),
                Err("error is only for error_filter=exact."),
                "{q}"
            );
        }
    }

    // The budget-spent branch needs 500+ rows and the fixed 10 s budget to reach end to end.
    #[test]
    fn budget_spent_result_offers_continue() {
        let b = parse_link(&BulkParams {
            action: "cancel".into(),
            task_name: Some("a".into()),
            ..Default::default()
        })
        .unwrap_or_else(|e| panic!("{e}"));
        let html = ResultPage {
            base: "",
            refresh: 0,
            again: Some(&b),
            reason: "r",
            done: "cancelled",
            action_id: 7,
            affected: Some(500),
            budget_spent: true,
            failure: None,
        }
        .render()
        .unwrap();
        assert!(html.contains("Continue"), "{html}");
        assert!(!html.contains("Run again"), "{html}");
        // Continue posts only the action id, so it resumes that action.
        assert!(html.contains("name=\"action_id\" value=\"7\""), "{html}");
        assert!(!html.contains("name=\"task_name_base64\""), "{html}");
    }
}
