//! JSON routes under `/api`: task inspection, audited replay and (with `cron`) audited job
//! pause, resume and delete.
use axum::Json;
use axum::Router;
use axum::extract::Path;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::routing::post;
#[cfg(feature = "cron")]
use pg_task_scheduler::JobId;
use pg_task_scheduler::SchedulerError;
use pg_task_scheduler::SchedulerPool;
use pg_task_scheduler::StoredTaskKey;
use pg_task_scheduler::TaskId;
use pg_task_scheduler::TaskPayload;
use pg_task_scheduler::TaskState;
use pg_task_scheduler::TaskView;
#[cfg(feature = "cron")]
use pg_task_scheduler::jobs::Applied;
#[cfg(feature = "cron")]
use pg_task_scheduler::jobs::{self};
use pg_task_scheduler::queue;
use pg_task_scheduler::store;
#[cfg(feature = "cron")]
use pg_task_scheduler::store::ScheduleAction;

use crate::AppState;
use crate::Operator;
use crate::db;

type ApiError = (StatusCode, String);

pub(crate) fn routes<P: SchedulerPool>() -> Router<AppState<P>> {
    let router = Router::new()
        .route("/api/tasks/:id", get(task::<P>))
        .route("/api/tasks/:id/replay", post(replay_task::<P>));
    #[cfg(feature = "cron")]
    let router = router
        .route("/api/jobs", get(list_jobs::<P>))
        .route("/api/jobs/:id/pause", post(pause_job::<P>))
        .route("/api/jobs/:id/resume", post(resume_job::<P>))
        .route("/api/jobs/:id/delete", post(delete_job::<P>));
    router
}

/// A pool failure is 503, anything else 500.
fn error(e: SchedulerError) -> ApiError {
    let status = match e {
        SchedulerError::Pool(_) => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, e.to_string())
}

#[cfg(feature = "cron")]
#[derive(serde::Serialize)]
struct JobView {
    id: JobId,
    name: String,
    task_name: String,
    /// The stored text, even when it does not parse.
    cron_expression: String,
    /// Paused by an operator.
    is_paused: bool,
    /// Why the stored cron does not parse, if it does not.
    cron_error: Option<String>,
    /// The materializer's diagnostic, if it rejected the job.
    rejection: Option<String>,
    /// Whether the materializer creates its tasks: `Job::materializes`.
    materializes: bool,
}

#[cfg(feature = "cron")]
impl From<pg_task_scheduler::Job> for JobView {
    fn from(j: pg_task_scheduler::Job) -> Self {
        let materializes = j.materializes();
        let cron_error = match &j.cron {
            pg_task_scheduler::StoredCron::Invalid { error, .. } => Some(error.clone()),
            pg_task_scheduler::StoredCron::Valid(_) => None,
        };
        JobView {
            id: j.id,
            name: j.name.as_str().to_owned(),
            task_name: j.task_name.as_str().to_owned(),
            cron_expression: j.cron.as_str().to_owned(),
            is_paused: matches!(j.lifecycle, pg_task_scheduler::JobLifecycle::Paused),
            cron_error,
            rejection: j.rejection,
            materializes,
        }
    }
}

#[cfg(feature = "cron")]
async fn list_jobs<P: SchedulerPool>(
    State(s): State<AppState<P>>,
) -> Result<Json<Vec<JobView>>, ApiError> {
    let jobs = db::read(&s.pool, s.config.statement_timeout, |c| {
        Box::pin(jobs::list(c))
    })
    .await
    .map_err(error)?;
    Ok(Json(jobs.into_iter().map(JobView::from).collect()))
}

#[cfg(feature = "cron")]
fn applied(a: Applied, id: JobId) -> Result<StatusCode, ApiError> {
    match a {
        Applied::Changed | Applied::Unchanged => Ok(StatusCode::NO_CONTENT),
        Applied::NotFound => Err((StatusCode::NOT_FOUND, format!("no job with id {}", id.0))),
    }
}

/// An audited schedule action: the store call locks the job, changes it and records the
/// operator and reason in one transaction.
#[cfg(feature = "cron")]
async fn job_action<P: SchedulerPool>(
    s: &AppState<P>,
    operator: &Operator,
    id: JobId,
    req: &ReasonRequest,
    action: ScheduleAction,
) -> Result<StatusCode, ApiError> {
    let reason = req.reason()?;
    let mut c = db::acquire(&s.pool, s.config.statement_timeout)
        .await
        .map_err(error)?;
    let op = operator.name();
    let outcome = match action {
        ScheduleAction::Pause => store::pause_schedule(&mut c, id, op, &reason).await,
        ScheduleAction::Resume => store::resume_schedule(&mut c, id, op, &reason).await,
        ScheduleAction::Delete => store::delete_schedule(&mut c, id, op, &reason).await,
    };
    applied(outcome.map_err(error)?, id)
}

#[cfg(feature = "cron")]
async fn pause_job<P: SchedulerPool>(
    State(s): State<AppState<P>>,
    operator: Operator,
    Path(id): Path<JobId>,
    Json(req): Json<ReasonRequest>,
) -> Result<StatusCode, ApiError> {
    job_action(&s, &operator, id, &req, ScheduleAction::Pause).await
}

#[cfg(feature = "cron")]
async fn resume_job<P: SchedulerPool>(
    State(s): State<AppState<P>>,
    operator: Operator,
    Path(id): Path<JobId>,
    Json(req): Json<ReasonRequest>,
) -> Result<StatusCode, ApiError> {
    job_action(&s, &operator, id, &req, ScheduleAction::Resume).await
}

#[cfg(feature = "cron")]
async fn delete_job<P: SchedulerPool>(
    State(s): State<AppState<P>>,
    operator: Operator,
    Path(id): Path<JobId>,
    Json(req): Json<ReasonRequest>,
) -> Result<StatusCode, ApiError> {
    job_action(&s, &operator, id, &req, ScheduleAction::Delete).await
}

#[derive(serde::Serialize)]
struct TaskJson {
    id: i64,
    task_key: TaskKeyJson,
    task_name: String,
    queue: String,
    status: &'static str,
    payload: PayloadJson,
    attempts: u32,
    max_attempts: u32,
    due_at: chrono::DateTime<chrono::Utc>,
    locked_by: Option<String>,
    last_error: Option<String>,
    completed_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// `{"json": <value>}`, or `{"unreadable": {"text": ..., "error": ...}}` when the stored
/// payload does not parse.
#[derive(serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum PayloadJson {
    Json(serde_json::Value),
    Unreadable { text: String, error: String },
}

/// `{"valid": "<key>"}`, or `{"invalid": {"text": ..., "error": ...}}` when the stored key
/// fails the identifier policy.
#[derive(serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum TaskKeyJson {
    Valid(String),
    Invalid { text: String, error: String },
}

impl From<TaskView> for TaskJson {
    fn from(t: TaskView) -> Self {
        let (locked_by, completed_at) = match &t.state {
            TaskState::Queued => (None, None),
            TaskState::Running { locked_by, .. } => (Some(locked_by.as_str().to_owned()), None),
            TaskState::Finished { completed_at, .. } => (None, Some(*completed_at)),
        };
        let payload = match t.payload {
            TaskPayload::Json(v) => PayloadJson::Json(v),
            TaskPayload::Unreadable { text, error } => PayloadJson::Unreadable { text, error },
        };
        TaskJson {
            payload,
            id: t.id.0,
            task_key: match t.task_key {
                StoredTaskKey::Valid(k) => TaskKeyJson::Valid(k.as_str().to_owned()),
                StoredTaskKey::Invalid { text, error } => TaskKeyJson::Invalid {
                    text,
                    error: error.to_string(),
                },
            },
            task_name: t.task_name.as_str().to_owned(),
            queue: t.queue.as_str().to_owned(),
            status: t.state.status().as_str(),
            attempts: t.attempts,
            max_attempts: t.max_attempts.get(),
            due_at: t.due_at,
            locked_by,
            last_error: t.last_error,
            completed_at,
        }
    }
}

async fn task<P: SchedulerPool>(
    State(s): State<AppState<P>>,
    Path(id): Path<i64>,
) -> Result<Json<TaskJson>, ApiError> {
    let t = db::read(&s.pool, s.config.statement_timeout, |c| {
        Box::pin(store::task(c, TaskId(id)))
    })
    .await
    .map_err(error)?
    .ok_or((StatusCode::NOT_FOUND, format!("no task with id {id}")))?;
    Ok(Json(t.into()))
}

/// The body of every audited JSON action. Any `operator` field is ignored: the operator is who
/// authenticated. A missing `reason` reads as blank, so it is the same 400 as an empty one.
#[derive(serde::Deserialize)]
struct ReasonRequest {
    #[serde(default)]
    reason: String,
}

impl ReasonRequest {
    /// The reason, trimmed and required like the forms'; 400 otherwise.
    fn reason(&self) -> Result<pg_task_scheduler::ActionReason, ApiError> {
        pg_task_scheduler::ActionReason::try_from(self.reason.trim()).map_err(|e| {
            let msg = match e {
                pg_task_scheduler::IdentifierError::ContainsNul => {
                    "a reason must not contain NUL characters"
                }
                _ => "a reason is required",
            };
            (StatusCode::BAD_REQUEST, msg.to_owned())
        })
    }
}

async fn replay_task<P: SchedulerPool>(
    State(s): State<AppState<P>>,
    operator: Operator,
    Path(id): Path<i64>,
    Json(req): Json<ReasonRequest>,
) -> Result<StatusCode, ApiError> {
    let reason = req.reason()?;
    let mut c = db::acquire(&s.pool, s.config.statement_timeout)
        .await
        .map_err(error)?;
    if queue::replay(&mut c, TaskId(id), operator.name(), &reason)
        .await
        .map_err(error)?
    {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err((
            StatusCode::CONFLICT,
            "task is not dead or cancelled, or does not exist".to_owned(),
        ))
    }
}
