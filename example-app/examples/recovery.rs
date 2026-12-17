//! Recovery exercise: two worker processes under steady load, interrupted one way at a time, then
//! every task, attempt, command and effect reconciled. It kills processes and its PostgreSQL
//! container, so it needs a disposable one and is never part of a test run:
//!
//! ```sh
//! docker run -d --name pgts-recovery -p 127.0.0.1:55419:5432 \
//!     -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=password postgres:18
//! cd example-app
//! DATABASE_URL=postgres://postgres:password@127.0.0.1:55419/postgres \
//! CONTAINER=pgts-recovery OUT=/tmp/recovery cargo run --release --locked --example recovery
//! ```
//!
//! `STEADY_SECS` (default 180) is the steady traffic before and after each interruption. `OUT` gets
//! the settings, every enqueue, receipt, health change and sample, the workers' logs, and the
//! results. It exits 1 if a check fails, and leaves the database and `OUT` as they are. It refuses
//! to start if `CONTAINER` is not the server that `DATABASE_URL` reaches.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fs::File;
use std::io::Write as _;
use std::num::NonZeroUsize;
use std::path::Path;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use chrono::DateTime;
use chrono::Utc;
use diesel::QueryableByName;
use diesel::sql_types::BigInt;
use diesel::sql_types::Double;
use diesel::sql_types::Integer;
use diesel::sql_types::Nullable;
use diesel::sql_types::Text;
use diesel::sql_types::Timestamptz;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::pooled_connection::deadpool::Pool as Deadpool;
use pg_task_scheduler::CommandKey;
use pg_task_scheduler::EnqueueOptions;
use pg_task_scheduler::Enqueued;
use pg_task_scheduler::MaxAttempts;
use pg_task_scheduler::OutboxCommand;
use pg_task_scheduler::Retention;
use pg_task_scheduler::Scheduler;
use pg_task_scheduler::Task;
use pg_task_scheduler::TaskContext;
use pg_task_scheduler::TaskError;
use pg_task_scheduler::TaskId;
use pg_task_scheduler::Topic;
use pg_task_scheduler::enqueue;
use pg_task_scheduler::replay;
use pg_task_scheduler::store;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::process::Child;
use tokio::process::ChildStdin;
use tokio::process::Command;
use tokio::task::JoinSet;
use tokio::time::MissedTickBehavior;
use tokio::time::interval;
use tokio::time::sleep;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

type Pool = Deadpool<AsyncPgConnection>;
type Error = Box<dyn std::error::Error + Send + Sync>;

const NAMESPACE: &str = "recovery-1";
const RATE: u64 = 20;
const BURST_RATE: u64 = 40;
const BURST: Duration = Duration::from_secs(20);
const HANDLER_MS: u64 = 50;
const PAYLOAD_BYTES: usize = 1024;
const SLOTS: usize = 4;
const WORKER_POOL: usize = 16;
const LEASE: Duration = Duration::from_secs(30);
const HEARTBEAT: Duration = Duration::from_secs(10);
const REAPER: Duration = Duration::from_secs(20);
const CRASH_DELAY: Duration = Duration::from_secs(10);
const PUBLISHED: Duration = Duration::from_secs(60);
const RETENTION_BATCH: u32 = 1600;
const SEED_PUBLISHED: i64 = 8000;
const SEED_PENDING: i64 = 100;
const WITHHELD: usize = 100;
/// Longer than the lease.
const OUTAGE: Duration = Duration::from_secs(45);

// Limits.
const MAX_DUE_AGE: f64 = 5.0;
const MAX_P95: f64 = 2.0;
const MAX_SEED_DRAIN: f64 = 300.0;
const MAX_BYTES: i64 = 1 << 30;
const MAX_DETECT: f64 = 60.0;
const MAX_RECOVER: f64 = 120.0;
/// Between neighbouring samples: the one-second cadence and half a second for scheduling delays.
/// Under two seconds, so one failed poll breaks it.
const MAX_GAP: f64 = 1.5;

#[derive(Clone, Serialize, Deserialize, PartialEq)]
struct Args {
    key: String,
    topic: String,
    /// The first attempt reports its claim, then waits for ever before any effect.
    hold: bool,
    work_ms: u64,
    pad: String,
}

impl Args {
    fn new(key: &str, topic: &str) -> Self {
        Self {
            key: key.into(),
            topic: topic.into(),
            hold: false,
            work_ms: HANDLER_MS,
            pad: "x".repeat(PAYLOAD_BYTES),
        }
    }
}

struct Effect;
impl Task for Effect {
    const NAME: &'static str = "recovery.effect";
    type Args = Args;
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let url = std::env::var("DATABASE_URL")?;
    match std::env::args().nth(1).as_deref() {
        Some("worker") => worker(&app_url(&url), &std::env::var("RECEIVER")?).await,
        _ => drive(&url).await,
    }
}

/// The README's production connection settings.
fn app_url(url: &str) -> String {
    format!(
        "{url}?options=-c%20search_path%3Dtask_queue&tcp_user_timeout=30\
         &keepalives=1&keepalives_idle=30"
    )
}

fn pool(url: &str, size: usize) -> Pool {
    Deadpool::builder(AsyncDieselConnectionManager::<AsyncPgConnection>::new(url))
        .max_size(size)
        .build()
        .expect("pool")
}

// ---------------------------------------------------------------- worker process

async fn worker(url: &str, receiver: &str) -> Result<(), Error> {
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .init();
    let pool = pool(url, WORKER_POOL);
    let handler_pool = pool.clone();
    let receiver: Arc<str> = receiver.into();
    let scheduler = Scheduler::builder(pool.clone())
        .queue("default", NonZeroUsize::new(SLOTS).unwrap())?
        .lease_duration(LEASE)
        .heartbeat_interval(HEARTBEAT)
        .reaper_interval(REAPER)
        .crash_retry_delay(CRASH_DELAY)
        .retention(Retention {
            outbox_published: PUBLISHED,
            batch_size: RETENTION_BATCH.try_into()?,
            ..Retention::default()
        })
        .register_task::<Effect, _, _>(move |ctx, args| {
            handle(handler_pool.clone(), receiver.clone(), ctx, args)
        })?
        .build()?;

    let id = scheduler.worker_id().as_str().to_owned();
    let mut health = scheduler.health();
    tokio::spawn(async move {
        loop {
            let h = health.borrow_and_update().clone();
            let line = json!({"at": Utc::now(), "worker": id, "status": format!("{:?}", h.status),
                "failures": h.consecutive_failures, "error": h.last_error});
            println!("{line}");
            if health.changed().await.is_err() {
                return;
            }
        }
    });
    // `hold` takes every session the pool will give and keeps it; `release` returns them.
    tokio::spawn(async move {
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        let mut held = JoinSet::new();
        while let Ok(Some(line)) = lines.next_line().await {
            match line.as_str() {
                "hold" => {
                    for _ in 0..WORKER_POOL {
                        let pool = pool.clone();
                        held.spawn(async move {
                            let _conn = pool.get().await;
                            std::future::pending::<()>().await
                        });
                    }
                }
                _ => held.abort_all(),
            }
        }
    });
    let stop = CancellationToken::new();
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let on_term = stop.clone();
    tokio::spawn(async move {
        term.recv().await;
        on_term.cancel();
    });
    scheduler.run_until_shutdown(stop).await;
    // Returning would wait for the blocked read of stdin.
    std::process::exit(0);
}

async fn handle(
    pool: Pool,
    receiver: Arc<str>,
    ctx: TaskContext,
    args: Args,
) -> Result<(), TaskError> {
    let attempt = ctx.lease.attempt_no().get();
    let body = json!({"key": args.key, "pad": args.pad});
    let message = |op: &str| {
        json!({"op": op, "key": args.key, "worker": ctx.lease.worker_id().as_str(),
            "attempt": attempt, "body": body})
    };
    if args.hold && attempt == 1 {
        send(&receiver, &message("claimed"))
            .await
            .map_err(TaskError::retry)?;
        std::future::pending::<()>().await;
    }
    if send(&receiver, &message("effect"))
        .await
        .map_err(TaskError::retry)?
        != "ok"
    {
        return Err(TaskError::retry("the receiver rejected the effect"));
    }
    sleep(Duration::from_millis(args.work_ms)).await;
    let command = OutboxCommand {
        command_key: CommandKey::try_from(format!("{NAMESPACE}:{}", ctx.lease.task_id().0))
            .map_err(TaskError::permanent)?,
        topic: Topic::try_from(args.topic.as_str()).map_err(TaskError::permanent)?,
        payload: body,
    };
    let mut conn = pool.get().await.map_err(TaskError::retry)?;
    store::complete_with_outbox(&mut conn, &ctx.lease, &command)
        .await
        .map_err(TaskError::retry)
}

/// One request, one reply line.
async fn send(receiver: &str, message: &Value) -> Result<String, std::io::Error> {
    let mut stream = TcpStream::connect(receiver).await?;
    stream.write_all(format!("{message}\n").as_bytes()).await?;
    let mut reply = String::new();
    BufReader::new(stream).read_line(&mut reply).await?;
    match reply.trim_end() {
        "" => Err(std::io::Error::other("the receiver closed the connection")),
        reply => Ok(reply.to_owned()),
    }
}

// ---------------------------------------------------------------- receiver

#[derive(Clone, Serialize)]
struct Receipt {
    at: DateTime<Utc>,
    op: String,
    key: String,
    worker: String,
    attempt: i64,
    /// The first receipt of this key: the effect was applied now.
    applied: bool,
    /// A repeated key came with another body.
    conflict: bool,
}

/// Applies each logical key once. A receipt is on disk before its reply is sent.
#[derive(Default)]
struct Receiver {
    log: Option<File>,
    receipts: Vec<Receipt>,
    applied: HashMap<(String, String), Value>,
    /// Keys whose next effect is persisted but never answered.
    unanswered: HashSet<String>,
    rejected: HashSet<String>,
}

impl Receiver {
    /// The reply, or `None` to hold the connection open without one.
    fn accept(&mut self, m: &Value) -> Option<&'static str> {
        let text = |f: &str| m[f].as_str().unwrap_or_default().to_owned();
        let (op, key) = (text("op"), text("key"));
        if op == "effect" && self.rejected.contains(&key) {
            return Some("rejected");
        }
        let (mut applied, mut conflict) = (false, false);
        if op != "claimed" {
            match self.applied.get(&(op.clone(), key.clone())) {
                Some(body) => conflict = *body != m["body"],
                None => {
                    applied = true;
                    self.applied
                        .insert((op.clone(), key.clone()), m["body"].clone());
                }
            }
        }
        let receipt = Receipt {
            at: Utc::now(),
            worker: text("worker"),
            attempt: m["attempt"].as_i64().unwrap_or_default(),
            applied,
            conflict,
            op,
            key,
        };
        let log = self.log.as_mut().expect("receipt log");
        writeln!(log, "{}", json!(receipt)).expect("write receipt");
        log.sync_data().expect("sync receipt");
        let reply = receipt.op != "claimed"
            && !(receipt.op == "effect" && self.unanswered.remove(&receipt.key));
        self.receipts.push(receipt);
        reply.then_some("ok")
    }

    fn of(&self, op: &str, key: &str) -> Vec<Receipt> {
        let of = |r: &&Receipt| r.op == op && r.key == key;
        self.receipts.iter().filter(of).cloned().collect()
    }
}

async fn receive(listener: TcpListener, receiver: Arc<Mutex<Receiver>>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let receiver = receiver.clone();
        tokio::spawn(async move {
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            if stream.read_line(&mut line).await.unwrap_or(0) == 0 {
                return;
            }
            let Ok(message) = serde_json::from_str(&line) else {
                return;
            };
            let reply = receiver.lock().unwrap().accept(&message);
            match reply {
                Some(reply) => {
                    let _ = stream.write_all(format!("{reply}\n").as_bytes()).await;
                }
                // Until the caller goes away.
                None => {
                    let _ = stream.read_line(&mut line).await;
                }
            }
        });
    }
}

// ---------------------------------------------------------------- driver

#[derive(Clone, Serialize)]
struct Health {
    at: DateTime<Utc>,
    worker: String,
    status: String,
}

struct Proc {
    child: Child,
    stdin: ChildStdin,
    id: String,
}

impl Proc {
    fn pid(&self) -> String {
        self.child.id().expect("running worker").to_string()
    }
}

#[derive(Clone, Serialize)]
struct Sample {
    /// When the poll began, so that a slow one cannot narrow the gap a failed one leaves.
    at: DateTime<Utc>,
    due_age: f64,
    /// p95 enqueue to completion of the tasks completed in the last 10 s.
    p95: f64,
    queued: i64,
    running: i64,
    dead: i64,
    unpublished: i64,
    /// Published rows past their retention.
    overdue: i64,
    seeds: i64,
    bytes: i64,
    healthy: bool,
}

/// The longest time between neighbouring `times`. Only successful polls are kept in memory, so a
/// failed or stalled one shows as a gap.
fn longest_gap(times: impl IntoIterator<Item = DateTime<Utc>>) -> f64 {
    let times: Vec<_> = times.into_iter().collect();
    let gaps = times.windows(2).map(|w| secs(w[0], w[1]));
    gaps.fold(0.0, f64::max)
}

/// The first of ten samples in a row after `from`, none missed, that are all within the steady
/// limits.
fn first_settled(samples: &[Sample], from: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let after: Vec<&Sample> = samples.iter().filter(|s| s.at > from).collect();
    let ok = |s: &&Sample| s.healthy && s.due_age < MAX_DUE_AGE && s.p95 < MAX_P95;
    after
        .windows(10)
        .find(|w| w.iter().all(ok) && longest_gap(w.iter().map(|s| s.at)) <= MAX_GAP)
        .map(|w| w[0].at)
}

#[derive(Serialize)]
struct Case {
    name: &'static str,
    interrupted: DateTime<Utc>,
    detected: DateTime<Utc>,
    restored: DateTime<Utc>,
    normal: DateTime<Utc>,
}

struct Enqueue {
    id: i64,
    /// Errors before the key was confirmed.
    errors: u32,
    /// The retry found the task already there: the failed call had committed.
    existed: bool,
}

#[derive(Default)]
struct State {
    health: Vec<Health>,
    samples: Vec<Sample>,
    enqueued: BTreeMap<String, Enqueue>,
    checks: Vec<(bool, String)>,
    cases: Vec<Case>,
}

struct Driver {
    out: PathBuf,
    url: String,
    pool: Pool,
    receiver: Arc<Mutex<Receiver>>,
    receiver_addr: String,
    state: Mutex<State>,
    live: Mutex<HashSet<String>>,
    procs: tokio::sync::Mutex<Vec<Proc>>,
}

#[derive(QueryableByName)]
struct Count {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

#[derive(QueryableByName)]
struct Replays {
    #[diesel(sql_type = BigInt)]
    task_id: i64,
    #[diesel(sql_type = BigInt)]
    n: i64,
}

#[derive(QueryableByName)]
struct Pending {
    #[diesel(sql_type = BigInt)]
    id: i64,
    #[diesel(sql_type = Text)]
    command_key: String,
    #[diesel(sql_type = diesel::sql_types::Jsonb)]
    payload: Value,
}

#[derive(QueryableByName)]
struct Measures {
    #[diesel(sql_type = Double)]
    p95: f64,
    #[diesel(sql_type = BigInt)]
    overdue: i64,
    #[diesel(sql_type = BigInt)]
    seeds: i64,
    #[diesel(sql_type = BigInt)]
    bytes: i64,
}

#[derive(QueryableByName)]
struct TaskRow {
    #[diesel(sql_type = BigInt)]
    id: i64,
    #[diesel(sql_type = Text)]
    task_key: String,
    #[diesel(sql_type = Text)]
    status: String,
    #[diesel(sql_type = BigInt)]
    lock_token: i64,
    #[diesel(sql_type = Timestamptz)]
    created_at: DateTime<Utc>,
    #[diesel(sql_type = Nullable<Timestamptz>)]
    completed_at: Option<DateTime<Utc>>,
}

#[derive(QueryableByName)]
struct AttemptRow {
    #[diesel(sql_type = BigInt)]
    task_id: i64,
    #[diesel(sql_type = Integer)]
    attempt_no: i32,
    #[diesel(sql_type = BigInt)]
    lock_token: i64,
    #[diesel(sql_type = Text)]
    worker_id: String,
    #[diesel(sql_type = Timestamptz)]
    started_at: DateTime<Utc>,
    #[diesel(sql_type = Nullable<Timestamptz>)]
    finished_at: Option<DateTime<Utc>>,
    #[diesel(sql_type = Nullable<Text>)]
    outcome: Option<String>,
}

fn secs(from: DateTime<Utc>, to: DateTime<Utc>) -> f64 {
    (to - from).num_milliseconds() as f64 / 1000.0
}

fn p95(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    let rank = (values.len() * 95).div_ceil(100).max(1) - 1;
    values.get(rank).copied().unwrap_or(0.0)
}

/// Poll `f` until it returns a value; an error names what was awaited.
async fn until<T>(
    what: &str,
    limit: Duration,
    mut f: impl AsyncFnMut() -> Option<T>,
) -> Result<T, Error> {
    timeout(limit, async {
        loop {
            if let Some(v) = f().await {
                return v;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .map_err(|_| format!("not within {limit:?}: {what}").into())
}

async fn run(program: &str, args: &[&str]) -> Result<String, Error> {
    let out = Command::new(program).args(args).output().await?;
    if !out.status.success() {
        return Err(format!(
            "{program} {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        )
        .into());
    }
    Ok(String::from_utf8(out.stdout)?.trim().to_owned())
}

/// Run `during` with the server killed, and start the server again even if `during` failed.
async fn outage<T>(
    server: impl AsyncFn(&'static str) -> Result<(), Error>,
    during: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    server("kill").await?;
    let seen = during.await;
    server("start").await?;
    seen
}

/// Refuse to go on unless `container`, whose `pg_controldata` output is `control`, holds the
/// server with the identifier `connected`: this exercise kills that container.
// ponytail: a replica or a copied data directory shares its identifier; neither is disposable.
fn same_server(container: &str, control: &str, connected: &str) -> Result<(), Error> {
    let held = control
        .lines()
        .find_map(|l| l.strip_prefix("Database system identifier:"))
        .map(str::trim);
    if held == Some(connected) {
        return Ok(());
    }
    Err(format!(
        "CONTAINER {container} holds the server {}, but DATABASE_URL reaches {connected}",
        held.unwrap_or("(none)")
    )
    .into())
}

const WAIT: Duration = Duration::from_secs(300);

impl Driver {
    fn check(&self, ok: bool, what: impl Into<String>) {
        let what = what.into();
        println!("{} {what}", if ok { "PASS" } else { "FAIL" });
        self.state.lock().unwrap().checks.push((ok, what));
    }

    fn append(&self, file: &str, line: &impl Serialize) {
        append(&self.out.join(file), line);
    }

    async fn count(&self, sql: &str) -> Result<i64, Error> {
        let mut conn = self.pool.get().await?;
        let row: Count = diesel::sql_query(sql).get_result(&mut conn).await?;
        Ok(row.n)
    }

    /// Start a worker process and wait until it is healthy.
    async fn spawn(self: &Arc<Self>) -> Result<String, Error> {
        let log = File::options().create(true).append(true).open(
            self.out
                .join(Utc::now().format("worker-%H%M%S%3f.log").to_string()),
        )?;
        let mut child = Command::new(std::env::current_exe()?)
            .arg("worker")
            .env("DATABASE_URL", &self.url)
            .env("RECEIVER", &self.receiver_addr)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(log)
            .kill_on_drop(true)
            .spawn()?;
        let mut lines = BufReader::new(child.stdout.take().expect("stdout")).lines();
        let stdin = child.stdin.take().expect("stdin");
        let first = lines
            .next_line()
            .await?
            .ok_or("the worker exited at start")?;
        let id = serde_json::from_str::<Value>(&first)?["worker"]
            .as_str()
            .unwrap_or("")
            .to_owned();
        let me = self.clone();
        tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                let v: Value = serde_json::from_str(&line).expect("health line");
                me.append("health.jsonl", &v);
                me.state.lock().unwrap().health.push(Health {
                    at: serde_json::from_value(v["at"].clone()).expect("health time"),
                    worker: v["worker"].as_str().unwrap_or_default().into(),
                    status: v["status"].as_str().unwrap_or_default().into(),
                });
            }
        });
        self.live.lock().unwrap().insert(id.clone());
        self.procs.lock().await.push(Proc {
            child,
            stdin,
            id: id.clone(),
        });
        until("the new worker is healthy", WAIT, async || {
            self.healthy(&id).then_some(())
        })
        .await?;
        Ok(id)
    }

    /// Send SIGKILL to the worker process `id`, without a drain.
    async fn kill(&self, id: &str) -> Result<DateTime<Utc>, Error> {
        let mut procs = self.procs.lock().await;
        let i = procs
            .iter()
            .position(|p| p.id == id)
            .ok_or("no such worker")?;
        let mut dead = procs.remove(i);
        self.live.lock().unwrap().remove(id);
        let at = Utc::now();
        dead.child.kill().await?;
        Ok(at)
    }

    fn healthy(&self, worker: &str) -> bool {
        let state = self.state.lock().unwrap();
        state
            .health
            .iter()
            .rev()
            .find(|h| h.worker == worker)
            .is_some_and(|h| h.status == "Healthy")
    }

    /// When `worker` first reported `status` after `from`.
    fn reported(&self, worker: &str, status: &str, from: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let state = self.state.lock().unwrap();
        let hit = |h: &&Health| h.worker == worker && h.status == status && h.at >= from;
        state.health.iter().find(hit).map(|h| h.at)
    }

    /// Enqueue `args`, retrying the same key until the server confirms it.
    async fn enqueue(&self, args: Args, options: EnqueueOptions) {
        let mut errors = 0;
        loop {
            let attempt = async {
                let mut conn = self.pool.get().await?;
                let key = args.key.as_str().try_into()?;
                Ok::<_, Error>(
                    enqueue::<Effect>(&mut conn, key, args.clone(), options.clone()).await?,
                )
            };
            match attempt.await {
                Ok(done) => {
                    let e = Enqueue {
                        id: done.id().0,
                        errors,
                        existed: matches!(done, Enqueued::Existing { .. }),
                    };
                    let line = json!({"at": Utc::now(), "key": args.key, "id": e.id,
                        "errors": errors, "existed": e.existed});
                    self.append("enqueued.jsonl", &line);
                    self.state
                        .lock()
                        .unwrap()
                        .enqueued
                        .insert(args.key.clone(), e);
                    return;
                }
                Err(_) => {
                    errors += 1;
                    sleep(Duration::from_millis(500)).await;
                }
            }
        }
    }

    /// Poll the documented outbox query for one topic, deliver, and publish if `ack`.
    async fn relay(&self, topic: &str, ack: bool) -> Result<usize, Error> {
        let mut conn = self.pool.get().await?;
        conn.transaction::<usize, Error, _>(async |c| {
            let rows: Vec<Pending> = diesel::sql_query(
                "SELECT o.id, o.command_key, p.payload FROM queue_outbox_pending q \
                 JOIN queue_outbox o ON o.id = q.outbox_id \
                 JOIN queue_outbox_topics t ON t.outbox_id = o.id \
                 JOIN queue_outbox_payloads p ON p.outbox_id = o.id \
                 WHERE t.topic = $1 ORDER BY q.outbox_id LIMIT 200 FOR UPDATE OF q SKIP LOCKED",
            )
            .bind::<Text, _>(topic)
            .load(c)
            .await?;
            for row in &rows {
                let m = json!({"op": "command", "key": row.command_key, "body": row.payload});
                send(&self.receiver_addr, &m).await?;
            }
            if ack {
                let ids: Vec<i64> = rows.iter().map(|r| r.id).collect();
                diesel::sql_query("DELETE FROM queue_outbox_pending WHERE outbox_id = ANY($1)")
                    .bind::<diesel::sql_types::Array<BigInt>, _>(ids)
                    .execute(c)
                    .await?;
            }
            Ok(rows.len())
        })
        .await
    }

    async fn sample(&self) -> Result<Sample, Error> {
        let at = Utc::now();
        let mut conn = self.pool.get().await?;
        let stats = store::queue_stats(&mut conn).await?;
        let m: Measures = diesel::sql_query(format!(
            "SELECT coalesce((SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY \
                 extract(epoch FROM completed_at - created_at)::float8) FROM queue_tasks \
                 WHERE completed_at > now() - interval '10 seconds'), 0) AS p95, \
               (SELECT count(*) FROM queue_outbox o WHERE created_at < now() - interval '{} seconds' \
                 AND NOT EXISTS (SELECT FROM queue_outbox_pending q WHERE q.outbox_id = o.id)) \
                 AS overdue, \
               (SELECT count(*) FROM queue_outbox o WHERE task_id < 0 \
                 AND NOT EXISTS (SELECT FROM queue_outbox_pending q WHERE q.outbox_id = o.id)) \
                 AS seeds, \
               (SELECT sum(pg_total_relation_size(oid))::int8 FROM pg_class \
                 WHERE relkind = 'r' AND relnamespace = 'task_queue'::regnamespace) AS bytes",
            PUBLISHED.as_secs()
        ))
        .get_result(&mut conn)
        .await?;
        let live: Vec<String> = self.live.lock().unwrap().iter().cloned().collect();
        Ok(Sample {
            at,
            due_age: stats.oldest_due_age.map_or(0.0, |d| d.as_secs_f64()),
            p95: m.p95,
            queued: stats.queued,
            running: stats.running,
            dead: stats.dead,
            unpublished: stats.outbox_unpublished,
            overdue: m.overdue,
            seeds: m.seeds,
            bytes: m.bytes,
            healthy: live.len() == 2 && live.iter().all(|w| self.healthy(w)),
        })
    }

    /// The first of ten consecutive samples after `from` within the steady limits.
    async fn settled(&self, from: DateTime<Utc>) -> Result<DateTime<Utc>, Error> {
        until(
            "ten samples in a row within the steady limits",
            WAIT,
            async || first_settled(&self.state.lock().unwrap().samples, from),
        )
        .await
    }

    /// When the attempt that `worker` lost was closed by the reaper.
    async fn reaped(&self, key: &str, worker: &str) -> Result<DateTime<Utc>, Error> {
        until(
            "the lost attempt is closed as lease_expired",
            WAIT,
            async || {
                self.attempts(key).await.ok()?.into_iter().find_map(|a| {
                    let lost =
                        a.worker_id == worker && a.outcome.as_deref() == Some("lease_expired");
                    lost.then_some(a.finished_at).flatten()
                })
            },
        )
        .await
    }

    async fn attempts(&self, key: &str) -> Result<Vec<AttemptRow>, Error> {
        let mut conn = self.pool.get().await?;
        Ok(diesel::sql_query(
            "SELECT a.task_id, a.attempt_no, a.lock_token, a.worker_id, a.started_at, \
             a.finished_at, a.outcome FROM queue_task_attempts a JOIN queue_tasks t \
             ON t.id = a.task_id WHERE t.task_key = $1 ORDER BY a.lock_token",
        )
        .bind::<Text, _>(key)
        .load(&mut conn)
        .await?)
    }

    async fn done(&self, key: &str) -> Result<(), Error> {
        let sql = format!(
            "SELECT count(*) AS n FROM queue_tasks WHERE task_key = '{key}' AND status = 'done'"
        );
        until(&format!("{key} is done"), WAIT, async || {
            (self.count(&sql).await.ok()? == 1).then_some(())
        })
        .await
    }

    async fn receipt(&self, op: &str, key: &str) -> Result<Receipt, Error> {
        until(&format!("a {op} receipt for {key}"), WAIT, async || {
            self.receiver.lock().unwrap().of(op, key).into_iter().next()
        })
        .await
    }

    /// Record a case once the queue is back within its steady limits.
    async fn close(
        &self,
        name: &'static str,
        interrupted: DateTime<Utc>,
        detected: DateTime<Utc>,
        restored: DateTime<Utc>,
    ) -> Result<(), Error> {
        let normal = self.settled(restored).await?;
        let (detect, recover) = (secs(interrupted, detected), secs(restored, normal));
        self.check(
            detect <= MAX_DETECT,
            format!("{name}: detected in {detect:.1} s"),
        );
        self.check(
            recover <= MAX_RECOVER,
            format!("{name}: steady {recover:.1} s after restoring"),
        );
        let case = Case {
            name,
            interrupted,
            detected,
            restored,
            normal,
        };
        self.state.lock().unwrap().cases.push(case);
        Ok(())
    }

    async fn lost_after_claim(self: &Arc<Self>) -> Result<(), Error> {
        let key = "case-claim";
        let args = Args {
            hold: true,
            ..Args::new(key, "live")
        };
        self.enqueue(args, EnqueueOptions::immediate()).await;
        let worker = self.receipt("claimed", key).await?.worker;
        let at = self.kill(&worker).await?;
        let reaped = self.reaped(key, &worker).await?;
        self.done(key).await?;
        self.spawn().await?;
        let restored = Utc::now();
        let effects = self.receiver.lock().unwrap().of("effect", key);
        let attempts = self.attempts(key).await?;
        self.check(
            effects.len() == 1
                && effects[0].worker != worker
                && effects[0].applied
                && outcomes(&attempts) == ["lease_expired", "done"],
            format!(
                "lost after claim: {:?}, one effect, by another worker",
                outcomes(&attempts)
            ),
        );
        self.close("lost after claim", at, reaped, restored).await
    }

    async fn lost_after_acceptance(self: &Arc<Self>) -> Result<(), Error> {
        let key = "case-accepted";
        self.receiver.lock().unwrap().unanswered.insert(key.into());
        self.enqueue(Args::new(key, "live"), EnqueueOptions::immediate())
            .await;
        let worker = self.receipt("effect", key).await?.worker;
        let at = self.kill(&worker).await?;
        let reaped = self.reaped(key, &worker).await?;
        self.done(key).await?;
        self.spawn().await?;
        let restored = Utc::now();
        let effects = self.receiver.lock().unwrap().of("effect", key);
        let applied: Vec<bool> = effects.iter().map(|r| r.applied).collect();
        let attempts = self.attempts(key).await?;
        self.check(
            applied == [true, false] && outcomes(&attempts) == ["lease_expired", "done"],
            format!("lost after acceptance: sent twice, applied {applied:?}"),
        );
        self.close("lost after acceptance", at, reaped, restored)
            .await
    }

    /// Beyond a killed worker, which cannot come back: one frozen past its lease does, and finds
    /// its tasks owned by the other.
    async fn frozen(self: &Arc<Self>) -> Result<(), Error> {
        let key = "case-frozen";
        let args = Args {
            hold: true,
            ..Args::new(key, "live")
        };
        self.enqueue(args, EnqueueOptions::immediate()).await;
        let worker = self.receipt("claimed", key).await?.worker;
        let pid = {
            let procs = self.procs.lock().await;
            procs
                .iter()
                .find(|p| p.id == worker)
                .ok_or("no such worker")?
                .pid()
        };
        let at = Utc::now();
        run("kill", &["-STOP", &pid]).await?;
        let reaped = self.reaped(key, &worker).await?;
        self.done(key).await?;
        run("kill", &["-CONT", &pid]).await?;
        let restored = Utc::now();
        self.works_again(&worker, restored).await?;
        let attempts = self.attempts(key).await?;
        self.check(
            outcomes(&attempts) == ["lease_expired", "done"] && attempts[1].worker_id != worker,
            format!(
                "frozen worker: {:?}, the second by the other worker",
                outcomes(&attempts)
            ),
        );
        self.close("frozen past its lease", at, reaped, restored)
            .await
    }

    /// `worker` completes a task it started after `from`.
    async fn works_again(&self, worker: &str, from: DateTime<Utc>) -> Result<(), Error> {
        let sql = format!(
            "SELECT count(*) AS n FROM queue_task_attempts WHERE worker_id = '{worker}' \
             AND outcome = 'done' AND started_at > '{}'",
            from.to_rfc3339()
        );
        until("the same worker finishes fresh work", WAIT, async || {
            (self.count(&sql).await.ok()? > 0).then_some(())
        })
        .await
    }

    async fn database_down(self: &Arc<Self>, container: &str) -> Result<(), Error> {
        let keys: Vec<String> = (0..4).map(|i| format!("case-outage-{i}")).collect();
        for key in &keys {
            let args = Args {
                work_ms: 5000,
                ..Args::new(key, "live")
            };
            self.enqueue(args, EnqueueOptions::immediate()).await;
        }
        for key in &keys {
            self.receipt("effect", key).await?;
        }
        let workers: Vec<String> = self.live.lock().unwrap().iter().cloned().collect();
        let at = Utc::now();
        let docker = async |verb| run("docker", &[verb, container]).await.map(drop);
        let detected = outage(docker, async {
            let mut detected = at;
            for w in &workers {
                let seen = until("every worker reports Degraded", WAIT, async || {
                    self.reported(w, "Degraded", at)
                });
                detected = detected.max(seen.await?);
            }
            sleep(OUTAGE.saturating_sub((Utc::now() - at).to_std()?)).await;
            Ok(detected)
        })
        .await?;
        until("the database answers", WAIT, async || {
            self.count("SELECT 1::int8 AS n").await.ok()
        })
        .await?;
        let restored = Utc::now();
        for key in &keys {
            self.done(key).await?;
        }
        for w in &workers {
            self.works_again(w, restored).await?;
        }
        let down = secs(at, restored);
        self.check(
            down > LEASE.as_secs_f64(),
            format!("database down for {down:.1} s"),
        );
        self.close("database down", at, detected, restored).await
    }

    async fn pool_exhausted(self: &Arc<Self>) -> Result<(), Error> {
        let at;
        let worker = {
            let mut procs = self.procs.lock().await;
            at = Utc::now();
            procs[0].stdin.write_all(b"hold\n").await?;
            procs[0].id.clone()
        };
        let detected = until("Degraded", WAIT, async || {
            self.reported(&worker, "Degraded", at)
        })
        .await?;
        let restored = Utc::now();
        self.procs.lock().await[0]
            .stdin
            .write_all(b"release\n")
            .await?;
        until("Healthy", WAIT, async || {
            self.reported(&worker, "Healthy", restored)
        })
        .await?;
        self.works_again(&worker, restored).await?;
        self.close("pool exhausted", at, detected, restored).await
    }

    async fn dead_task(self: &Arc<Self>) -> Result<(), Error> {
        let key = "case-dead";
        self.receiver.lock().unwrap().rejected.insert(key.into());
        let at = Utc::now();
        let options = EnqueueOptions::immediate().max_attempts(MaxAttempts::try_from(2)?);
        self.enqueue(Args::new(key, "live"), options).await;
        let detected = until("queue_stats counts a dead task", WAIT, async || {
            self.state
                .lock()
                .unwrap()
                .samples
                .iter()
                .find(|s| s.at > at && s.dead > 0)
                .map(|s| s.at)
        })
        .await?;
        let before = self.attempts(key).await?;
        let sent = self.receiver.lock().unwrap().of("effect", key).len();
        self.receiver.lock().unwrap().rejected.remove(key);
        let id = self.state.lock().unwrap().enqueued[key].id;
        let restored = Utc::now();
        let replayed = {
            let mut conn = self.pool.get().await?;
            let operator = "recovery-operator".try_into()?;
            replay(
                &mut conn,
                TaskId(id),
                &operator,
                &"receiver fixed".try_into()?,
            )
            .await?
        };
        let audited = self
            .count(&format!(
                "SELECT count(*) AS n FROM queue_admin_actions WHERE action = 'replay' \
                 AND task_id = {id} AND operator = 'recovery-operator' AND reason = 'receiver fixed'"
            ))
            .await?;
        self.done(key).await?;
        let effects = self.receiver.lock().unwrap().of("effect", key).len();
        self.check(
            outcomes(&before) == ["retry", "dead"]
                && sent == 0
                && replayed
                && audited == 1
                && effects == 1,
            format!(
                "dead task: {:?}, {sent} effects, {audited} audit row, then {effects} effect",
                outcomes(&before)
            ),
        );
        self.close("dead task", at, detected, restored).await
    }

    async fn reconcile(&self, started: DateTime<Utc>) -> Result<(), Error> {
        let mut conn = self.pool.get().await?;
        let tasks: Vec<TaskRow> = diesel::sql_query(
            "SELECT id, task_key, status, lock_token, created_at, completed_at FROM queue_tasks",
        )
        .load(&mut conn)
        .await?;
        let mut attempts: HashMap<i64, Vec<AttemptRow>> = HashMap::new();
        for a in diesel::sql_query(
            "SELECT task_id, attempt_no, lock_token, worker_id, started_at, finished_at, outcome \
             FROM queue_task_attempts ORDER BY task_id, lock_token",
        )
        .load::<AttemptRow>(&mut conn)
        .await?
        {
            attempts.entry(a.task_id).or_default().push(a);
        }
        let replays: HashMap<i64, i64> = diesel::sql_query(
            "SELECT task_id, count(*) AS n FROM queue_admin_actions \
             WHERE action = 'replay' GROUP BY task_id",
        )
        .load::<Replays>(&mut conn)
        .await?
        .into_iter()
        .map(|r| (r.task_id, r.n))
        .collect();
        let pending = self
            .count("SELECT count(*) AS n FROM queue_outbox_pending")
            .await?;
        let commands = self.count("SELECT count(*) AS n FROM queue_outbox").await?;

        let state = self.state.lock().unwrap();
        let enqueued: BTreeMap<&str, i64> = state
            .enqueued
            .iter()
            .map(|(k, e)| (k.as_str(), e.id))
            .collect();
        let stored: BTreeMap<&str, i64> =
            tasks.iter().map(|t| (t.task_key.as_str(), t.id)).collect();
        let retried = state.enqueued.values().filter(|e| e.errors > 0).count();
        let uncertain = state.enqueued.values().filter(|e| e.existed).count();
        let (same, confirmed) = (enqueued == stored, enqueued.len());
        drop(state);
        self.check(
            same,
            format!(
                "{} keys enqueued are the {} tasks stored, with the same ids ({retried} needed a \
                 retry, {uncertain} of them had committed)",
                confirmed,
                stored.len()
            ),
        );
        let open = tasks.iter().filter(|t| t.status != "done").count();
        self.check(open == 0, format!("{open} tasks not done"));

        // Every claim and every audited replay takes the next fencing token, so together they
        // account for all of a task's tokens.
        let (mut bad, mut stale, mut total) = (0, 0, 0);
        let mut outcome_counts: BTreeMap<String, usize> = BTreeMap::new();
        let mut known = HashSet::new();
        for t in &tasks {
            let list = attempts.get(&t.id).map_or(&[][..], Vec::as_slice);
            total += list.len();
            let tokens: Vec<i64> = list.iter().map(|a| a.lock_token).collect();
            let done: Vec<&AttemptRow> = list
                .iter()
                .filter(|a| a.outcome.as_deref() == Some("done"))
                .collect();
            if tokens.len() as i64 + replays.get(&t.id).unwrap_or(&0) != t.lock_token
                || tokens.last() != Some(&t.lock_token)
                || list.iter().any(|a| a.finished_at.is_none())
                || done.len() != 1
            {
                bad += 1;
            }
            // The completion belongs to the last owner, and no owner overlapped the next.
            let overlap = list
                .windows(2)
                .any(|w| w[0].finished_at > Some(w[1].started_at));
            if overlap || done.iter().any(|a| a.lock_token != t.lock_token) {
                stale += 1;
            }
            for a in list {
                *outcome_counts
                    .entry(a.outcome.clone().unwrap_or_default())
                    .or_default() += 1;
                known.insert((
                    t.task_key.clone(),
                    i64::from(a.attempt_no),
                    a.worker_id.clone(),
                ));
            }
        }
        self.check(
            bad == 0,
            format!("{total} attempts {outcome_counts:?}: {bad} tasks with one missing, open or not done once"),
        );
        self.check(stale == 0, format!("{stale} stale completions"));

        let receiver = self.receiver.lock().unwrap();
        let applied = |op: &str| -> HashSet<String> {
            receiver
                .applied
                .keys()
                .filter(|(o, _)| o == op)
                .map(|(_, k)| k.clone())
                .collect()
        };
        let of = |op: &'static str| receiver.receipts.iter().filter(move |r| r.op == op);
        let keys: HashSet<String> = tasks.iter().map(|t| t.task_key.clone()).collect();
        let effects = of("effect").count();
        self.check(
            applied("effect") == keys && of("effect").filter(|r| r.applied).count() == keys.len(),
            format!(
                "{effects} effects received, {} applied, one for each task",
                keys.len()
            ),
        );
        let unknown = of("effect")
            .filter(|r| !known.contains(&(r.key.clone(), r.attempt, r.worker.clone())))
            .count();
        self.check(
            unknown == 0,
            format!("{unknown} effects from an attempt with no row"),
        );
        let mut expected: HashSet<String> = tasks
            .iter()
            .map(|t| format!("{NAMESPACE}:{}", t.id))
            .collect();
        expected.extend((1..=SEED_PENDING).map(|i| format!("seed:{}", SEED_PUBLISHED + i)));
        let got = of("command").count();
        self.check(
            applied("command") == expected
                && of("command").filter(|r| r.applied).count() == expected.len(),
            format!(
                "{got} commands received, {} applied, one for each task and old pending row",
                expected.len()
            ),
        );
        let conflicts = receiver.receipts.iter().filter(|r| r.conflict).count();
        self.check(
            conflicts == 0,
            format!("{conflicts} repeated keys with another body"),
        );
        self.check(
            pending == 0,
            format!("{pending} commands pending, {commands} outbox rows kept"),
        );
        drop(receiver);
        self.steady(started, &tasks);
        Ok(())
    }

    /// The saved journals can be read line by line, and hold what was counted in memory.
    fn journals(&self) {
        let read = |file: &str| journal(&self.out.join(file));
        let saved = || -> Result<_, Error> {
            let mut enqueued: Vec<(String, i64)> = read("enqueued.jsonl")?
                .iter()
                .map(|e| {
                    let key = e["key"].as_str().unwrap_or_default();
                    (key.into(), e["id"].as_i64().unwrap_or_default())
                })
                .collect();
            enqueued.sort_unstable();
            let others = read("health.jsonl")?.len() + read("samples.jsonl")?.len();
            Ok((enqueued, read("receipts.jsonl")?.len(), others))
        };
        let state = self.state.lock().unwrap();
        let counted = state.enqueued.iter().map(|(k, e)| (k.clone(), e.id));
        let counted: BTreeMap<String, i64> = counted.collect();
        drop(state);
        let received = self.receiver.lock().unwrap().receipts.len();
        match saved() {
            Ok((enqueued, receipts, others)) => self.check(
                enqueued.iter().cloned().eq(counted) && receipts == received,
                format!(
                    "journals hold {} enqueues, {receipts} receipts and {others} samples and \
                     health changes",
                    enqueued.len()
                ),
            ),
            Err(e) => self.check(false, format!("journals: {e}")),
        }
    }

    /// The steady limits, outside each interruption and its recovery.
    fn steady(&self, started: DateTime<Utc>, tasks: &[TaskRow]) {
        let state = self.state.lock().unwrap();
        let mut windows = vec![];
        let mut from = started;
        for c in &state.cases {
            windows.push((from, c.interrupted));
            from = c.normal;
        }
        windows.push((from, Utc::now()));
        let gap = windows
            .iter()
            .map(|&(a, b)| {
                let inside = state.samples.iter().map(|s| s.at);
                let inside = inside.filter(|at| a <= *at && *at < b);
                longest_gap(std::iter::once(a).chain(inside).chain([b]))
            })
            .fold(0.0, f64::max);
        let steady = |at: DateTime<Utc>| windows.iter().any(|(a, b)| *a <= at && at < *b);
        let samples: Vec<&Sample> = state.samples.iter().filter(|s| steady(s.at)).collect();
        let due = samples.iter().map(|s| s.due_age).fold(0.0, f64::max);
        let latency = p95(tasks
            .iter()
            .filter(|t| steady(t.created_at))
            .filter_map(|t| Some(secs(t.created_at, t.completed_at?)))
            .collect());
        let bytes = state.samples.iter().map(|s| s.bytes).max().unwrap_or(0);
        let drained = state
            .samples
            .iter()
            .find(|s| s.seeds == 0)
            .map(|s| secs(started, s.at));
        let overdue = samples
            .iter()
            .filter(|s| s.seeds == 0)
            .map(|s| s.overdue)
            .max();
        let n = samples.len();
        drop(state);
        self.check(
            gap <= MAX_GAP,
            format!("steady samples at most {gap:.2} s apart"),
        );
        self.check(
            due < MAX_DUE_AGE,
            format!("steady oldest due age at most {due:.2} s ({n} samples)"),
        );
        self.check(
            latency < MAX_P95,
            format!("steady p95 enqueue to completion {latency:.3} s"),
        );
        self.check(
            drained.is_some_and(|s| s <= MAX_SEED_DRAIN),
            format!("{SEED_PUBLISHED} overdue rows drained in {drained:.0?} s; then at most {overdue:?} overdue"),
        );
        self.check(
            bytes < MAX_BYTES,
            format!("queue schema at most {} MiB", bytes >> 20),
        );
    }
}

/// Add `line` to the journal at `path`, in one write: several tasks append at once, and only a
/// single write keeps a record whole.
fn append(path: &Path, line: &impl Serialize) {
    let mut file = File::options()
        .create(true)
        .append(true)
        .open(path)
        .expect("journal");
    let line = format!("{}\n", json!(line));
    file.write_all(line.as_bytes()).expect("journal line");
}

/// The records of the journal at `path`: one JSON object on each line, and nothing else.
fn journal(path: &Path) -> Result<Vec<Value>, Error> {
    let text = std::fs::read_to_string(path)?;
    let parse = |(i, line): (usize, &str)| match serde_json::from_str(line) {
        Ok(v @ Value::Object(_)) => Ok(v),
        _ => Err(format!("{}:{}: not one JSON object", path.display(), i + 1).into()),
    };
    text.lines().enumerate().map(parse).collect()
}

fn outcomes(attempts: &[AttemptRow]) -> Vec<&str> {
    attempts
        .iter()
        .map(|a| a.outcome.as_deref().unwrap_or("open"))
        .collect()
}

async fn system_identifier(url: &str) -> Result<String, Error> {
    #[derive(QueryableByName)]
    struct Row {
        #[diesel(sql_type = Text)]
        id: String,
    }
    let mut conn = AsyncPgConnection::establish(url).await?;
    let row: Row =
        diesel::sql_query("SELECT system_identifier::text AS id FROM pg_control_system()")
            .get_result(&mut conn)
            .await?;
    Ok(row.id)
}

async fn set_up(url: &str) -> Result<(), Error> {
    let mut conn = AsyncPgConnection::establish(url).await?;
    // Fails on a second run: each run needs a fresh database.
    conn.batch_execute("CREATE SCHEMA task_queue").await?;
    let mut conn = AsyncPgConnection::establish(&app_url(url)).await?;
    let migrations = Path::new(env!("CARGO_MANIFEST_DIR")).join("../migrations");
    let mut dirs: Vec<PathBuf> = std::fs::read_dir(migrations)?
        .map(|d| Ok(d?.path()))
        .collect::<std::io::Result<_>>()?;
    dirs.sort();
    for dir in dirs {
        conn.batch_execute(&std::fs::read_to_string(dir.join("up.sql"))?)
            .await?;
    }
    let all = SEED_PUBLISHED + SEED_PENDING;
    conn.batch_execute(&format!(
        "WITH o AS (INSERT INTO queue_outbox (task_id, command_key, created_at) \
             SELECT -g, 'seed:' || g, now() - interval '1 hour' FROM generate_series(1, {all}) g \
             RETURNING id, task_id, command_key), \
         t AS (INSERT INTO queue_outbox_topics SELECT id, 'old' FROM o), \
         p AS (INSERT INTO queue_outbox_payloads SELECT id, \
             jsonb_build_object('key', command_key, 'pad', repeat('x', {PAYLOAD_BYTES})) FROM o) \
         INSERT INTO queue_outbox_pending SELECT id FROM o WHERE task_id < -{SEED_PUBLISHED}"
    ))
    .await?;
    Ok(())
}

async fn drive(url: &str) -> Result<(), Error> {
    if url.contains('?') {
        return Err("DATABASE_URL must not contain a query string".into());
    }
    let container = std::env::var("CONTAINER")?;
    let out = PathBuf::from(std::env::var("OUT")?);
    let steady = Duration::from_secs(
        std::env::var("STEADY_SECS")
            .ok()
            .map_or(Ok(180), |s| s.parse())?,
    );
    let control = run("docker", &["exec", &container, "pg_controldata"]).await?;
    same_server(&container, &control, &system_identifier(url).await?)?;
    std::fs::create_dir(&out)?;
    set_up(url).await?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let receiver = Arc::new(Mutex::new(Receiver {
        log: Some(File::create(out.join("receipts.jsonl"))?),
        ..Receiver::default()
    }));
    let d = Arc::new(Driver {
        out,
        url: url.into(),
        pool: pool(&app_url(url), 12),
        receiver: receiver.clone(),
        receiver_addr: listener.local_addr()?.to_string(),
        state: Mutex::default(),
        live: Mutex::default(),
        procs: tokio::sync::Mutex::default(),
    });
    tokio::spawn(receive(listener, receiver));

    let settings = json!({
        "commit": run("git", &["rev-parse", "HEAD"]).await?,
        "uncommitted": run("git", &["status", "--porcelain"]).await?,
        "host": run("uname", &["-srm"]).await?,
        "postgres": run("docker", &["exec", &container, "postgres", "--version"]).await?,
        "rate_per_s": RATE, "burst_per_s": BURST_RATE, "burst_s": BURST.as_secs(),
        "steady_s": steady.as_secs(), "handler_ms": HANDLER_MS, "payload_bytes": PAYLOAD_BYTES,
        "commands_per_task": 1, "workers": 2, "slots": SLOTS, "pool": WORKER_POOL,
        "lease_s": LEASE.as_secs(), "heartbeat_s": HEARTBEAT.as_secs(),
        "reaper_s": REAPER.as_secs(), "crash_retry_s": CRASH_DELAY.as_secs(),
        "published_retention_s": PUBLISHED.as_secs(), "retention_batch": RETENTION_BATCH,
        "seed_published": SEED_PUBLISHED, "seed_pending": SEED_PENDING, "withheld": WITHHELD,
        "outage_s": OUTAGE.as_secs(), "connection": app_url(""),
        "limits": {"due_age_s": MAX_DUE_AGE, "p95_s": MAX_P95, "seed_drain_s": MAX_SEED_DRAIN,
            "bytes": MAX_BYTES, "detect_s": MAX_DETECT, "recover_s": MAX_RECOVER,
            "sample_gap_s": MAX_GAP},
    });
    println!("{settings:#}");
    d.append("settings.jsonl", &settings);

    d.spawn().await?;
    d.spawn().await?;
    let started = Utc::now();

    let sampler = d.clone();
    tokio::spawn(async move {
        let mut tick = interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            match sampler.sample().await {
                Ok(s) => {
                    sampler.append("samples.jsonl", &s);
                    sampler.state.lock().unwrap().samples.push(s);
                }
                Err(e) => sampler.append(
                    "samples.jsonl",
                    &json!({"at": Utc::now(), "error": e.to_string()}),
                ),
            }
        }
    });
    let relay = d.clone();
    tokio::spawn(async move {
        loop {
            if !matches!(relay.relay("live", true).await, Ok(1..)) {
                sleep(Duration::from_millis(200)).await;
            }
        }
    });
    // Open loop: a stalled enqueue does not slow the arrivals behind it.
    let (intake, rate) = (CancellationToken::new(), Arc::new(Mutex::new(RATE)));
    let producer = tokio::spawn({
        let (d, stop, rate) = (d.clone(), intake.clone(), rate.clone());
        async move {
            let mut sent = JoinSet::new();
            let mut due = tokio::time::Instant::now();
            for n in 0.. {
                let gap = Duration::from_secs(1) / u32::try_from(*rate.lock().unwrap()).unwrap();
                due += gap;
                if stop
                    .run_until_cancelled(tokio::time::sleep_until(due))
                    .await
                    .is_none()
                {
                    break;
                }
                let topic = if (200..200 + WITHHELD).contains(&n) {
                    "withheld"
                } else {
                    "live"
                };
                let (d, args) = (d.clone(), Args::new(&format!("task-{n:06}"), topic));
                sent.spawn(async move { d.enqueue(args, EnqueueOptions::immediate()).await });
            }
            while let Some(done) = sent.join_next().await {
                done.expect("producer");
            }
        }
    });

    // The receiver applies the withheld commands now, but their acknowledgement never arrives.
    let written = "SELECT count(*) AS n FROM queue_outbox_pending q \
                   JOIN queue_outbox_topics t USING (outbox_id) WHERE t.topic = 'withheld'";
    until("the withheld commands are written", WAIT, async || {
        (d.count(written).await.ok()? == WITHHELD as i64).then_some(())
    })
    .await?;
    d.relay("withheld", false).await?;
    sleep(steady / 2).await;
    *rate.lock().unwrap() = BURST_RATE;
    sleep(BURST).await;
    *rate.lock().unwrap() = RATE;
    sleep(steady / 2).await;

    d.lost_after_claim().await?;
    sleep(steady).await;
    d.lost_after_acceptance().await?;
    sleep(steady).await;
    d.frozen().await?;
    sleep(steady).await;
    d.database_down(&container).await?;
    sleep(steady).await;
    d.pool_exhausted().await?;
    sleep(steady).await;
    d.dead_task().await?;
    sleep(steady).await;

    intake.cancel();
    producer.await?;
    until(
        "every task is finished and every live command published",
        WAIT,
        async || {
            let s = d.sample().await.ok()?;
            (s.queued + s.running == 0 && s.unpublished == SEED_PENDING + WITHHELD as i64)
                .then_some(())
        },
    )
    .await?;
    let unsent = SEED_PENDING + WITHHELD as i64;
    d.check(
        true,
        format!("{unsent} unacknowledged commands survived every retention pass"),
    );
    until(
        "retention removes every published command",
        WAIT,
        async || {
            (d.count("SELECT count(*) AS n FROM queue_outbox")
                .await
                .ok()?
                == unsent)
                .then_some(())
        },
    )
    .await?;
    d.check(true, "retention removed every other outbox row");
    d.relay("old", true).await?;
    d.relay("withheld", true).await?;

    let procs = std::mem::take(&mut *d.procs.lock().await);
    for mut p in procs {
        run("kill", &["-TERM", &p.pid()]).await?;
        let status = timeout(Duration::from_secs(40), p.child.wait()).await??;
        d.check(
            status.success(),
            format!("worker {} drained: {status}", p.id),
        );
    }
    d.reconcile(started).await?;
    d.journals();

    let state = d.state.lock().unwrap();
    let failed = state.checks.iter().filter(|(ok, _)| !ok).count();
    let results = json!({"started": started, "ended": Utc::now(), "failed": failed,
        "cases": state.cases, "checks": state.checks});
    std::fs::write(d.out.join("results.json"), format!("{results:#}\n"))?;
    println!(
        "{failed} of {} checks failed; evidence in {}",
        state.checks.len(),
        d.out.display()
    );
    std::process::exit(i32::from(failed > 0));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(seconds: f64) -> DateTime<Utc> {
        DateTime::UNIX_EPOCH + Duration::from_secs_f64(seconds)
    }

    fn healthy(seconds: f64) -> Sample {
        Sample {
            at: at(seconds),
            due_age: 0.0,
            p95: 0.0,
            queued: 0,
            running: 0,
            dead: 0,
            unpublished: 0,
            overdue: 0,
            seeds: 0,
            bytes: 0,
            healthy: true,
        }
    }

    /// One healthy sample at each of `seconds`; a failed poll leaves none.
    fn settled(seconds: impl IntoIterator<Item = f64>) -> Option<f64> {
        let samples: Vec<Sample> = seconds.into_iter().map(healthy).collect();
        first_settled(&samples, at(0.0)).map(|found| secs(at(0.0), found))
    }

    #[test]
    fn ten_samples_in_a_row_are_dated_to_the_first() {
        assert_eq!(settled((1..10).map(f64::from)), None);
        assert_eq!(settled((1..11).map(f64::from)), Some(1.0));
    }

    #[test]
    fn an_unhealthy_sample_starts_the_count_again() {
        let mut samples: Vec<Sample> = (1..13).map(|s| healthy(f64::from(s))).collect();
        samples[1].healthy = false;
        assert_eq!(first_settled(&samples, at(0.0)), Some(at(3.0)));
    }

    #[test]
    fn a_failed_poll_starts_the_count_again() {
        // Polled at 1, failed at 2, then nine more: not ten in a row.
        let polled = |last| std::iter::once(1.0).chain((3..last).map(f64::from));
        assert_eq!(settled(polled(12)), None);
        assert_eq!(settled(polled(13)), Some(3.0));
    }

    #[test]
    fn a_stalled_sampler_cannot_hide_an_outage() {
        // The review's timeline: one good sample, then none until 131.94 s.
        let found = settled(std::iter::once(0.95).chain((0..10).map(|i| 131.94 + f64::from(i))));
        assert_eq!(found, Some(131.94));
        assert!(found.unwrap() > MAX_RECOVER);
    }

    /// Many tasks write one journal at once. No record may be joined to another or cut by one,
    /// however long it is.
    #[test]
    fn concurrent_journal_writers_keep_one_record_to_a_line() {
        let path = std::env::temp_dir().join(format!("recovery-{}.jsonl", std::process::id()));
        let _ = std::fs::remove_file(&path);
        std::thread::scope(|s| {
            for writer in 0..8 {
                let path = &path;
                s.spawn(move || {
                    for i in 0..500 {
                        let pad = "x".repeat(i);
                        append(path, &json!({"key": writer * 500 + i, "pad": pad}));
                    }
                });
            }
        });
        let records = journal(&path);
        std::fs::remove_file(&path).unwrap();
        let mut keys: Vec<u64> = records
            .unwrap()
            .iter()
            .map(|r| r["key"].as_u64().unwrap())
            .collect();
        keys.sort_unstable();
        assert!(keys.into_iter().eq(0..4000));
    }

    #[test]
    fn a_journal_with_a_joined_split_or_empty_line_is_refused() {
        let path = std::env::temp_dir().join(format!("damaged-{}.jsonl", std::process::id()));
        let read = |text: &str| {
            std::fs::write(&path, text).unwrap();
            journal(&path).map(|records| records.len()).ok()
        };
        assert_eq!(read("{\"a\":1}\n{\"a\":2}\n"), Some(2));
        for damaged in [
            "{\"a\":1}{\"a\":2}\n\n",
            "{\"a\":1}\n\n",
            "{\"a\"\n:1}\n",
            "1\n",
        ] {
            assert_eq!(read(damaged), None, "{damaged}");
        }
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn another_server_s_container_is_refused() {
        let control = "pg_control version number:            1800\n\
                       Database system identifier:           7712435711623655465\n";
        assert!(same_server("c", control, "7712435711623655465").is_ok());
        assert!(same_server("c", control, "7712435711623655466").is_err());
        assert!(same_server("c", "", "7712435711623655465").is_err());
    }

    #[tokio::test]
    async fn a_failed_detection_still_restarts_the_server() {
        let verbs = Mutex::new(vec![]);
        let server = async |verb| {
            verbs.lock().unwrap().push(verb);
            Ok(())
        };
        let seen = outage(server, async { Err::<(), Error>("never detected".into()) }).await;
        assert!(seen.is_err());
        assert_eq!(*verbs.lock().unwrap(), ["kill", "start"]);
    }
}
