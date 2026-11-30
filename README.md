# pg_task_scheduler

`pg_task_scheduler` is an embeddable PostgreSQL task queue for Rust applications
using Diesel, `diesel-async`, and Tokio. PostgreSQL is the system of record for
task state, scheduling, retries, ownership, and completion. Immediate tasks,
scheduled tasks, and retries all use the same `due_at` mechanism.

**Status: early alpha.** The API and the database schema may change between 0.x
releases.

Requires PostgreSQL 14 or later, Rust 1.88 or later, Tokio, Diesel 2.3 and
`diesel-async` 0.9. The migrations require a UTF8 database, and fail at once in
any other encoding.

Try it locally with the example app: `docker compose up` in
[example-app/](https://github.com/StaringSkyward/pg_task_scheduler/tree/main/example-app) starts a demo with a web page, two
workers and the admin UI.

## Install

1. Add the direct dependencies. `deadpool` is the default pool. For `bb8` or `mobc`, set
   `default-features = false, features = ["bb8"]` (or `"mobc"`) on
   `pg_task_scheduler` and use the same feature on `diesel-async`:

   ```toml
   [dependencies]
   pg_task_scheduler = "0.1"
   diesel = { version = "2.3", features = ["postgres_backend"] }
   diesel-async = { version = "0.9", features = ["postgres", "deadpool"] }
   tokio = { version = "1", features = ["rt-multi-thread", "macros", "time"] }
   serde = { version = "1", features = ["derive"] }
   uuid = { version = "1", features = ["serde"] }
   ```

2. Apply the packaged `migrations/` in order (see [Database Schema](#database-schema))
   to the schema your pool's `search_path` uses.
3. Run connections at `READ COMMITTED` (see [Enqueue](#enqueue)).
4. Size the pool as described in [Sizing workers](#sizing-workers).

## Guarantees

- **Idempotent enqueue:** each producer-supplied `task_key` maps to exactly one
  logical task while its row is kept (30 days by default). A retried enqueue returns the
  existing task when the task name is the same and the stored arguments, decoded as
  `T::Args`, equal the new ones by `PartialEq` (equal `HashSet`s match in any
  order). Anything else, including a stored payload that does not decode, is
  rejected as an idempotency conflict. Typed producers reject arguments that JSON cannot
  preserve: they must decode back equal.
- **Atomic enqueue with domain state:** enqueue on the caller's connection, and
  the task commits or rolls back with the caller's own writes.
- **One valid owner per attempt:** ownership is the task id, `locked_by`, a
  monotonically increasing `lock_token`, and an unexpired `locked_until`. Every
  worker transition checks all four.
- **Hard leases:** a transition checks the lease when it runs, before it locks
  the row and again after. Once `locked_until` has passed, the old worker can no
  longer heartbeat, complete, retry, or fail the task, even if the reaper has
  not run: an expired lease is `LostOwnership` before any lock, and a lock wait
  that crosses expiry ends in a lock or statement timeout.
- **Exactly-once PostgreSQL-contained effects:** business writes and the `done`
  transition can share one transaction.
- **At-least-once external effects:** a worker can perform a remote effect and
  crash before recording completion, and the retry performs it again. A
  non-idempotent effect needs deduplication on the receiving side, keyed to the
  logical effect (for example by `task_key`). Fencing by `lock_token` does not
  replace it: it only rejects a stale write from an earlier owner, and a retry
  carries a newer token, so it passes the fence. Tokens are ordered per task
  row, and a `task_key` can be reused after retention, so scope a remote fence
  to the task id.
- **Best-effort priority:** `FOR UPDATE SKIP LOCKED` can skip a locked
  high-priority task and run a lower one. Priority applies within a queue; use
  queues to isolate work that must not starve.

See [Concurrency Model](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/Concurrency.md) for races, fencing, and
scaling, and [Scheduler Design](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/SchedulerDesign.md) for the data model
and state machine. The optional admin UI is the separate
[`pg_task_scheduler_admin`](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/admin/README.md) crate, available on GitHub
(see [Admin UI](#admin-ui));
[Admin UI decisions](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/AdminUI.md) records what it, cancel, pause and the
worker registry do, and why.

## Database Schema

The crate ships forward-only SQL. It does not install schema automatically.
Include it in the host application's migrations before starting workers. The
files are in the published crate, and in the repository's
[`migrations/`](https://github.com/StaringSkyward/pg_task_scheduler/tree/v0.1.0/migrations) directory at the tag matching your
version:

| File | Contents |
| --- | --- |
| `migrations/0001_create_queue_tables/up.sql` | the UTF8 check; `queue_is_identifier`, the identifier rule that every identifier column's CHECK calls; `queue_tasks` (with the `cancelled` status), `queue_task_attempts`, `queue_outbox` |
| `migrations/0002_create_schedule_tables/up.sql` | `scheduler_jobs`, `scheduler_job_cursors` and `scheduler_job_pauses` (only with the `cron` feature) |
| `migrations/0003_admin/up.sql` | `queue_admin_actions` and `queue_admin_action_tasks` (the tasks each replay or cancel changed); `queue_pauses`; `queue_workers`, `queue_worker_queues`, `queue_worker_task_names`; partial indexes on dead/cancelled tasks (none on `queue_task_attempts`, so closing an attempt can stay a HOT update) |

Every user needs `0003`, whether or not they run the admin UI: cancel, pause and
the worker registry are part of the core crate and always on.

Roles that write the queue tables need EXECUTE on `queue_is_identifier(text)`,
which PUBLIC has by default.

For a Diesel host, run this from the host crate's root after adding the dependency.
It locates the packaged source with Cargo, and copies `0001` and `0003` (required by
the core crate) into ordered host migrations. Uncomment the `0002` lines when using
`cron`. The database and schema in `DATABASE_URL` must already exist; its
`search_path` selects the schema for both Diesel's migration table and the queue.

```sh
set -eu
manifest_path=$(cargo metadata --format-version 1 |
  python3 -c 'import json, sys; metadata = json.load(sys.stdin); print(next(package["manifest_path"] for package in metadata["packages"] if package["name"] == "pg_task_scheduler"))')
crate_dir=$(CDPATH= cd -- "$(dirname -- "$manifest_path")" && pwd)
stamp=$(date -u +%Y%m%d%H%M%S)
mkdir -p "migrations/${stamp}_pg_task_scheduler_queue"
cp "$crate_dir/migrations/0001_create_queue_tables/up.sql" \
  "migrations/${stamp}_pg_task_scheduler_queue/up.sql"
# With the `cron` feature, uncomment these two lines:
# mkdir -p "migrations/$((stamp + 1))_pg_task_scheduler_schedule"
# cp "$crate_dir/migrations/0002_create_schedule_tables/up.sql" "migrations/$((stamp + 1))_pg_task_scheduler_schedule/up.sql"
mkdir -p "migrations/$((stamp + 2))_pg_task_scheduler_admin"
cp "$crate_dir/migrations/0003_admin/up.sql" \
  "migrations/$((stamp + 2))_pg_task_scheduler_admin/up.sql"
export DATABASE_URL='postgres://user:password@localhost/app?options=-c%20search_path%3Dapp'
diesel migration run
```

## Enqueue

Define a task once so producers and handlers share the name and payload type:

```rust,no_run
use pg_task_scheduler::{EnqueueOptions, Task, TaskKey, enqueue};

struct SendEmail;

impl Task for SendEmail {
    const NAME: &'static str = "send-email";
    type Args = SendEmailArgs;
}

#[derive(PartialEq, serde::Serialize, serde::Deserialize)]
struct SendEmailArgs {
    user_id: uuid::Uuid,
}

# pub async fn example(conn: &mut diesel_async::AsyncPgConnection, user_id: uuid::Uuid) -> Result<(), Box<dyn std::error::Error>> {
// A retry of the same logical request MUST reuse the same key.
let key = TaskKey::try_from(format!("user:{user_id}:welcome-email"))?;
let task = enqueue::<SendEmail>(conn, key, SendEmailArgs { user_id }, EnqueueOptions::immediate()).await?;
if !task.inserted {
    // A duplicate request: `task` describes the existing logical task.
}
# Ok(())
# }
```

`EnqueueOptions::at(timestamp)` schedules the task for later. `.priority(..)`
(higher runs first) and `.max_attempts(..)` (default 3) tune it. A task goes to
`Task::QUEUE` (default `"default"`) unless `.queue(QueueName)` overrides it. The
queue is not part of idempotency equality: re-enqueueing a key with another queue
returns the existing task. When the
connection is inside a transaction, the task and its `queue_available`
notification commit with the caller's data. Run producers at `READ COMMITTED`.
Every direct store caller needs `READ COMMITTED`: the transitions' recheck after
a lock wait, `ensure_job`'s recreate-on-delete and claim rely on it, and under
`REPEATABLE READ` they fail with a `40001` serialization error rather than their
documented outcome. The materializer enforces it itself.

**Arguments:** `Task::Args` must be `PartialEq`. A typed producer stores
arguments only if they decode back equal to the caller's value, both from the
JSON it sends and from what PostgreSQL stores, and writes nothing if not.
JSON cannot represent every value: `Some(f64::INFINITY)` is written as `null`
and decodes as `None`, so it is `SchedulerError::PayloadNotPreserved`. So is
an `f64` of `1e18` when the type decodes the integer JSONB normalizes it to
(`1000000000000000000`) as a different value, such as an untagged enum picking
another variant. A plain `f64` field is accepted, because the integer decodes
back as an equal `f64`.
Arguments the worker cannot parse back or decode as `T::Args` at all (nested
deeper than 128, or a bare `f64` NaN) are `SchedulerError::Serde`. With
`Args = serde_json::Value`, any `f64` of magnitude 1e16 or more in the 64-bit
integer range, such as `json!({"x": 1e18})`, is rejected: `serde_json` writes
it in exponent form, and the handler would receive an integer. This check costs
one extra round trip per `enqueue`.

**Idempotency horizon:** a `task_key` stays reserved while its row exists, which
is `Retention::done` after completion for done tasks and `Retention::dead` for
dead and cancelled ones (30 days by default). Producers must not reuse a key
within that time for a different logical task.

## Changing a task's arguments

To change a task's argument type, give the new type a new versioned name
(`charge.v2`) rather than editing `charge.v1`'s. Roll it out in this order:

1. Deploy workers that register both the `charge.v1` and `charge.v2` handlers.
2. Switch producers to `charge.v2`, once every worker has the new handler.
3. Retire the `charge.v1` handler once no `charge.v1` task is queued or
   running, and none that is retained will be replayed.

In step 2, also update or recreate any recurring schedule that names the old
task.

The stored row carries only the task name, so one name must keep one codec. A
Serde default on the old name would run old rows with a new meaning.

## Worker

```rust,no_run
use std::time::Duration;
use pg_task_scheduler::{CancellationToken, Scheduler, TaskError};
# use pg_task_scheduler::Task;
# struct SendEmail;
# impl Task for SendEmail { const NAME: &'static str = "send-email"; type Args = SendEmailArgs; }
# #[derive(PartialEq, serde::Serialize, serde::Deserialize)]
# struct SendEmailArgs { user_id: uuid::Uuid }
# async fn deliver(_idempotency_key: &str, _args: SendEmailArgs) -> Result<(), std::io::Error> { Ok(()) }
# pub async fn example(pool: diesel_async::pooled_connection::deadpool::Pool<diesel_async::AsyncPgConnection>) -> Result<(), Box<dyn std::error::Error>> {
let scheduler = Scheduler::builder(pool)
    .lease_duration(Duration::from_secs(60))
    .heartbeat_interval(Duration::from_secs(20))
    .register_task::<SendEmail, _, _>(|ctx, args| async move {
        // task_key is stable across retries: use it as the remote idempotency key.
        deliver(ctx.task_key.as_str(), args)
            .await
            .map_err(TaskError::retry)
    })?
    .build()?;

scheduler.run_until_shutdown(CancellationToken::new()).await;
# Ok(())
# }
```

Each scheduler generates a unique UUID `worker_id` at startup. It claims due
tasks for its registered names, heartbeats every `heartbeat_interval`, and
completes or fails each task with ownership-guarded statements. If a heartbeat
proves ownership was lost (the lease expired, or an operator cancelled the
task), it drops the handler future and then cancels `ctx.cancellation`. The
handler itself never sees that token fire; only work it spawned with a clone of
the token does, and that work must stop issuing new non-idempotent side
effects.

One more builder setting bounds every background database wait:

- `.stall_timeout(d)` is the longest one background database wait may take
  before it counts as failed: a pool acquire, or a lock wait, statement or idle
  gap in one of the runtime's transactions (default 30 s; `build()` rejects
  anything under 1 µs or over 5 years). A pool acquire that exceeds it fails
  with "timed out waiting for a connection".

Handlers classify every failure:

- `TaskError::retry(..)` requeues with exponential backoff and jitter until
  `max_attempts` is exhausted, then marks the task `dead`.
- `TaskError::permanent(..)` marks the task `dead` immediately.
- `TaskError::interrupted()` is for a handler that stopped early because
  shutdown began. During shutdown the task is released without counting the
  attempt. Outside shutdown it is retried like `TaskError::retry(..)`.

`retry`, `permanent` and `interrupted` are the only ways to return an error.
There is no conversion from other error types, so `?` needs one of them:
`.map_err(TaskError::retry)?` or `.map_err(TaskError::permanent)?`. Both take a
`String`, a `&str` or any error, and keep it as the cause.

### Queues

Every task belongs to one queue. A worker serves the queues configured with
`.queue(name, limit)`, each with its own limit on running handlers:

```rust,no_run
use std::num::NonZeroUsize;
use pg_task_scheduler::{Scheduler, Task};
# struct SendEmail;
# impl Task for SendEmail { const NAME: &'static str = "send-email"; type Args = serde_json::Value; }

struct RebuildReport;

impl Task for RebuildReport {
    const NAME: &'static str = "rebuild-report";
    const QUEUE: &'static str = "bulk";
    type Args = serde_json::Value;
}

# async fn example(pool: diesel_async::pooled_connection::deadpool::Pool<diesel_async::AsyncPgConnection>) -> Result<(), Box<dyn std::error::Error>> {
let scheduler = Scheduler::builder(pool)
    .queue("default", NonZeroUsize::new(16).unwrap())?
    .queue("bulk", NonZeroUsize::new(4).unwrap())?
    .register_task::<SendEmail, _, _>(|_ctx, _args| async { Ok(()) })?
    .register_task::<RebuildReport, _, _>(|_ctx, _args| async { Ok(()) })?
    .build()?;
# let _ = scheduler;
# Ok(())
# }
```

- **Routing:** a task goes to `Task::QUEUE` (default `"default"`).
  `EnqueueOptions::queue(..)` overrides it for one enqueue.
- **Priority** orders tasks only within a queue. A queue full of high-priority
  tasks cannot take another queue's handler slots.
- **Limits** apply per scheduler instance: three instances serving `bulk` at 4
  run up to 12 `bulk` handlers. Each claim takes up to `claim_batch_size` tasks
  from one queue.
- **Defaults:** with no `.queue(..)` call, a worker serves `default` with a
  limit of 16. Configuring any queue replaces that implicit default, so add
  `.queue("default", n)` to keep serving it. Configuring a queue again replaces
  its limit.
- **Unserved queues:** a queue that no running worker serves never runs; its
  tasks stay `queued`. `store::queue_stats` reports depth by queue.

### Shutdown

When the token passed to `run_until_shutdown` fires, the worker stops claiming
and cancels every running handler's `ctx.cancellation`. It then waits up to
`shutdown_timeout` for the handlers to finish.

A handler that stops early returns `TaskError::interrupted()`. The task goes back
to `queued`, due at once, and the attempt is not counted. Handlers still running
at the timeout are dropped and their tasks released the same way, for up to 5 s
more. A task whose release fails (for example, the database is unreachable)
stays `running` until the reaper recovers it after the lease, and that attempt
counts.

Releases do not count attempts and have no limit, so `max_attempts` does not
bound a task that hangs (for example, stuck on a remote call with no timeout):
it is released and reclaimed at every deploy and never reaches `dead`. Put
timeouts on a handler's own awaits.

With the `cron` feature, shutdown can also cut off a materializer transaction,
which holds its schedule row lock. The pool discards that connection, which
ends the session and releases the lock. The transaction also sets
`idle_in_transaction_session_timeout` to at most `stall_timeout` (default 30 s),
so the server ends it after that long idle if the connection survives; a
stricter non-zero host value is preserved.

```rust,no_run
use std::time::Duration;
use pg_task_scheduler::TaskError;
# use pg_task_scheduler::TaskContext;
# async fn work(_args: &serde_json::Value) -> Result<(), TaskError> { Ok(()) }
# async fn handler(ctx: TaskContext, args: serde_json::Value) -> Result<(), TaskError> {
tokio::select! {
    _ = ctx.cancellation.cancelled() => Err(TaskError::interrupted()),
    done = tokio::time::timeout(Duration::from_secs(300), work(&args)) => match done {
        Ok(result) => result,
        Err(_elapsed) => Err(TaskError::retry("work timed out")),
    },
}
# }
```

Set the orchestrator's grace period (for example Kubernetes
`terminationGracePeriodSeconds`) above `shutdown_timeout + 6 s`: up to 5 s of
releases, then up to 0.5 s to delete the worker's registry row. A released task
starts again from the beginning, so make long tasks resumable: keep their
progress keyed by `task_key`.

### Worker registry

Each worker keeps a row in `queue_workers`, for display only: claims, ownership
and health never read it. The row holds its label, status (`starting`,
`healthy`, `degraded` or `stopping`) and last error; its task names and, per
queue, the limit, handlers in use, and when one of its dispatches there last
ended are rows of `queue_worker_task_names` and `queue_worker_queues`. Whether
each queue is paused is read from `queue_pauses` when the workers are listed.
The worker writes these rows at start and every `registry_interval`, in one
transaction, marks its row `stopping` when shutdown begins, and deletes it once
the drain ends. Each shutdown write is bounded by 0.5 s, so a stalled
database adds at most 1 s to shutdown. `store::workers` lists the rows, live
workers first. A row not written for 3 × `registry_interval` reads as `lost`
(for example, the process was killed), and each periodic write also deletes
rows not written for 24 h. A failed registry write is logged and counted in
`pg_task_scheduler_registry_failures_total`; it never affects claiming or
health.

- `.label("eu-1")` names the worker in the registry. It defaults to the
  `HOSTNAME` environment variable when that is set and non-empty, and otherwise
  the worker id is shown.
- `.registry_interval(d)` sets how often the row is written (default 15 s;
  `build()` rejects anything under 1 µs or over 5 years).

Since the row is a periodic snapshot, it lags: a new worker reads `starting`
until its second write, a draining worker's row is not refreshed after its
`stopping` write (a drain longer than 3 × `registry_interval` reads as lost),
and a write cut off at shutdown can land after the delete and re-create the row
until it reads as lost and is pruned. See
[Admin UI decisions](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/AdminUI.md#6-worker-registry).

### PostgreSQL-contained work

When a task's whole effect is database writes, do the writes and the completion
in one transaction. Either both commit or neither does:

```rust,no_run
use diesel_async::{AsyncConnection, RunQueryDsl};
use pg_task_scheduler::{SchedulerError, TaskContext, TaskError, store};

async fn ship_order(
    pool: diesel_async::pooled_connection::deadpool::Pool<diesel_async::AsyncPgConnection>,
    ctx: TaskContext,
    order_id: i64,
) -> Result<(), TaskError> {
    let mut conn = pool.get().await.map_err(TaskError::retry)?;
    conn.transaction::<_, SchedulerError, _>(async |c| {
        // Lock and validate ownership first; the reaper skips a locked row.
        store::lock_owned(c, &ctx.lease).await?;
        diesel::sql_query("UPDATE orders SET shipped = true WHERE id = $1")
            .bind::<diesel::sql_types::BigInt, _>(order_id)
            .execute(c)
            .await?;
        // Zero rows (lease lost or expired) is an error, so the transaction rolls back.
        store::complete(c, &ctx.lease).await
    })
    .await
    .map_err(TaskError::retry)
}
```

In the runtime, the whole transaction, including its commit, must finish within
the lease: a handler holding the row lock (`lock_owned`) makes every heartbeat
wait on it, so the lease cannot be extended meanwhile, and the worker drops a
handler whose lease deadline passes, abandoning its transaction. A direct store
caller that commits after `locked_until` still holds exclusive ownership, because
the row lock keeps the reaper and every other worker away; it does not roll back,
provided no statement, lock wait or idle gap in its transaction outlasted the lease
left when it last called a transition. Past that the server cancels the statement or
ends the session, and the transaction rolls back.

`lock_owned` refuses to run outside a diesel-async transaction (it returns
`SchedulerError::Config`). Every transition (`lock_owned`, `complete`, the heartbeat
and the rest) bounds the rest of its transaction before it locks the row:
`lock_timeout`, `statement_timeout` and `idle_in_transaction_session_timeout` become
the lease left (a stricter non-zero setting of the host is kept). Each statement and
each idle gap is therefore limited by the lease left at the call, so the server ends
the session of a handler dropped mid-transaction within that much time after its last
statement, and of a transition dropped mid-flight, even while it waits for a lock,
within two to three times that. Either releases the row. Don't cancel a transition
mid-flight (`select!`, `timeout`) in code of your own; spawn it, as the worker does.

### Transactional outbox

To emit a command for later delivery, complete with
`store::complete_with_outbox`. The outbox row is inserted only if the
ownership-guarded completion succeeds:

```rust,no_run
# use pg_task_scheduler::{CommandKey, EffectName, OutboxCommand, OutboxWrite, SchedulerError, TaskContext, Topic, store};
# async fn example(conn: &mut diesel_async::AsyncPgConnection, ctx: &TaskContext) -> Result<(), SchedulerError> {
let command = OutboxCommand {
    effect_name: EffectName::try_from("order-shipped")?,
    // Any unambiguous, stable encoding of (task_key, effect_name), at most 2048 bytes;
    // hash it (for example a hex SHA-256) if very long keys could exceed that.
    command_key: CommandKey::try_from(serde_json::to_string(&(ctx.task_key.as_str(), "order-shipped"))?)?,
    topic: Topic::try_from("orders")?,
    payload: serde_json::json!({ "order": 12345 }),
};
match store::complete_with_outbox(conn, &ctx.lease, &command).await? {
    OutboxWrite::Inserted => {}        // a new outbox row was written
    OutboxWrite::AlreadyPresent => {}  // an earlier attempt wrote the same command
}
# Ok(())
# }
```

If the task already has a row for the same `effect_name` but with a different
command key, topic or payload, `complete_with_outbox` returns
`SchedulerError::OutboxConflict` and the completion rolls back. A retry cannot
fix it, so classify it with `TaskError::permanent`.

Publishing `queue_outbox` rows is the application's job. Completion also inserts
a `queue_outbox_pending` row. In one transaction, poll and lock pending commands:

```sql
SELECT o.id, o.command_key, o.topic, o.payload FROM queue_outbox_pending p JOIN queue_outbox o ON o.id = p.outbox_id ORDER BY p.outbox_id LIMIT $1 FOR UPDATE OF p SKIP LOCKED
```

Deliver them, then publish by deleting their pending rows before committing:

```sql
DELETE FROM queue_outbox_pending WHERE outbox_id = ANY($1)
```

A crash before that commit leaves the commands pending, so delivery is at least
once and receivers must deduplicate by `command_key`. Publication time is not
recorded. Once published, a row is kept for `Retention::outbox_published` after
its creation; pending rows are never deleted by retention.

## Running Queues

Advice for choosing queues, sizing workers and deploying. The API is in
[Queues](#queues) and [Shutdown](#shutdown).

### Organising tasks into queues

- Split queues by how long their work may wait and by what it uses, not by
  priority level. Priority orders tasks within a queue; queues give capacity
  that other work cannot take. For example:
  - `default`: user-facing work that should start within seconds;
  - `bulk`: exports and backfills;
  - a queue per slow or rate-limited external dependency, so its slow handlers
    or retry storms cannot fill every slot.
- Put tasks that run longer than `shutdown_timeout` in their own queue, so a
  separate deployment with a longer grace period can serve them.
- Keep to a handful of queues. Each one adds a claim statement per worker loop
  and splits capacity.
- Set the queue on the task type (`Task::QUEUE`). Use `EnqueueOptions::queue`
  only to route a single call, such as a backfill of a task type that normally
  runs live. Cron schedules built with `CreateJob::for_task` take `Task::QUEUE`;
  `CreateJob::queue` overrides it.
- Queue names should be short, lowercase and stable, and describe the kind of
  work rather than the team that owns it.
- To rename a queue without stranding tasks:
  1. deploy workers that serve both names;
  2. switch producers to the new name;
  3. stop serving the old name once its depth is zero.
- A task runs only on a worker that serves its queue **and** has a handler
  registered for its task name.

### Pausing a queue

`store::pause_queue(conn, &queue, operator, reason)` stops every worker, on
every instance, claiming from that queue. It is a `queue_pauses` row, so it
survives restarts and deploys. Running tasks finish; a task that fails, is
released or is reaped while paused goes back to `queued` and waits. Producers
and cron keep enqueuing. A claim that started before the pause committed may
still take tasks, and idle workers stop waking for the paused queue's due
tasks. `store::resume_queue` deletes the row and sends `NOTIFY
queue_available`, so workers claim again at once. Both return whether the state
changed, and write a `queue_admin_actions` row only when it did. The queue needs
no tasks, only a valid name. `store::paused_queues` lists the pauses.

### Sizing workers

- The handlers needed across all instances are about arrival rate × average
  handler duration (Little's law). Set each instance's limit to that number
  divided by the number of instances, times 1.5 to 2 to leave room for bursts
  and retries.
- Run separate deployments for queues that scale differently. Each process
  configures only its own queues.
- Size the pool at the sum of the queue limits + 5 per scheduler, or + 6 with
  `cron`, plus whatever handlers take (see Connections under
  [Operations](#operations)). Keep (instances × pool size) under PostgreSQL's
  `max_connections`, with room to spare.
- A `claim_batch_size` above a queue's limit gains nothing.

### Keeping queues healthy

Poll `store::queue_stats` on a timer and publish the values as gauges (see
[Observability](#observability)).

| Signal | Meaning | Action |
| --- | --- | --- |
| `QueueDepth.oldest_due_age` above the queue's latency target | under capacity, or no worker serves the queue | check a worker serves it and registers a handler for the task name, then add capacity |
| `due` growing steadily | arrivals exceed capacity | add instances or raise the limit |
| p95 of `claim_latency_seconds{queue}` | the worker-side view of the same thing | same as above |
| `tasks_dead_total`, `leases_lost_total`, `leases_expired_total` | handler bugs, or a lease too short for the work | fix the handler or raise `lease_duration` |
| `tasks_released_total` | rises at deploys, which is expected | outside deploys, look for restart loops |
| one task name released at every deploy, with `running` above zero between deploys | probably hung: releases never count attempts | add a timeout in the handler |
| `tasks_cancelled_total` | an operator cancelled running tasks | expected after a cancel; `queue_admin_actions` says who and why |

The admin UI's overview turns the same signals into a status per queue, without
scanning retained rows (see
[admin/README.md](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/admin/README.md#queue-status-what-it-means-and-what-to-do)).

### Deploys and shutdown

- Make the orchestrator's grace period longer than `shutdown_timeout` + 6 s.
- Set `shutdown_timeout` at or above a typical task's duration in the queues
  that process serves.
- Long handlers should watch `ctx.cancellation`, save progress keyed by
  `task_key`, and return `TaskError::interrupted()`.
- Releases do not count attempts and have no limit, so `max_attempts` does not
  bound a task that hangs. Handlers must put timeouts on their own awaits (for
  example `tokio::time::timeout`).
- **Returning `Ok(())` after cancellation marks the task done.** Do not swallow
  cancellation.
- A task that has not stopped by the deadline is dropped mid-await. Anything it
  had already started outside PostgreSQL may have happened, so the external
  effect must be idempotent by `task_key`.
- A dropped DB-contained handler can leave its pooled connection idle in
  transaction, holding the task's row lock. Every transition bounds its transaction
  before it locks, so the server ends that session within the lease left at the
  handler's last transition call (`lock_owned` or a later one) after its last
  statement, which releases the row; then peers' reapers recover the task. The
  worker spawns its four finalizers (complete, retry, fail and release) on tasks
  of their own, so shutdown's final abort never leaves one mid-transaction.
  Dead-lettering runs in the dispatch set, which that abort can cut off, but it
  is bounded by `BOUND` (through `fail_owned`) like every transition, so its
  session ends within two to three times the lease left.
- A release sends no notification, so another worker picks the task up within
  `max_poll_interval`.

## Operations

- **Database TLS:** `AsyncPgConnection::establish` connects without TLS. For a
  database that requires TLS, build the pool with a TLS-capable connection
  through `diesel_async::pooled_connection::ManagerConfig::custom_setup`; this
  crate's pools accept it unchanged. See the
  [`AsyncPgConnection` documentation](https://docs.rs/diesel-async/0.9/diesel_async/struct.AsyncPgConnection.html)
  for a TLS example.
- **Reaper:** every worker runs it every `reaper_interval`. Expired leases go
  back to `queued` after `crash_retry_delay`, or to `dead` when no attempts
  remain. Running it on many instances is safe.
  The reaper has a loop and a connection of its own, so nothing else (retention,
  the registry) can hold it up. A reap that fails keeps health `Degraded` until a
  reap succeeds.
- **Retention:** a second loop, on its own connection, deletes `done`, `dead` and
  `cancelled` rows and published outbox rows older than their `Retention`
  periods, in bounded batches. `cancelled` rows are kept for `Retention.dead`,
  and each of the three task deletes has its own `batch_size` budget.
  Attempt history is deleted with its task. A retention backlog, or a lock that
  blocks its deletes, never delays lease recovery. A failed cleanup is logged
  and counted in `pg_task_scheduler_cleanup_failures_total`; it does not change
  health. Outbox cleanup runs in its own transaction, separate from the task
  deletes, so a failing outbox cleanup never rolls back task deletes, and its
  scan is bounded to one `batch_size` window advanced by a cursor. Retention
  covers the whole schema: every scheduler on it deletes from the
  same tables. So schedulers sharing a schema must use the same `Retention`, and
  the shortest one sets every producer's idempotency horizon.
- **Replay:** `queue::replay(conn, task_id, operator, reason)` moves a `dead`
  or `cancelled` task back to `queued`, due now, with the same `task_key`. It
  resets `attempts`, clears `last_error`, bumps `lock_token`, and wakes workers.
  Each replay is recorded in `queue_admin_actions`, naming the task it changed
  in `task_id` (single actions write no `queue_admin_action_tasks` row;
  membership rows are bulk-only). A top-level `queue::replay` (and each bulk
  replay batch) runs in a transaction bounded to 30 s (`lock_timeout`,
  `statement_timeout` and `idle_in_transaction_session_timeout`, keeping a
  stricter non-zero host value), so a dropped replay's session ends and
  releases its row locks; a nested call leaves its caller's timeouts alone.
  Enqueue a new `task_key` instead if you want a new external effect.
- **Cancel:** `store::cancel(conn, task_id, operator, reason)` moves a `queued`
  or `running` task to `cancelled`, recorded in `queue_admin_actions`. A running
  task's attempt closes with outcome `cancelled`. Its worker's next heartbeat
  (within `heartbeat_interval`) finds the lease gone and drops the handler;
  anything it already did stays done. The worker counts this in
  `tasks_cancelled_total`, not `leases_lost_total`. A handler that finishes
  first gets `LostOwnership` on completion, and that is counted as a
  cancellation too. The call never waits on a row lock: it returns
  `NotCancellable` for a terminal or missing task, and `Busy` when another
  transaction (for example a handler inside `lock_owned`) still holds the row
  after 2 s of retries every 100 ms. A cancelled task keeps its `task_key` until
  retention deletes it (after `Retention.dead`), so enqueueing that key again
  returns the cancelled task and does not run it; replay does.
- **Bulk:** `store::start_bulk(conn, action, filter, operator, reason)` records
  one `queue_admin_actions` row and returns its id without running a batch.
  `BulkAction::Cancel` covers queued and running tasks;
  `BulkAction::Replay { error }` covers dead and cancelled tasks whose
  `last_error` matches an `ErrorFilter`: `Any`, `Missing` for none, or
  `Exact(text)`, where `Exact("")` matches only an empty error, never a missing
  one. `BulkFilter` selects a task name and optionally one queue.
  `store::resume_bulk(conn, action_id, budget)` runs batches of `BULK_BATCH`
  (500), each one statement and transaction, until a batch comes back short or
  the budget (`BULK_BUDGET`, 10 s) has run out after a full batch.
  `BulkOutcome::stopped` says which: `BudgetSpent` or `ShortBatch`; `affected`
  is this call's exact count. `None` means no bulk action has that id.

  `start_bulk` records `max_task_id`: the highest task id visible to its
  statement. Each batch, on the first run or a Continue, re-evaluates visibility
  and eligibility. It changes tasks with `id <= max_task_id` that it can see and
  that match the filter when it runs, each at most once per action. So a task
  with an earlier id whose producer commits after the start can enter a later
  batch. So can a task that starts matching after the start, such as one that
  dies during a bulk replay. A bulk action authorizes "matching tasks up to this
  id, as the sweep reaches them", not "the tasks eligible when I confirmed".
  That would need the target ids stored at confirmation, which this crate does
  not do.

  Both calls require an autocommit connection, so every batch commits on its own
  and the id remains a valid handle after an error. They return
  `SchedulerError::Config` when diesel-async reports an open transaction. The
  check sees only transactions opened through diesel-async's API
  (`conn.transaction`, `begin_test_transaction`); a `BEGIN` sent as raw SQL goes
  undetected, and the caller must not use one. After a failed run, earlier
  batches stay applied; Continue resumes the same action rather than starting
  another one.

  Each batch records its changed tasks in `queue_admin_action_tasks` in the same
  statement and skips tasks its action already changed. Rows locked elsewhere
  are skipped, so concurrent calls split the work; a `ShortBatch` therefore does
  not prove that nothing matching is left. An action's `affected` (from
  `store::admin_actions`) is its recorded-task count, read up to a count cap.
  `count_cancellable` and `count_replayable` count up to a cap. Cancel by name
  reads every queued and running row through their partial indexes (never the
  retained done, dead and cancelled rows) and filters by name: an index on the
  name there would tax every enqueue.
- **Inspection:** `store::task`, `store::attempts`, and `store::queue_stats`
  (counts of queued, running, done and dead tasks, due count, oldest due age,
  depth by queue, name and priority with due count and oldest due age, and
  outbox backlog). The admin UI's read APIs (`store::overview`,
  `store::queued_page`, `store::running_page`, `store::done_page`,
  `store::failed_page`, `store::task_detail`, `store::workers`,
  `store::admin_actions`) are bounded by page size, a count cap or the number of
  queues and workers, so unlike `queue_stats` they are cheap to poll.
- **Health:** `Scheduler::health()` reports starting, healthy, degraded, or
  stopped. Claim errors, reap errors (and, with `cron`, materialize errors) set
  degraded; a reap error persists until a reap succeeds, however many claims
  succeed meanwhile. Heartbeat and cleanup failures do not affect health. A worker with no free
  handler slot in any queue runs no claim cycle, so it keeps its last claim
  result; a materializer run or a reap pass still reports as soon as it ends.
  `consecutive_failures` counts failed cycles; a materialize or reap failure
  counts once per failed run, however many claim cycles run meanwhile.
  Status becomes stopped when `run_until_shutdown` returns or its future is
  dropped.
- **Timeouts:** set `statement_timeout` and `lock_timeout` on pool connections.
  Queue statements are short. The worker's heartbeat bounds its own
  transaction by the time left on its lease, but never raises a stricter
  `lock_timeout` or `statement_timeout` the host set.
- **Connections:** each running scheduler holds one pool connection for
  `LISTEN queue_available`, and takes others for claims, heartbeats,
  finalization, reaping, retention, the worker registry, and dead-lettering. While it
  holds the `LISTEN` session, it reads and discards that session's other
  notifications, so sessions it borrows must not carry the host's own `LISTEN`s.
  Give the scheduler a pool of its own if the host listens on pooled sessions.
  When it stops, it runs `UNLISTEN queue_available` only. Handlers hold no
  connection unless they take one. The reaper, retention, the registry and
  dead-lettering each run on a task of their own, as does the materializer with `cron`, so a
  stalled database can hold all of those connections at once.
  Per scheduler sharing a pool, that is one connection each for `LISTEN`, the
  claim loop, the reaper, retention, the worker registry, dead-lettering claimed rows that
  direct SQL made unusable (a payload or count the types reject) and, with
  `cron`, the materializer, and up to the sum of queue limits for heartbeats and
  finalization. So set the pool's `max_size` to at least the sum of queue
  limits + 6 per scheduler, or + 7 with `cron`. On top of that, a handler that
  finishes while its heartbeat transaction is still in flight briefly holds a
  second connection, and its finishing update waits on that transaction's row
  lock anyway. Add whatever handlers and the host take. A smaller pool starves
  heartbeats until local deadlines drop handlers. Deadpool's default `max_size`
  is 2 × the logical CPU count (4 on a 2-vCPU host), well below the 16 + 6 = 22
  that the default queue's limit of 16 needs (23 with `cron`).

#### Timeout contract

Every wait the worker runtime makes has one of the bounds below. **No operation
has a whole-operation deadline.** A bound applies to each wait: one pool acquire,
one lock wait, one statement, one idle gap inside a transaction. So an operation
of several statements can wait several multiples of its bound.

Every expiry is either a pool timeout, which takes nothing, or a PostgreSQL
error. A PostgreSQL error rolls back its statement or transaction through the
normal error path, so the connection goes back to the pool usable. Each
server-side bound is set transaction-locally, and keeps a stricter non-zero value
the host set.

| Wait | Bound | Enforced by | On expiry |
| --- | --- | --- | --- |
| Pool acquire anywhere in the runtime | `stall_timeout`. Lease-owned work (below) also counts it against its lease budget. | `tokio::time::timeout`: a cancelled acquire holds nothing | `SchedulerError::Pool` ("timed out waiting for a connection") |
| Claim, and `next_due_in` in the claim cycle | `stall_timeout` per lock wait and statement | PostgreSQL: each runs in a short transaction whose first statement sets the timeouts | Rolled back, so nothing is claimed. The cycle fails, and health is `Degraded`. |
| Reap batch, cleanup batch, materializer job, registry write, prune | `stall_timeout` per lock wait, statement and idle gap | PostgreSQL: the first statement sets the timeouts, including the idle bound where the transaction spans several statements | Rolled back. A reap failure keeps health `Degraded` until a reap succeeds. A cleanup failure is logged and counted. The materializer's failure degrades health. A registry failure is logged. |
| Lease-owned work: heartbeat, finalizers (`complete`, `complete_with_outbox`, `retry`, `fail`, `release`) and dead-lettering | The local lease deadline (claim send + lease, advanced by each successful heartbeat). The acquire uses that deadline as its bound too; the budget is recomputed after the acquire. | PostgreSQL: the first statement sets the timeouts to that budget, then the ownership read tightens lock, statement and idle bounds to the lease PostgreSQL sees | Rolled back. The reaper recovers the task after its lease. No budget left after the acquire means no SQL is issued. |
| Status check after a lost transition | `stall_timeout` | PostgreSQL, as above | Treated as lost |
| The claim loop's wait for a new listener | `max_poll_interval`, inside the claim step | Client: a oneshot receive that holds nothing | The claim proceeds, and polling covers anything the listener misses |
| The listener's acquire | `stall_timeout` | Client, as for every acquire | The listener ends; the claim loop re-listens next cycle. `LISTEN` itself takes no relation lock. |
| Shutdown cut-offs (the 5 s release wait, the 500 ms registry writes, the run loop's races against the shutdown token) | Fixed | Client | Unchanged. A connection whose transaction future was dropped is treated as broken and discarded by the pool. |
| Direct calls to public `store` functions | The session's own `lock_timeout` and `statement_timeout`, which transition calls then tighten from their first lease-reading statement on | PostgreSQL | **With zero (the default) session timeouts, a call's first statement, including a transition's initial lease read, can wait indefinitely.** Each rustdoc says so. |

### Observability

The crate emits signals through the standard facades and configures neither of
them:

- **Logs and spans** use [`tracing`](https://docs.rs/tracing). Each task runs
  inside a `task` span with `task_id`, `task_key`, `task_name`, `queue`,
  `attempt_no`, `worker_id`, and `lock_token`. Failure events add
  `classification` (`retryable` or `permanent`) and, for retries,
  `retry_due_at`. Install any subscriber you like.
- **Metrics** use [`metrics`](https://docs.rs/metrics) 0.24. Install a recorder
  or exporter (Prometheus, StatsD, OpenTelemetry, …) in the application. Without
  one, every metric call is a no-op. The recorder must be built for `metrics`
  0.24: one built for another 0.x version receives nothing.

| Metric | Kind | Labels |
| --- | --- | --- |
| `pg_task_scheduler_tasks_claimed_total` | counter | `task_name`, `queue` |
| `pg_task_scheduler_tasks_done_total` | counter | `task_name` |
| `pg_task_scheduler_tasks_retried_total` | counter | `task_name` |
| `pg_task_scheduler_tasks_dead_total` | counter | `task_name` |
| `pg_task_scheduler_tasks_released_total` | counter | `task_name` (released at shutdown; the attempt is not counted) |
| `pg_task_scheduler_tasks_cancelled_total` | counter | `task_name` (an operator cancelled the running task; seen by its worker) |
| `pg_task_scheduler_leases_lost_total` | counter | `task_name` |
| `pg_task_scheduler_heartbeat_failures_total` | counter | `task_name` |
| `pg_task_scheduler_leases_expired_total` | counter | (none; reaper) |
| `pg_task_scheduler_tasks_materialized_total` | counter | (none; `cron` feature only) |
| `pg_task_scheduler_cleanup_deleted_total` | counter | `kind` = `task` or `outbox` |
| `pg_task_scheduler_cleanup_failures_total` | counter | (none; a failed retention pass) |
| `pg_task_scheduler_registry_failures_total` | counter | (none; a failed worker registry write or prune) |
| `pg_task_scheduler_claim_latency_seconds` | histogram | `task_name`, `queue` (claim time − `due_at`, database clock) |
| `pg_task_scheduler_task_duration_seconds` | histogram | `task_name` |
| `pg_task_scheduler_db_query_seconds` | histogram | `operation` = `claim`, `heartbeat`, `complete`, `retry`, `fail`, `release`, `reap`, `cleanup` or `materialize` (`materialize` is `cron` only) |

Tasks the reaper marks dead are counted only in
`pg_task_scheduler_leases_expired_total`, not in `pg_task_scheduler_tasks_dead_total`.
`pg_task_scheduler_tasks_materialized_total` counts tasks inserted; an occurrence
that already exists as a task counts nothing.

Queue-level gauges (counts by status, due count, oldest due age, depth by queue,
name and priority with due count and oldest due age per queue, outbox backlog)
come from `store::queue_stats`. They are not emitted automatically because that
query scans retained rows. Poll it at an interval that suits you and publish the
values as gauges.

### Admin UI

The core crate has no HTTP dependencies. The admin UI, its JSON API and the
standalone `pg-task-admin` server are in the separate `pg_task_scheduler_admin`
crate: see [admin/README.md](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/admin/README.md) for setup and
[Admin UI decisions](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/AdminUI.md) for what it does and why.

The admin crate is available on GitHub but is not currently published to
crates.io, pending feedback from users on its value and features. To embed it,
take both crates from the same git tag, so the application builds one copy of
the core crate:

```toml
[dependencies]
pg_task_scheduler = { git = "https://github.com/StaringSkyward/pg_task_scheduler", tag = "v0.1.0" }
pg_task_scheduler_admin = { git = "https://github.com/StaringSkyward/pg_task_scheduler", tag = "v0.1.0" }
```

To install the standalone server:
`cargo install --locked --git https://github.com/StaringSkyward/pg_task_scheduler --tag v0.1.0 pg_task_scheduler_admin`.

Feedback on whether the admin UI is useful, and what it should do, is welcome
in [GitHub issues](https://github.com/StaringSkyward/pg_task_scheduler/issues).

## Recurring Schedules

With the `cron` feature, `jobs::create`, `jobs::ensure_job`, pause/resume, and
reschedule manage rows in `scheduler_jobs`. A schedule has its own unique name
(`ScheduleName`) and names the task each occurrence runs (`TaskName`), so one
handler can have several schedules, such as `digest-hourly` and `digest-daily`.
Build the schedule with `CreateJob::for_task::<T>(name, cron, max_attempts,
lifecycle, args)`: the task name, queue and argument type come from `T`.
`CreateJob::new(name, task_name, ...)` is the untyped alternative, for a task
whose type is not at hand; it takes any serializable `args` and the `default`
queue. `CreateJob::queue(..)` overrides the queue for either. `jobs::create` and
`jobs::ensure_job` check a `for_task` schedule's arguments as `enqueue` does
(see [Enqueue](#enqueue)), and return `PayloadNotPreserved` without writing if
storage would change them.

Each due occurrence becomes an ordinary queue task with
`task_key = "schedule:{id}:{scheduled_for}"`, so a re-materialized occurrence
never creates a second task. Every running scheduler wakes to materialize due
schedules once per `max_poll_interval`, on a task and connection of its own, so
a stalled schedule table never delays claims. Each wake runs one bounded pass of
at most 100 due schedules, and fails when a lock wait or statement passes 30 s
(or a stricter `lock_timeout` or `statement_timeout` the host set). A larger
backlog catches up over later passes, and query time and lock contention add to
the delay, so `max_poll_interval` is the cadence, not a bound on how late an
occurrence becomes a task. Deleting or editing a schedule does not change tasks
it already created. After downtime, one occurrence is created for the missed
slot (`run_once`). Task keys starting with `schedule:` are reserved for schedule
occurrences; `enqueue` rejects such keys with `ReservedTaskKey`. The first
materialization of an occurrence defines its content, for as long as its task
row is retained: re-pointing a schedule at a slot it already ran creates nothing
new.

A paused schedule has a row in `scheduler_job_pauses`; `jobs::pause` adds it and
`jobs::resume` removes it. `ensure_job` reconciles a schedule's configuration but
never its pause state or `next_run_at`, so a redeploy cannot resume a schedule an
operator paused. Deleting a schedule deletes its pause, so a schedule recreated
under the same name does not inherit it. Where a schedule's defect shows
depends on what is wrong:

- **Arguments:** an argument the worker cannot parse dead-letters that
  occurrence's task, and the schedule keeps advancing. Such arguments come from
  direct SQL, or from `CreateJob::new` with the wrong type for the handler.
- **Cron or routing:** a bad cron expression, task name, queue or `max_attempts`
  (only possible through direct SQL, and for a task name or queue only once its
  CHECK is dropped) pauses the schedule, with an error logged, rather than
  stopping other schedules.

## Feature Flags

| Feature | Default | Purpose |
| --- | --- | --- |
| `deadpool` | yes | Deadpool implementation of `SchedulerPool` |
| `bb8` | no | bb8 implementation of `SchedulerPool` |
| `mobc` | no | mobc implementation of `SchedulerPool` |
| `cron` | no | Recurring schedules as a queue producer |

## Tests

```sh
cp .env.example .env
docker compose up -d db
cargo test --workspace --all-features
```

Every integration test installs the schema into an isolated PostgreSQL schema.
