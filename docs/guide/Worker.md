# Worker

```rust,no_run
use std::time::Duration;
use pg_task_scheduler::{CancellationToken, Scheduler, TaskError};
# use pg_task_scheduler::Task;
# struct SendEmail;
# impl Task for SendEmail { const NAME: &'static str = "send-email"; type Args = SendEmailArgs; }
# #[derive(PartialEq, serde::Serialize, serde::Deserialize)]
# struct SendEmailArgs { user_id: uuid::Uuid }
# async fn deliver(_idempotency_key: &str, _args: SendEmailArgs) -> Result<(), std::io::Error> { Ok(()) }
# pub async fn example(pool: impl pg_task_scheduler::SchedulerPool) -> Result<(), Box<dyn std::error::Error>> {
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

## Queues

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

# async fn example(pool: impl pg_task_scheduler::SchedulerPool) -> Result<(), Box<dyn std::error::Error>> {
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

## Shutdown

When the token passed to `run_until_shutdown` fires, the worker stops claiming
and cancels every running handler's `ctx.cancellation`. It then waits up to
`shutdown_timeout` for the handlers to finish.

A handler that stops early returns `TaskError::interrupted()`. The task goes
back to `queued`, due at once, and the attempt is not counted. Handlers still
running at the timeout are dropped and their tasks released the same way, for up
to 5 s more. A task whose release fails (for example, the database is
unreachable) stays `running` until the reaper recovers it after the lease, and
that attempt counts. A handler dropped while its transaction is committing may
still complete its task: see [Deploys and shutdown](RunningQueues.md#deploys-and-shutdown).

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

## Worker registry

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
(for example, the process was killed). Neither a lost nor a `stopping` worker
counts as serving its queues (`WorkerView::serves`). Each periodic write also
deletes rows not written for 24 h. A failed registry write is logged and counted in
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
and a delete cut off at shutdown leaves the row until it reads as lost and is
pruned. Rarely, an earlier write whose commit was already on its way lands after
the delete and re-creates the row, with the same end. See
[Admin UI decisions](../AdminUI.md#6-worker-registry).

## PostgreSQL-contained work

When a task's whole effect is database writes, do the writes and the completion
in one transaction. Either both commit or neither does. Check what each write
changed: here exactly one order must be updated, and a missing order is a permanent
failure:

```rust,no_run
use diesel_async::{AsyncConnection, RunQueryDsl};
use pg_task_scheduler::{SchedulerError, TaskContext, TaskError, store};

enum ShipError {
    MissingOrder,
    Scheduler(SchedulerError),
}
impl From<SchedulerError> for ShipError {
    fn from(e: SchedulerError) -> Self {
        Self::Scheduler(e)
    }
}
impl From<diesel::result::Error> for ShipError {
    fn from(e: diesel::result::Error) -> Self {
        Self::Scheduler(e.into())
    }
}

async fn ship_order(
    pool: impl pg_task_scheduler::SchedulerPool,
    ctx: TaskContext,
    order_id: i64,
) -> Result<(), TaskError> {
    let mut conn = pool.acquire().await.map_err(TaskError::retry)?;
    conn.transaction::<_, ShipError, _>(async |c| {
        // Lock and validate ownership first; the reaper skips a locked row.
        store::lock_owned(c, &ctx.lease).await?;
        let shipped = diesel::sql_query("UPDATE orders SET shipped = true WHERE id = $1")
            .bind::<diesel::sql_types::BigInt, _>(order_id)
            .execute(c)
            .await?;
        if shipped != 1 {
            return Err(ShipError::MissingOrder);
        }
        // A lost or expired lease is an error, so the transaction rolls back.
        store::complete(c, &ctx.lease).await?;
        Ok(())
    })
    .await
    .map_err(|e| match e {
        ShipError::MissingOrder => TaskError::permanent("order not found"),
        ShipError::Scheduler(e) => TaskError::retry(e),
    })
}
```

In the runtime, the whole transaction, including its commit, must finish within
the lease: a handler holding the row lock (`lock_owned`) makes every heartbeat
wait on it, so the lease cannot be extended meanwhile, and the worker drops a
handler whose lease deadline passes, abandoning its transaction unless its
`COMMIT` is already on its way. A direct store caller that commits after
`locked_until` still holds exclusive ownership, because the row lock keeps the
reaper and every other worker away; it does not roll back, provided no
statement, lock wait or idle gap in its transaction outlasted the lease left
when it last called a transition. Past that the server cancels the statement or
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

Return a transition's error out of the transaction with `?`, as the sample does.
Inside a host transaction a transition runs in a savepoint, and its error rolls back
only that savepoint. A handler that catches the error and commits would commit its
writes without the completion.

## Transactional outbox

To emit a command for later delivery, complete with
`store::complete_with_outbox`. The outbox row is inserted only if the
ownership-guarded completion succeeds, and each task row emits at most one command:

```rust,no_run
# use pg_task_scheduler::{CommandKey, OutboxCommand, SchedulerError, TaskContext, Topic, store};
# async fn example(conn: &mut diesel_async::AsyncPgConnection, ctx: &TaskContext) -> Result<(), SchedulerError> {
// A stable name you choose for this queue schema (configuration, not derived).
const INSTALLATION: &str = "billing-eu-1";
let command = OutboxCommand {
    command_key: CommandKey::try_from(format!("{INSTALLATION}:{}", ctx.lease.task_id().0))?,
    topic: Topic::try_from("orders")?,
    payload: serde_json::json!({ "order": 12345 }),
};
store::complete_with_outbox(conn, &ctx.lease, &command).await?;
# Ok(())
# }
```

If another command already uses the `command_key`, `complete_with_outbox` returns
`SchedulerError::OutboxConflict` and the completion rolls back; the existing command
is untouched. A retry cannot fix it, so classify it with `TaskError::permanent`.
Return the error out of the host transaction with `?`: it rolls back only the
savepoint, so a handler that catches it and commits would commit its writes without
the completion.

Derive the `command_key` from what receivers should deduplicate on:

- **A namespace plus the task id**, as in the sample, when every task row is its
  own effect. The namespace names one queue schema. Without it, two schemas feeding
  one receiver both emit a command for task `1`, and the receiver drops the second.
- **A domain identity** (such as `order-placed:{order_id}`) when receivers must see
  one command per domain fact. A second task for the same fact then fails with
  `OutboxConflict` while the first command is kept. After outbox retention deletes
  it, only the receiver's own deduplication guards the fact.

Change the namespace whenever ids may repeat: after a restore to an earlier point or
a recreation of the schema, new task ids (and domain ids drawn from sequences) can
match commands already delivered, and receivers would treat the new commands as
duplicates. A copy that carries its sequences forward, such as a replica promotion
or a dump and restore of the latest state, does not reissue ids and needs no new
namespace. A restore to an earlier point can also reissue task ids and
`lock_token` fences under the same installation UUID, so rotate
`queue_installation.id` after such a restore too, before any lease issued before
the restore can reach the restored database
([Database Schema](DatabaseSchema.md)).

Publishing `queue_outbox` rows is the application's job. Completion also inserts
a `queue_outbox_pending` row. In one transaction, poll and lock pending commands:

```sql
SELECT o.id, o.command_key, t.topic, p.payload FROM queue_outbox_pending q JOIN queue_outbox o ON o.id = q.outbox_id JOIN queue_outbox_topics t ON t.outbox_id = o.id JOIN queue_outbox_payloads p ON p.outbox_id = o.id ORDER BY q.outbox_id LIMIT $1 FOR UPDATE OF q SKIP LOCKED
```

Deliver them, then publish by deleting their pending rows before committing:

```sql
DELETE FROM queue_outbox_pending WHERE outbox_id = ANY($1)
```

A crash before that commit leaves the commands pending, so delivery is at least
once and receivers must deduplicate by `command_key`. The scheduler never delivers
or retries a command: its task is already `done`, so if the relay stops, commands
wait in `queue_outbox_pending` until it runs again. Monitor the relay's lag. Publication time is not
recorded. Once published, a row is kept for `Retention::outbox_published` after
its creation; pending rows are never deleted by retention.
