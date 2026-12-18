# Enqueue

Define a task once so producers and handlers share the name and payload type:

```rust,no_run
use pg_task_scheduler::{EnqueueOptions, Enqueued, Task, TaskKey, enqueue};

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
if matches!(task, Enqueued::Existing { .. }) {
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

To enqueue inside your own transaction, open it at `READ COMMITTED` and retry the
whole transaction on SQLSTATE `40001`:

```rust,no_run
use diesel_async::AsyncConnection;
use pg_task_scheduler::{EnqueueOptions, SchedulerError, Task, TaskKey, enqueue};

struct Ping;

impl Task for Ping {
    const NAME: &'static str = "ping";
    type Args = serde_json::Value;
}

# pub async fn example(conn: &mut diesel_async::AsyncPgConnection) -> Result<(), SchedulerError> {
conn.build_transaction()
    .read_committed()
    .run(async |conn| {
        // ... your own writes ...
        let key = TaskKey::try_from("ping:1")?;
        enqueue::<Ping>(conn, key, serde_json::json!({}), EnqueueOptions::immediate()).await?;
        Ok::<_, SchedulerError>(())
    })
    .await
// On a serialization failure (SQLSTATE 40001), run the whole transaction again.
# }
```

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
within that time for a different logical task. A key reused after that is a new
task row, and its completion emits its own outbox command.
