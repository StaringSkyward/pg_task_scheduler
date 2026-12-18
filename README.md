# pg_task_scheduler

`pg_task_scheduler` is an embeddable PostgreSQL task queue for Rust applications
using Diesel, `diesel-async`, and Tokio. PostgreSQL is the system of record for
task state, scheduling, retries, ownership, and completion. Immediate tasks,
scheduled tasks, and retries all use the same `due_at` mechanism.

**Status: beta.** Start with one queue whose work you could recover by hand.

- **Tested:** the full test suite on PostgreSQL 14 and 18, and one recovery exercise
  on PostgreSQL 18 with two worker processes and 20 tasks a second on a single
  machine: killed and frozen workers, a database outage, an exhausted pool and a dead
  task, with every task and command accounted for afterwards
  ([what was run](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/Concurrency.md#validation-status)).
- **Not tested:** days of sustained load, failover, restore, or workers and database on
  separate machines. Try those on your own deployment before you depend on them.
- **Delivery:** a handler's external effect can happen zero, one or several times, so
  the receiver must deduplicate. A `dead` task waits for you to replay it. See
  [Guarantees](#guarantees).
- **Compatibility:** patch releases (0.1.x) keep the API and the schema compatible. A
  new minor release (0.2.0, 0.3.0) may change both; see [Upgrading](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/Upgrading.md).
- **Admin UI:** a separate crate, on GitHub only for now (see [Admin UI](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/Operations.md#admin-ui)).

Requires PostgreSQL 14 or later, Rust 1.88 or later, Tokio, Diesel 2.3 and
`diesel-async` 0.9. The migrations require a UTF8 database, and fail at once in
any other encoding.

Try it locally with the example app: `docker compose up` in
[example-app/](https://github.com/StaringSkyward/pg_task_scheduler/tree/main/example-app) starts a demo with a web page, two
workers and the admin UI.

## Install

1. Add the direct dependencies. `deadpool` is the default pool. For `bb8`, set
   `default-features = false, features = ["bb8"]` on `pg_task_scheduler` and
   use the same feature on `diesel-async`. Any other pool needs its own
   `SchedulerPool` implementation, which must discard a connection returned with
   an open transaction (see that trait's docs):

   ```toml
   [dependencies]
   pg_task_scheduler = "0.1"
   diesel = { version = "2.3", features = ["postgres_backend"] }
   diesel-async = { version = "0.9", features = ["postgres", "deadpool"] }
   tokio = { version = "1", features = ["rt-multi-thread", "macros", "time"] }
   serde = { version = "1", features = ["derive"] }
   serde_json = "1"
   uuid = { version = "1", features = ["serde"] }
   ```

   Producers and workers need Diesel 2.3, diesel-async 0.9 and Tokio.

2. Apply the packaged `migrations/` in order, as the role that owns the schema.
   The [Database Schema](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/DatabaseSchema.md) page has the Diesel CLI recipe.
3. In production, give producers, workers and the outbox relay roles of their own
   that cannot change the schema (see [Database roles](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/DatabaseRoles.md)). Running
   everything as the owning role also works.
4. Run connections at `READ COMMITTED` (see [Enqueue](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/Enqueue.md)).
5. Set `search_path` to the schema the migrations were applied to, on each role
   (see [Database roles](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/DatabaseRoles.md)) or with
   `options=-c%20search_path%3Dapp` in the connection URL.
6. Set `tcp_user_timeout` and keepalives on every connection, for example
   `postgres://user:password@host/app?options=-c%20search_path%3Dapp&tcp_user_timeout=30&keepalives=1&keepalives_idle=30`.
   `tcp_user_timeout` is in seconds and applies on Linux only. libpq-based tools
   (`psql`, the Diesel CLI) read it in milliseconds, so give them a URL without
   it, or use `30000` there. Without it, a
   connection whose server or network goes silent is bounded by nothing but the
   OS (see the [Timeout contract](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/Operations.md#timeout-contract)).
7. Size the pool as described in [Sizing workers](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/RunningQueues.md#sizing-workers).

## Feature Flags

| Feature | Default | Purpose |
| --- | --- | --- |
| `deadpool` | yes | Deadpool implementation of `SchedulerPool` |
| `bb8` | no | bb8 implementation of `SchedulerPool` |
| `cron` | no | Recurring schedules as a queue producer |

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
- **Atomic completion with database writes:** the lease-guarded `done`
  transition and the handler's own checked writes (affected rows, or `RETURNING`)
  can share one transaction, and commit together or not at all. That holds once
  per task row. Replaying a dead or cancelled task, or reusing a key after
  retention, runs the handler again, so a write must check what it changed
  instead of assuming it happens once.
- **External effects can happen zero, one or several times:** `max_attempts`
  limits attempts, not effects. A claim spends an attempt before its handler
  starts, so a worker that dies in between, or a lease that expires, can use up
  the budget with the handler never run: the task is `dead` with no effect. A
  worker can also perform a remote effect and crash before recording completion,
  and a retry then performs it again. A release at shutdown gives its attempt
  back, so a handler can start more than `max_attempts` times.
  - Deduplicate a non-idempotent effect on the receiving side, keyed to the
    logical effect (for example by `task_key`). Fencing by `lock_token` does not
    replace this: it only rejects a stale write from an earlier owner, and a
    retry carries a newer token, so it passes the fence. Tokens are ordered per
    task row, and a `task_key` can be reused after retention, so scope a remote
    fence to the task id.
  - Watch for `dead` tasks, and replay the ones whose effect must happen (see
    [Operations](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/Operations.md)). Nothing retries a `dead` task by itself.
  - Once a completion commits with its [outbox](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/Worker.md#transactional-outbox) command,
    the task is `done` and will not run again. Delivering the command is then
    your relay's job: it delivers at least once, for as long as it keeps running.
- **Best-effort priority:** `FOR UPDATE SKIP LOCKED` can skip a locked
  high-priority task and run a lower one. Priority applies within a queue; use
  queues to isolate work that must not starve.

See [Concurrency Model](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/Concurrency.md) for races, fencing, and
scaling, and [Scheduler Design](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/SchedulerDesign.md) for the data model
and state machine. The optional admin UI is the separate
[`pg_task_scheduler_admin`](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/admin/README.md) crate, available on GitHub
(see [Admin UI](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/Operations.md#admin-ui));
[Admin UI decisions](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/AdminUI.md) records what it, cancel, pause and the
worker registry do, and why.

## Documentation

- [Database Schema](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/DatabaseSchema.md): the migrations, and a Diesel CLI recipe for
  applying them
- [Database roles](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/DatabaseRoles.md): least-privilege grants for the migrator,
  producers, workers and the outbox relay
- [Upgrading](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/Upgrading.md): what a patch and a minor release can change, and how to
  upgrade
- [Enqueue](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/Enqueue.md): defining a task, enqueuing it, argument checks and the
  idempotency horizon
- [Changing a task's arguments](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/ChangingTaskArguments.md): rolling out a new argument
  type safely
- [Worker](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/Worker.md): handlers, queues, shutdown, the worker registry,
  PostgreSQL-contained work and the transactional outbox
- [Running Queues](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/RunningQueues.md): choosing queues, pausing, sizing workers, health
  signals and deploys
- [Operations](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/Operations.md): retention, replay, cancel, health, connections, the
  timeout contract, observability and the admin UI
- [Recurring Schedules](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/RecurringSchedules.md): cron schedules (the `cron` feature)
- [Tests](https://github.com/StaringSkyward/pg_task_scheduler/blob/main/docs/guide/Tests.md): running the test suite
