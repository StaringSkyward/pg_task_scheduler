# Operations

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
  scan is bounded to one `batch_size` window per pass, advanced by a cursor (see
  [Sizing workers](RunningQueues.md#sizing-workers) for the rate this allows). Retention
  covers the whole schema: every scheduler on it deletes from the
  same tables. So schedulers sharing a schema must use the same `Retention`, and
  the shortest one sets every producer's idempotency horizon.
- **Replay:** `queue::replay(conn, task_id, operator, reason)` moves a `dead`
  or `cancelled` task back to `queued`, due now, with the same `task_key`. It
  resets `attempts`, clears `last_error`, bumps `lock_token`, and wakes workers.
  Each replay is recorded in `queue_admin_actions`, naming the task it changed
  in `task_id` (single actions write no `queue_admin_action_tasks` row;
  membership rows are bulk-only). A top-level `queue::replay`,
  `store::pause_queue` or `store::resume_queue`, `store::start_bulk`'s insert,
  `store::resume_bulk`'s action lookup, the audited schedule actions
  (`store::pause_schedule`, `resume_schedule`, `delete_schedule`), and every
  bulk cancel and replay batch run in a transaction bounded to 30 s (`lock_timeout`, `statement_timeout`
  and `idle_in_transaction_session_timeout`, keeping a stricter non-zero host
  value), so a dropped action's session ends and releases its row locks; a
  nested call leaves its caller's timeouts alone.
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
  after 2 s of retries every 100 ms. Each try is bounded by the time left on
  those 2 s (at least 100 ms); a lock or statement timeout there, for example
  on a relation lock held elsewhere, is an error, not `Busy`. Each try's bound
  applies to a top-level call; a nested call sets nothing. A cancelled task
  keeps its `task_key` until retention deletes it (after `Retention.dead`), so
  enqueueing that key again returns the cancelled task and does not run it;
  replay does.
- **Bulk:** `store::start_bulk(conn, action, filter, operator, reason)` records
  one `queue_admin_actions` row and returns its id without running a batch.
  `BulkAction::Cancel` covers queued and running tasks;
  `BulkAction::Replay { error }` covers dead and cancelled tasks whose
  `last_error` matches an `ErrorFilter`: `Any`, `Missing` for none, or
  `Exact(text)`, where `Exact("")` matches only an empty error, never a missing
  one. `BulkFilter` selects a task name and optionally one queue.
  `store::resume_bulk(conn, action_id, budget)` runs batches of `BULK_BATCH`
  (500), each one transaction, until a batch comes back short or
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

  `resume_bulk` takes no operator. Its batches are audited under the operator who
  started the action, whoever calls it. The admin UI lets only that operator
  continue an action; a direct caller must apply its own rule, for example by
  comparing `store::admin_action`'s `operator`.

  Each batch records its changed tasks in `queue_admin_action_tasks` in the same
  statement and skips tasks its action already changed. Rows locked elsewhere
  are skipped, so concurrent calls split the work; a `ShortBatch` therefore does
  not prove that nothing matching is left. An action's `affected` (from
  `store::admin_actions`) is its recorded-task count, read up to a count cap.
  `count_cancellable` and `count_replayable` count up to a cap. Cancel by name
  reads every queued and running row through their partial indexes (never the
  retained done, dead and cancelled rows) and filters by name: an index on the
  name there would tax every enqueue.
- **Inspection:** `store::task` and `store::queue_stats`
  (counts of queued, running, done and dead tasks, due count, oldest due age,
  depth by queue, name and priority with due count and oldest due age, and
  outbox backlog). `store::attempts`, `store::task_actions` and
  `store::task_detail` read one task's whole history, which has no limit:
  releases and replays add to it until retention deletes the task. The admin
  UI's read APIs (`store::overview`,
  `store::queued_page`, `store::running_page`, `store::done_page`,
  `store::failed_page`, `store::attempts_page`, `store::task_actions_page`,
  `store::workers`, `store::admin_actions`) return at most a page, a count cap or one row per
  queue or worker, and read through indexes rather than scanning retained rows
  as `queue_stats` does. A sparse filter, such as an exact error, can still scan
  many index entries to fill a page.
- **Health:** `Scheduler::health()` reports starting, healthy, degraded, or
  stopped. It stays starting until the first claim cycle, the first reap pass
  and (with `cron`) the first materializer run have each succeeded. Claim
  errors, reap errors (and, with `cron`, materialize errors) set degraded at
  once, even before the others have reported; a reap error persists until a
  reap succeeds, however many claims succeed meanwhile. Heartbeat and cleanup
  failures do not affect health. A worker with no free handler slot in any
  queue runs no claim cycle, so it keeps its last claim result; a materializer
  run or a reap pass still reports as soon as it ends. `consecutive_failures`
  counts each failed claim cycle, reap pass and materializer run once, however
  many claim cycles run meanwhile, and resets to 0 only when no failure stands:
  `Failed -> Succeeded -> Failed` on one loop leaves 1, not 2. A reap or
  materialize loop that exits unexpectedly (panics or returns early) degrades
  health with its error at once, without waiting for shutdown.
  Status becomes stopped when `run_until_shutdown` returns or its future is
  dropped, even before its first poll; once stopped, a late loop exit cannot overwrite the status.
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

## Timeout contract

Every wait the worker runtime makes has one of the bounds below, while PostgreSQL
answers (see Scope after the table). **No operation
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
| Shutdown cut-offs (the 5 s release wait, the 500 ms registry writes, the run loop's races against the shutdown token) | Fixed | Client | Unchanged. A connection whose transaction future was dropped is closed as it is returned to the pool, which frees its locks. |
| Direct calls to public `store` functions | The session's own `lock_timeout` and `statement_timeout`, which transition calls then tighten from their first lease-reading statement on | PostgreSQL | **With zero (the default) session timeouts, a call's first statement, including a transition's initial lease read, can wait indefinitely.** Each rustdoc says so. |

**Scope: every bound holds while PostgreSQL answers.** A connection whose server or
network goes silent is bounded only by TCP. Set `tcp_user_timeout` and keepalives
in the connection URL, for example
`postgres://user:password@host/app?tcp_user_timeout=30&keepalives=1&keepalives_idle=30`
(tokio-postgres reads `tcp_user_timeout` in seconds and applies it on Linux TCP
sockets only; libpq-based tools read it in milliseconds, so use `30000` there). The listener's `UNLISTEN` has the same TCP bound. Until the OS
reports the connection dead, an awaited claim cycle stays pending and health keeps
its last value. A write whose commit got no answer is ambiguous: ownership and the
reaper recover it.

**Limit: a stalled backend whose socket stays alive.** If the backend process stops
making progress while the kernel still acknowledges packets, neither TCP setting
fires, and a statement timeout fires only while the backend runs. A query or
`UNLISTEN` can then wait indefinitely. No client-side deadline is added.

## Observability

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

## Admin UI

The core crate has no HTTP dependencies. The admin UI, its JSON API and the
standalone `pg-task-admin` server are in the separate `pg_task_scheduler_admin`
crate: see [admin/README.md](../../admin/README.md) for setup and
[Admin UI decisions](../AdminUI.md) for what it does and why.

The admin crate is available on GitHub but is not currently published to
crates.io, pending feedback from users on its value and features. To embed it,
take both crates from the same git tag, so the application builds one copy of
the core crate:

```toml
[dependencies]
pg_task_scheduler = { git = "https://github.com/StaringSkyward/pg_task_scheduler", tag = "v0.1.1" }
pg_task_scheduler_admin = { git = "https://github.com/StaringSkyward/pg_task_scheduler", tag = "v0.1.1" }
```

To install the standalone server:
`cargo install --locked --git https://github.com/StaringSkyward/pg_task_scheduler --tag v0.1.1 pg_task_scheduler_admin`.

Feedback on whether the admin UI is useful, and what it should do, is welcome
in [GitHub issues](https://github.com/StaringSkyward/pg_task_scheduler/issues).
