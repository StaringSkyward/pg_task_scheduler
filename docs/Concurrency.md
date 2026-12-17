# Concurrency Model

## Summary

Many scheduler instances, each running many handlers, can share one PostgreSQL
database with no leader or external coordinator. PostgreSQL row locks decide who
claims a task. A hard lease plus a monotonic `lock_token` fences any worker that
no longer owns it.

Queue state stays consistent under any interleaving. External work can happen
**zero, one or several times**: attempts are bounded, so a task can end `dead`
before any handler has run, and a worker that lost its lease, or crashed after a
remote call succeeded, may overlap with or precede a retry. [External
Effects](#external-effects) lists each case. Writes that live entirely in
PostgreSQL can commit in completion's transaction, and then happen once per task row. A
replay, or a key reused after retention, runs the handler again, so such writes
must check what they changed.

## Ownership

A task attempt has at most one valid owner. Ownership is all four of:

```sql
id = $task_id
AND status = 'running'
AND locked_by = $worker_id          -- unique UUID per scheduler process
AND lock_token = $lock_token        -- +1 on every claim and every replay
AND locked_until > clock_timestamp()  -- hard lease, database time
```

Heartbeat, completion, completion with outbox, retry, permanent failure, release,
and the DB-contained `lock_owned` all use this predicate. After `BOUND` (below),
each locks the row in its own statement, in the same transaction:

```sql
SELECT id FROM queue_tasks
WHERE id = $1 AND locked_by = $2 AND lock_token = $3
FOR UPDATE
```

Only then does it run the guarded statement. The order matters: after a lock
wait PostgreSQL re-evaluates a statement's `WHERE` only if the blocker updated
the row, so a blocker that merely locked the row would leave the
`clock_timestamp()` check stale. The separate statement evaluates expiry after
the wait. The lock matches the ownership identity but not the expiry, so a
stale or fenced worker matches no row at once instead of queueing behind the
current owner. A guarded statement that matches zero rows means ownership is
lost (`SchedulerError::LostOwnership`). It never means success.

Ownership is scoped to the installation that issued the lease: every guarded
statement, and the lock statement that precedes it, also requires
`EXISTS (SELECT 1 FROM queue_installation WHERE id = $installation_id)`, the
id the claim read from the installation's one-row `queue_installation` table.
A lease from an installation with a different UUID therefore cannot drive the
original's rows, even on matching `(task_id, worker_id, lock_token)`; a clone
shares the original's UUID until it is rotated, as described below.

A clone of a schema or database — a logical copy via `pg_dump`/`pg_restore`, or a
physical copy such as a file-level copy of the data directory — copies
`queue_installation.id`, so leases from one copy would match transitions in the
other. Rotate it before any worker or lease-bearing caller uses the copy:
`UPDATE queue_installation SET id = gen_random_uuid();`. A restore to an earlier
point needs the same rotation, even when it is the only copy: rewinding rows can
reissue task ids and `lock_token` fences under the same UUID, so rotate the UUID
before a pre-restore lease can reach the restored database.

The lease is **hard**. Once `locked_until` passes, the old worker is stale even if
no reaper has touched the row yet. It can no longer heartbeat or finalize.

## Claiming Work

`store::claim` is a single statement:

1. Select due, claimable `queued` rows of one queue for the worker's registered
   task names, in `priority DESC, due_at, id` order, `FOR UPDATE SKIP LOCKED`, up
   to the batch limit.
2. Move them to `running`: `attempts + 1`, `lock_token + 1`,
   `locked_by = worker`, `locked_until = clock_timestamp() + lease`.
3. Insert one `queue_task_attempts` row per claim.
4. Return the claims.

The statement is atomic, so a claim and its attempt row commit together or not at
all. Concurrent claimers skip each other's locked rows, so a queued task gets one
owner.

A lease is only safe to use once its claim has committed. Rolling a claim back
also rolls back `lock_token + 1`, so the task's next claim issues the same token
again, and a lease kept from the rolled-back claim would match it if the same
worker made both. `store::claim` therefore requires an autocommit connection and
returns `SchedulerError::Config`, changing nothing, when diesel-async reports an
open transaction. It cannot see a transaction opened with raw SQL `BEGIN`, so
claiming inside one is unsupported. The worker claims in a short transaction of
its own and dispatches only after that commits. Enqueue and completion still
join the caller's transaction.

Rust then converts each claimed row on its own. A row that fails (a payload or
count written by direct SQL that the types reject, or a key in a database whose
identifier CHECK was dropped by hand) comes back in `ClaimBatch::poisoned`,
still leased, instead of failing the call. The worker dispatches the ready rows
first, then dead-letters the poisoned ones with `store::dead_letter` on a task
and connection of their own, so a slow dead-letter cannot spend a healthy row's
lease. Only one such task runs at a time per scheduler. A poisoned row that
task misses, or that a claim returns while it runs, stays `running` until the reaper requeues it,
and a later claim poisons it again until its attempts run out.

A scheduler serves the queues configured with `.queue(name, limit)` (by default
`default` at 16), each with its own permits. Each cycle, it claims from every
queue with a free permit, in configuration order, at most
`min(that queue's free permits, claim_batch_size)` tasks per queue. Limits apply
to each instance separately, so ten instances serving `bulk` at 4 can run 40
`bulk` handlers.

Workers claim only task names they have handlers for, from queues they serve.
Worker groups with different registrations can share one queue. Once shutdown
begins, a worker claims nothing more: its registry row reads `stopping`, and
the registry (`WorkerView::serves`) no longer counts it as serving any queue,
as for a lost row.

## Races

| Race | Result |
| --- | --- |
| Two workers claim one task | One locks and claims it; the other skips it. |
| Two producers enqueue one `task_key` | `ON CONFLICT DO NOTHING` waits for the first insert to commit; the second returns the existing task. |
| Worker ACKs after its hard lease expired | `BOUND` matches no live lease, so the transition returns `LostOwnership` before any lock; the worker cannot complete. A lock wait that crosses expiry ends in the bound's lock or statement timeout, a database error, and changes nothing. |
| Old generation ACKs after a reclaim | `lock_token` no longer matches; zero rows. |
| Heartbeat races the reaper | Either the heartbeat extends a still-valid lease, or the reaper requeues the expired row and the heartbeat matches zero rows. |
| Completion races the reaper | A transition starting after expiry matches zero rows; a transition that already holds the row lock keeps the row away from the reaper. |
| Release races lease expiry | A release starting after expiry matches zero rows; the reaper requeues the row and the attempt counts. |
| Reaper races a DB-contained transaction | The handler holds the task row via `lock_owned`; the reaper's `SKIP LOCKED` passes over it. If the handler is dropped, the server ends its idle session within the lease left at its last transition call after its last statement, which releases the row. |
| Two reapers select one expired task | One locks it; the other skips it. |
| Stale worker emits an outbox command | The outbox insert depends on the guarded completion CTE; no completed row means no outbox row. |
| Two task rows complete with one `command_key` | The second insert waits for the first transaction. If that commits, the second completion is `OutboxConflict` and rolls back; if it rolls back, the second inserts. |
| Replay while a very late worker is still running | Replay bumps `lock_token`, so the late worker's token is fenced. |
| Operator cancels a running task | The cancel clears the lease; the worker's next heartbeat or transition matches zero rows. See [Admin Actions](#admin-actions). |
| Cancel races a claim of the same task | The cancel skips the row the claim holds, then retries and cancels the now running task. |
| Cancel races a DB-contained transaction | The cancel skips the `lock_owned` row and returns `Busy` after 2 s, or `NotCancellable` once the handler has committed `done`. |
| Pause races a claim already in flight | A claim whose snapshot predates the pause may still take tasks; every later claim skips the queue. |
| Two bulk actions on one task name | Each batch skips the other's locked rows, so they split the work and no task is counted twice. |

## Leases and Heartbeats

Handlers hold no database connection by default. Each dispatched task runs two
futures concurrently:

- the handler;
- a lease keeper that briefly takes a connection every `heartbeat_interval`
  (default 20 s, at most a third of `lease_duration`) to extend `locked_until`.

The lease keeper gives up, cancels `ctx.cancellation`, and drops the handler
future when either:

- a heartbeat matches zero rows; or
- a local monotonic deadline passes: claim send time plus `lease_duration`,
  advanced on each successful heartbeat. This covers heartbeats that keep failing
  or hang, for example during a database outage.

The dispatch polls the lease keeper and forced-shutdown expiry before the
handler, so once the runtime has observed the deadline, a handler suspended
past it is dropped when it would next resume, not resumed. A segment already
running when the deadline passes is not preempted and runs to its next await. A
result the handler returns in the same poll as the deadline is dropped as a
lost lease, and the reaper recovers the task: a retry, or `dead` on its last
attempt.

The local deadline only makes the worker give up early. It never extends
ownership, and host clocks never decide validity. A claim whose response
arrives after that deadline starts no handler: the dispatch counts a lost lease
and leaves the task to the reaper.

`ctx.cancellation` is cancelled when worker shutdown begins, when the lease
keeper gives up, or when the dispatch ends. When the lease keeper gives up, the
handler future is dropped first and the token fires after, so the handler never
observes it; only work it spawned with a clone of the token does. A handler that
stops early because
shutdown began should return `TaskError::interrupted()`; its task is then
released without counting the attempt. Shutdown drops handlers still running at
`shutdown_timeout` and releases their tasks the same way. A release does not
count the attempt and has no limit, so `max_attempts` does not bound a handler
that hangs: it is released at every deploy and never reaches `dead`. Handlers
must put timeouts on their own awaits.

Cancellation is cooperative. Async code stops when its future is dropped or when
it observes the token. Blocking code, independently spawned work, and remote
requests already in flight cannot be recalled.

A DB-contained handler that called `lock_owned` holds its row lock for its whole
transaction, so every heartbeat's lock statement waits on it and the lease
cannot be extended meanwhile. The lease keeper returns at the local deadline
(`sent + lease`, never after the database's `locked_until`), and the worker then
drops the handler future, abandoning its transaction. In the runtime the whole
transaction, including its commit, must therefore finish within the lease. The
lease is checked when a transition runs, before the lock (`BOUND`) and again
after it. A direct
store caller that commits after `locked_until` still holds exclusive ownership,
because its row lock kept the reaper and every other worker away; it does not
roll back, provided no statement, lock wait or idle gap in its transaction
outlasted the lease left when it last called a transition (past that the server
cancels the statement or ends the session, and the transaction rolls back).
`lock_owned` refuses to run outside a diesel-async transaction.

Every transition (heartbeat, `lock_owned`, completion, completion with outbox,
retry, permanent failure and release) first runs `BOUND`, before it locks the
row. `BOUND` reads `locked_until - clock_timestamp()` from the row under the
lease's `lock_token`, without a lock, and sets `lock_timeout`,
`statement_timeout` and `idle_in_transaction_session_timeout` to it for the rest
of the transaction (`set_config(…, true)`; the caller's transaction, when the
transition runs inside one). Each value is whole milliseconds, rounded up, within
`1..=2147483647`, and a non-zero host value that is smaller is kept. A lease that
has expired, or has moved to another token, matches no row: nothing is set, and
the transition returns `LostOwnership` before any lock. Each statement and each
idle gap is therefore limited by the lease left at the call, so a transition
dropped mid-flight, whether waiting for a lock or idle between statements, has its
session ended by the server within two to three times that (for a completion: the
row lock's wait, the attempt-row lock's wait and the idle gap after it), which
releases the row. A
lock wait that reaches the end of the lease fails with the timeout, so it never
outlasts the lease.

Each heartbeat's transaction runs on a spawned task, so when the lease keeper is
dropped mid-heartbeat (the handler finished, or the local deadline passed) the
heartbeat still commits or rolls back, and never leaves an open transaction
holding the row lock. The worker's completion, retry, permanent failure and
release run the same way: the dispatch takes the connection, and only the
transition is spawned, so shutdown's final abort of the dispatch cannot abandon
it. The spawned heartbeat is bounded by the lease: within `BOUND`'s bounds, its
`lock_timeout` and `statement_timeout` are both the time left until the local
deadline, except that each keeps the session's value when the host set a smaller
non-zero one, so it never raises the host's timeouts. PostgreSQL applies
`lock_timeout` to each lock wait, and a statement can wait more than once, so
`statement_timeout` bounds each statement as a whole. Both accept at most
`i32::MAX` milliseconds (about 24.8 days), so for a longer lease the wait is
capped there instead. Once
its dispatch has ended (finished, lease lost, released, or dropped with the
scheduler future), it renews nothing: after taking the row lock it sees the
dispatch's token cancelled and rolls back. The token is checked once, between
the lock and the update, so a dispatch that ends in that window still gets one
last renewal, which delays the reaper by at most one lease. Graceful shutdown
does not cancel that token, so handlers keep their leases while they drain.

## Admin Actions

Cancel, bulk actions and pause are admin operations. They never take ownership
of a task, and nothing in the worker trusts them beyond what the ownership
predicate already enforces.

**Cancel against a running handler.** `store::cancel` moves the row to
`cancelled`, clears `locked_by` and `locked_until`, and closes the open attempt
as `cancelled`, in one statement. The worker learns of it through the fence:

1. The lease keeper's next heartbeat, within `heartbeat_interval`, matches zero
   rows. The handler future is dropped and `ctx.cancellation` fires.
2. The worker reads the task's status under its own `lock_token`. `cancelled`
   means an operator cancelled it: the worker logs at info and counts
   `tasks_cancelled_total`, not `leases_lost_total`. Any other answer is a lost
   lease, as before.
3. A handler that returns before that heartbeat gets `LostOwnership` from its
   completion, retry or failure, and the same check counts a cancellation.

Anything the handler already did stays done. A cancel followed by a replay
before the old worker's next heartbeat bumps `lock_token`, so that worker sees a
different generation and reports a lost lease.

**Cancel against a claim.** The cancel locks the row with `SKIP LOCKED`, so it
never waits. If a claim (or a DB-contained handler inside `lock_owned`) holds the
row, the statement changes nothing, and a lock-free read in the same statement
sees the task still `queued` or `running`. `store::cancel` then retries every
100 ms, for up to 2 s, before returning `Busy`. A claim is one short statement,
so a retry normally finds the task `running` and cancels it. If the claim
committed after the cancel's snapshot but before its lock, the cancel's row lock
sees the claimed version, but the snapshot cannot see the new attempt row. The
attempt is therefore closed with `INSERT … ON CONFLICT (task_id, lock_token) DO
UPDATE`, which finds the committed row anyway. A `lock_owned` transaction that
outlasts the 2 s gives `Busy`, and one that commits `done` first gives
`NotCancellable`.

**Bulk cancel against a claim or a replay.** Each batch is one READ COMMITTED
transaction of two statements, as bulk replay's is. The first locks candidates
with `SKIP LOCKED`. The second, in a later snapshot, rechecks that each is still
queued or running and not already in the action's membership, then closes the
attempts of running rows, cancels the rows and records the membership. A task a
claim or another resume changed between the two snapshots is therefore skipped
or cancelled correctly, never a unique violation
(`bulk::bulk_cancel_rechecks_membership_after_lock`).

**Pause against an in-flight claim.** A claim checks for a `queue_pauses` row
with `NOT EXISTS` inside its own statement. A claim whose snapshot was taken
before the pause committed can still take tasks from the queue; every claim
after that skips it, and `next_due_in` stops waking idle workers for its due
tasks. Running tasks, the reaper and releases are unaffected: a task that fails
or is reaped goes back to `queued` and waits. Resume deletes the row and sends
`NOTIFY queue_available`, so idle workers claim again at once.

**Bulk actions: the id bound and skipped rows.** `start_bulk` inserts the audit
row with `max_task_id`, the highest committed task id at that moment, and
`resume_bulk` then runs the batches. Every batch takes only rows with
`id ≤ max_task_id`, so a producer that keeps enqueuing the same name cannot keep
the action running forever; pause the queue or fix the producer to stop new
arrivals. A row with a lower id that commits later (a producer transaction that
was still open) can still be included. Each batch locks its rows
`FOR UPDATE SKIP LOCKED`, so two bulk actions on the same name split the work,
and a row locked by a handler or a claim is skipped. A batch can also come back
short when a row it found changed before it locked it. A short batch ends the
call with `BulkStop::ShortBatch`, which therefore does not prove that no
matching task is left: count again, or run the action again.

## Crash Recovery

A worker that dies leaves its task `running` until `locked_until`. Every scheduler
runs the reaper every `reaper_interval` in bounded `SKIP LOCKED` batches, on a loop
and a connection of its own (retention has another). It moves
expired rows back to `queued` with `due_at = statement_timestamp() + crash_retry_delay` (default
10 s, to avoid a tight crash loop), or to `dead` when `attempts` has reached
`max_attempts`. The open attempt row closes as `lease_expired`. A lease is
expired when `locked_until <= statement_timestamp()`. That cutoff is fixed for
the statement, so it bounds the index scan, and it is never later than the
`clock_timestamp()` an owner's own check reads. A lease that expires during the
statement waits for the next pass.

A panicking handler counts as a crash. The runtime does not finalize it, so the
reaper recovers it after the lease.

Each claim spends an attempt when it commits, before the worker dispatches the
handler. So expired leases alone can exhaust the budget: with `max_attempts` 1, a
worker that dies straight after its claim leaves a `dead` task with one
`lease_expired` attempt, and no handler ever started. A shutdown release is the
reverse: it gives the attempt back, so it can be repeated without limit.

## External Effects

`max_attempts` bounds claims that end in failure or expiry. It does not say how
often a remote effect happens:

| What happens | Attempt | Remote effect from that attempt |
| --- | --- | --- |
| The worker dies, or its lease expires, after the claim and before the handler's call | Spent | None |
| The handler fails before its call | Spent | None |
| The call succeeds and completion commits | Spent | One |
| The call succeeds, then the worker crashes, loses its lease or fails to commit | Spent | One, and a retry makes the call again |
| Shutdown releases the task before the call | Given back | None |
| Shutdown releases the task after the call | Given back | One, and the next claim makes the call again |

Add the attempts up and a task can end `dead` with no effect at all, or `done`
with several. An operator can also cancel a task before or after its call. So:

- monitor `dead` tasks (`tasks_dead_total`, `queue_stats`), because nothing
  retries them. Replay the ones whose effect must happen. Replay runs the handler
  again with the same `task_key`, whether or not the effect already happened;
- deduplicate at the receiver, as below, because a retry or a replay cannot know
  whether the last call arrived;
- once completion and an outbox command commit together, the task is finished and
  the relay owns delivery. The command waits until the relay sends it, and the
  relay can send it more than once.

Fencing protects PostgreSQL state, not remote systems. This is a valid history:

1. Worker A calls a remote API, and the remote accepts.
2. Worker A crashes, or loses its lease, before recording completion.
3. The reaper requeues the task, and worker B makes the same call again.

So:

- a non-idempotent external effect needs deduplication on the receiving side,
  keyed to the logical effect. Pass `ctx.task_key` as the remote idempotency
  key, with the effect's name if a task has more than one effect. It is stable
  across retries and replay.
- fencing is a different guarantee. Where the remote supports ordered
  conditional writes, also pass `ctx.lease.lock_token` as a fencing token: a
  receiver that keeps the highest token it has seen rejects a stale write from
  an earlier owner. It does not deduplicate. Worker A's call with token 1 and
  worker B's retry with token 2 both pass the fence.
- `lock_token` is ordered only within one task row. A `task_key` can be reused
  once retention has deleted its row, and the new row's tokens start again, so
  scope a remote fence to the task id (`ctx.lease.task_id`), not to the
  `task_key`.
- without remote deduplication, duplicate external effects remain possible.

## PostgreSQL-Contained Effects and the Outbox

When all business effects are writes in the same database, the handler opens a
transaction, calls `store::lock_owned`, performs the writes, and calls
`store::complete` before committing. Either both commit or neither does. The
runtime's own completion attempt afterwards matches zero rows, sees that this
lease generation already completed the task, and does nothing.

To hand work to another system, `store::complete_with_outbox` inserts the outbox
command, keyed by the task row, with its topic, payload and pending rows in the
same guarded statement as completion. A `command_key` already in the outbox is
`OutboxConflict`, and the completion rolls back. The application's relay
publishes at-least-once, and receivers deduplicate by `command_key`.

## Producers and the Idempotency Horizon

Producers can enqueue concurrently. `task_key` uniqueness gives one logical task
per key, and a duplicate returns the existing task. Enqueue inside the producer's
own transaction to make the domain change and the task atomic. Use
`READ COMMITTED`: the duplicate path re-reads the committed winner.

`READ COMMITTED` is a host requirement for every direct store caller. The
transitions' recheck after a lock wait, `ensure_job`'s recreate-on-delete and
claim all rely on it; under `REPEATABLE READ` they fail safely with a `40001`
serialization error rather than their documented outcome. The materializer
enforces `READ COMMITTED` itself.

A key stays reserved while its row exists, so retention is the idempotency
horizon: `Retention::done` for `done` tasks, and `Retention::dead` for `dead` and
`cancelled` ones (30 days each by default). A key can be reused once cleanup has
deleted its row.

With the `cron` feature, every scheduler also materializes due schedules, at
most once per `max_poll_interval`, on a task and connection of its own, so a
lock on a schedule table never delays claims. It locks one schedule row with
`SKIP LOCKED`, inserts the occurrence with a deterministic `task_key`, and
advances the cursor in one transaction. The pool closes a connection whose
transaction was cut off by shutdown, which frees the schedule row that other
schedulers would skip. If the connection survives, the server ends it: the
transaction sets `idle_in_transaction_session_timeout` to 30 s. It also sets
`lock_timeout` and `statement_timeout` to 30 s, keeping a stricter host value,
so a held table lock fails the run, which sets `Degraded`, instead of stalling
it.

## Ordering and Fairness

The claim order (`priority DESC, due_at, id`) is a preference, not a guarantee.
`SKIP LOCKED` lets a worker take a lower-ranked row while a higher one is locked.
Handler durations reorder completion. Future tasks are never claimed before
`due_at`, measured in database time.

Priority orders tasks only within a queue. Sustained high-priority load can
starve lower priorities in the same queue. Queues handle starvation: each has its
own handler limit, so a busy queue cannot take another queue's slots. Put work
that must not starve in its own queue.

There is no priority ageing. An `ORDER BY` that depends on the current time
defeats the claim index, so every claim would sort all due rows. Periodically
promoting old rows instead rewrites them, and loses the priority the producer
chose.

## Wakeups and Polling

Polling is authoritative. `LISTEN/NOTIFY` only reduces latency:

- enqueue sends `NOTIFY queue_available` on commit when it inserts a task;
- an idle worker waits for the first of: a notification, the next `due_at`
  among its task names in queues with a free permit (database time), or
  `max_poll_interval` (default 1 s);
- scheduled tasks and retries become due with no notification, through the
  next-`due_at` wait;
- a due task that a claim skips because another transaction locks its row is
  retried after `max_poll_interval`, not every 10 ms;
- a receiver task owns the pooled `LISTEN` connection and reads it
  continuously. Each `queue_available` notification wakes the loop, and a burst
  while the loop is busy is one wakeup. It ignores other channels, so a host
  that listens on pooled sessions gives the scheduler a pool of its own: the
  receiver would consume the host's notifications while it holds the session;
- the loop claims only once `LISTEN` is in effect, so a task enqueued after the
  claim's snapshot is notified;
- if the listening connection fails, the worker keeps polling and re-listens on
  the next loop;
- on shutdown, or when the run future is dropped, the receiver runs
  `UNLISTEN queue_available` (never `UNLISTEN *`) before the connection returns
  to the pool.

### Timeout contract

Every wait the worker runtime makes has one of the bounds below, while PostgreSQL
answers (see the scope after the table). **No operation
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

Every bound above holds while PostgreSQL answers. A connection whose server or
network goes silent is bounded only by TCP, so the connection URL should set
`tcp_user_timeout` (seconds, Linux only; libpq-based tools read milliseconds) and keepalives (the README's
[Install](../README.md#install) has a working URL). The listener's `UNLISTEN` has
the same bound. Until the OS reports the connection dead, an awaited claim cycle
stays pending and health keeps its last value. A write whose commit got no answer
is ambiguous, and ownership and the reaper recover it. No bound covers a stalled
backend whose socket stays alive: neither TCP setting fires, and a statement
timeout fires only while the backend runs, so a query or `UNLISTEN` can wait
indefinitely. No client deadline is added.

A top-level `replay`, bulk cancel and replay batch, `pause_queue`/`resume_queue`,
`start_bulk`'s insert, `resume_bulk`'s lookup and the schedule actions set
`lock_timeout`, `statement_timeout` and `idle_in_transaction_session_timeout` to
30 s in its transaction, keeping a stricter non-zero host value, so a dropped
replay's session ends and releases its row locks; a nested `replay` call leaves
the caller's outer timeouts alone.

Retention's task deletes and outbox cleanup run in separate bounded
transactions: each task batch commits before the outbox window runs, so a
failing or timed-out outbox cleanup is logged and counted
(`pg_task_scheduler_cleanup_failures_total`) and never rolls back the task
deletes. The outbox statement scans at most one `batch_size` window, advanced
by a cursor, so an old pending backlog cannot make it scan unbounded.

## Capacity and Operations

- **Connection pool:** each scheduler permanently holds one connection for
  `LISTEN`. Claims, heartbeats, finalization, reaping, retention, the worker
  registry, dead-lettering and DB-contained handlers take short-lived connections.
  The reaper, retention, the registry, dead-lettering and, with `cron`, the
  materializer each run on a task of their own, so a stalled database can hold
  all of them at once. Each scheduler needs a connection for each of `LISTEN`,
  the claim loop, the reaper, retention, the worker registry, dead-lettering
  poisoned rows and, with `cron`, the materializer, plus up to the sum of queue
  limits for heartbeats and finalization. So size
  `max_size ≥ sum of queue limits + 6` per scheduler sharing the pool, or + 7
  with `cron`. On top of that, a handler that finishes
  while its heartbeat transaction is still in flight briefly holds a second
  connection, and its finishing update waits on that transaction's row lock
  anyway. Add whatever handlers and the host take. If DB-contained handlers
  share an undersized pool, heartbeats wait for connections until local
  deadlines drop the handlers. Deadpool's default `max_size` is 2 × the logical
  CPU count (4 on a 2-vCPU host), well below the 16 + 6 = 22 that the default
  queue's limit of 16 needs (23 with `cron`).
  At most one dead-letter task runs at a time; rows poisoned while it runs stay
  `running`, and the reaper recovers them after their lease.
- **Sizing:** the handlers needed across all instances are about arrival rate ×
  average handler duration (Little's law). Each instance's limit is that number
  divided by the instance count, times 1.5 to 2 for bursts and retries. Keep
  (instances × pool `max_size`) under PostgreSQL's `max_connections`, with room
  to spare. Queue layout, health signals and deploy advice are in the README's
  [Running Queues](../README.md#running-queues).
- **Lease duration:** keep it well above pool wait plus database latency, and
  above the longest DB-contained transaction. A database outage longer than the
  lease lets another worker start the task.
- **Timeouts:** configure `statement_timeout` and `lock_timeout` on pool
  connections. Queue statements are short. The worker's heartbeat bounds its
  own transaction by the time left on its lease, but never raises a stricter
  value the host set.
- **Retry storms:** exponential backoff with jitter spreads correlated failures.
  `crash_retry_delay` does the same for crash loops.
- **Table health:** every claim, heartbeat, retry, and finalization updates the
  task row. Monitor autovacuum, dead tuples, index bloat, and cleanup throughput.
  Partitioning is a later, measured step.
- **Backlogs:** the reaper and retention each loop in bounded batches on a task
  and connection of their own, so neither blocks claiming and retention, or a
  lock on a table it deletes from, never delays lease recovery. Sustained input above
  capacity still grows `queued`. Watch `store::queue_stats`.

## Failure Semantics

| Failure | Result |
| --- | --- |
| Producer crashes before commit | Neither the task nor its domain changes are visible. |
| Producer times out after commit | Retrying with the same `task_key` returns the existing task. |
| Worker crashes before claim commit | The claim rolls back; the task stays `queued`. |
| Worker crashes after claim | The lease expires; the reaper requeues the task or marks it `dead`. |
| Claim committed but the response was lost | The task stays `running` with no live handler; the reaper recovers it after expiry. |
| Dead-lettering a poisoned row fails, is busy with another batch, or shutdown aborts it | The row stays `running`; the reaper requeues it after expiry, and a later claim poisons it again until its attempts run out. |
| Completion committed but the response was lost | The task is `done`; nothing re-runs it. |
| PostgreSQL unavailable | No transition happens; claim errors (and, with `cron`, materialize errors) set `Degraded`, even before the first reap pass has reported; reap errors also set `Degraded`, and persist until a reap succeeds; heartbeat and cleanup failures do not affect health. A worker with no free handler slot in any queue runs no claim cycle so it keeps its last claim result. A materializer run or a reap pass reports as soon as it ends. Workers retry without inventing local state. |
| Graceful shutdown with handlers still running | Shutdown cancels every `ctx.cancellation` and drains for up to `shutdown_timeout`. A handler that returns `TaskError::interrupted()`, or is still running at the timeout and is dropped, has its task released: back to `queued`, due at once, the attempt not counted. If the handler was dropped while a `COMMIT` that includes the completion was on its way, PostgreSQL may still commit it: the task is then `done` and is not released. Shutdown stops waiting for a release not finished within 5 s more (the database is unreachable, or a dropped DB-contained transaction still holds the row lock). The release keeps running on its own task, bounded by the lease left; if it fails, the reaper recovers that task after the lease, and the attempt counts. The server ends a dropped transaction's idle session within the lease left at its last transition call after its last statement, which releases the lock. |

## Validation Status

### Automated tests

The integration suite covers every requirement of the
[testing contract](SchedulerDesign.md#testing-contract). It also covers:
heartbeats while a handler holds the row lock, replay followed by a reclaim,
notification and next-due wakeups, shutdown without detached work, and shutdown
release: an interrupted handler, a handler still running at `shutdown_timeout`,
and a release blocked behind a dropped transaction's row lock. For admin
actions it covers a cancel against a running worker
(`cancel::worker_drops_cancelled_handler_and_counts_cancellation`) and a held row
lock (`cancel::cancel_locked_row_is_busy`), bulk actions racing producers and
each other (`bulk::cancel_matching_ignores_tasks_enqueued_after_it_started`,
`bulk::concurrent_bulk_cancels_split_the_work`), and pause against claims,
retries and wakeups (`tests/pause.rs`). The race between a cancel's snapshot and
a claim's commit is argued above, not tested: it cannot be forced
deterministically.

Pool exhaustion inside one process is covered by
`worker::an_exhausted_pool_reports_degraded_within_stall_timeout` and
`worker::stalled_background_work_leaves_room_for_healthy_work`. No test kills a
process or stops PostgreSQL.

### Staging observation, 2026-12-16

[`example-app/examples/recovery.rs`](../example-app/examples/recovery.rs) does both. It
runs two worker processes and a deduplicating receiver against a disposable
PostgreSQL container, interrupts them one way at a time, and then accounts for every
task, attempt, command and effect. It is run by hand; its header has the commands. CI
compiles it and tests how it judges the samples, but never runs the exercise.

One run, at commit `2ddd4c7`, passed all 34 of its checks. It took 28 minutes on one
Linux machine with PostgreSQL 18.3.

| Setting | Value |
| --- | --- |
| Load | 20 tasks a second, with 20 s at 40 a second; 50 ms handlers; 1 KiB payloads; one outbox command for each task |
| Workers | two processes, each with 4 slots and a Deadpool of 16; `cron` on, with no schedules |
| Timing | lease 30 s, heartbeat 10 s, reaper 20 s, crash retry 10 s, `tcp_user_timeout` 30 s |
| Outbox | retention 60 s, `batch_size` 1,600; 8,000 overdue published rows and 100 old pending ones at the start; 100 new commands delivered but not acknowledged |
| Between cases | at least 180 s of steady load |

Steady limits were an oldest due age under 5 s and a 95th percentile from enqueue to
completion under 2 s. Detection was allowed 60 s, and the return to steady 120 s.

| Interruption | Detected after | Steady again after restoring | Seen |
| --- | --- | --- | --- |
| Worker killed (`SIGKILL`) after its claim, before any effect | 44.6 s, as `lease_expired` | at once | The other worker ran attempt 2. One effect. |
| Worker killed after the receiver applied the effect | 40.6 s, as `lease_expired` | at once | The receiver got the key twice and applied it once. |
| Worker frozen (`SIGSTOP`) past its lease, then resumed | 30.7 s, as `lease_expired` | at once | The other worker finished the task. The resumed one dropped its handler and went on with new work. |
| PostgreSQL killed for 46 s with work in flight | 0.04 s, as `Degraded` on both workers | 18.7 s | The 5 tasks in flight ran again after their leases. Both workers recovered without a restart. At worst 875 tasks were queued and the oldest had been due for 6.4 s. |
| A worker's pool held until an acquire timed out | 30.0 s, as `Degraded` | 0.9 s | The other worker carried the load. The first finished new work without a restart. |
| Task out of attempts, then `queue::replay` | 2.0 s, in `queue_stats` | 0.9 s | No effect before the replay, one audit row, one effect after it. |

- **Reconciled:** 32,309 enqueued keys were the 32,309 stored tasks, all `done`. Of
  32,320 attempts, each was closed and no stale owner completed one. 32,316 effects
  arrived and 32,309 were applied, one for each task. Every command arrived, the 200
  held back included, and none was applied twice.
- **Steady load:** the 95th percentile from enqueue to completion was 60 ms. The 8,000
  overdue rows were gone in 40 s, and the queue's tables and indexes reached 65 MiB.

What it does not show:

- Capacity. The load was far below what two workers can do, and the workers, the
  receiver and PostgreSQL shared one machine.
- A commit whose reply was lost. 901 enqueues failed during the outage and succeeded on
  a retry with the same key, but none of the failed calls had committed.
- A network that goes silent, where `tcp_user_timeout` is the only bound. The killed
  server refused connections at once, so the outage was detected at once.
- Failover, restore, days of load, or process loss at random points in a handler.

Measure those with the host's PostgreSQL version, pool sizing, payload sizes, and
retention policy before relying on a capacity figure.
