# PostgreSQL Task Queue Design

This document is the design of the crate's queue: its invariants, data model,
state machine, transitions, worker runtime and configuration, and the reason for
each choice. It is self-contained. [Concurrency Model](Concurrency.md) explains
the races, fencing and failure behaviour in detail, and
[Review decisions](ReviewDecisions.md) records what changed after the
pre-release reviews.

## Scope

The crate is an embeddable Diesel/Tokio library. It is not a standalone service.
The optional `pg_task_scheduler_admin` crate adds an admin UI that is either
mounted in the host application or run as its own `pg-task-admin` server; its
decisions are recorded in [Admin UI decisions](AdminUI.md). A single PostgreSQL
database is the system of record for task state, scheduling, retries, ownership
and completion. There is no clustering, consensus, or multi-database
coordination. PostgreSQL high availability can be added without changing the
queue protocol. The minimum supported version is PostgreSQL 14, which reached
end of life upstream on 2026-11-12.

Producers are:

- application code calling `enqueue` (immediate or scheduled);
- the optional `cron` materializer, which turns recurring schedules into queue
  tasks.

The crate's API is the only supported writer of the scheduler's tables. The one
exception is the documented relay statements: the outbox poll and the delete of
pending rows. The DDL enforces each row's shape; the crate's statements keep the
lifecycle across rows (one open attempt for a running task, and a command's
topic, payload and pending rows). Direct SQL may read, but must not insert or
transition tasks, attempts or outbox rows. Producers in other languages are
unsupported in 0.1.0, and there is no import validation.

## Invariants

Everything below rests on these rules:

1. PostgreSQL decides ownership and timing. Every persisted time is
   `TIMESTAMPTZ`, and a host clock never decides whether a task is due or a
   lease is valid.
2. `task_key` is stable across every retry and replay of one logical
   operation. It is the idempotency key for once-per-task external effects.
3. `lock_token` increments on every claim and every replay, and is never
   cleared, so it names one ownership generation.
4. Every worker-owned mutation first bounds its transaction by the lease left
   (`BOUND`, which is lost ownership at once for an expired lease), then locks
   its task row, then checks `status`, `locked_by`, `lock_token` and the hard
   lease in a new statement. A guarded
   statement that matches zero rows means lost ownership, never success.
5. Every transition out of `running` clears `locked_by` and `locked_until`.
6. PostgreSQL-contained effects can commit in the same transaction as the
   `done` transition, and an outbox row is written only by a guarded
   completion.
7. `LISTEN/NOTIFY` only reduces latency, and its notifications carry no
   payload. Polling is authoritative.
8. Claims and maintenance run as bounded statements and batches.
9. Terminal rows have an explicit retention, and a `task_key` is reserved for
   exactly as long as its row exists.
10. No network call is made while a transaction or task row lock is held. The
    exception is PostgreSQL-contained work, which is itself the transaction and
    must be short.

`READ COMMITTED` is enough, and the materializer requires it. Correctness comes
from row locks, `SKIP LOCKED`, unique constraints and the ownership predicate,
not from `SERIALIZABLE`.

## Data Model

`0001` first checks that the database is UTF8, and fails otherwise. It then
creates `queue_is_identifier(text)`, the identifier rule of
[Rust Boundaries](#rust-boundaries) in SQL. Every identifier column has a CHECK
that calls it, named `<table>_<column>_identifier`. Plain-text columns such as
`operator`, `reason`, `label` and `last_error` have none.

### `queue_tasks`

There is one row per logical task. It holds the identity (`id`, `task_key`), the
immutable handler name (`task_name`), the logical `queue` (default `'default'`;
workers run each queue with its own concurrency), the scheduling fields
(`priority`, `due_at`), the attempt budget (`attempts`, and `max_attempts`, at
least 1), the ownership fields (`locked_by`, `lock_token`, `locked_until`), and
timestamps.

`status` is `TEXT` with a CHECK for `queued | running | done | dead |
cancelled`. Two row CHECKs enforce the state shape:

```text
running                  ⇔ locked_by and locked_until are set
done | dead | cancelled  ⇔ completed_at is set
```

`due_at` is `queue_timestamptz`, which is finite and below chrono's limit, so
PostgreSQL's `infinity` and `-infinity` never reach a claim. `task_key`,
`task_name`, `queue` and `locked_by` have identifier CHECKs
(`queue_tasks_task_key_identifier` and so on); `locked_by` may still be NULL.

`lock_token` is never cleared. It increments on every claim and on every replay,
so it identifies one ownership generation.

`queue_task_payloads (task_id, payload)` holds each task's immutable input.
Enqueue and the materializer insert the task and payload in one statement. The
`NOT DEFERRABLE` reverse key `queue_tasks_payload_fk` requires every task to have
its payload, and deleting a task cascades to its payload.

`queue_task_errors (task_id, last_error)` holds the optional latest error: no row
means no error. Retry, fail and reap upsert it; replay deletes it. Deleting a task
cascades to both relations.

The claim and due indexes lead with `queue`:

| Index | Serves |
| --- | --- |
| `queue_tasks_claim_idx (queue, priority DESC, due_at, id) WHERE queued` | claim |
| `queue_tasks_due_idx (queue, due_at, id) WHERE queued` | next-due wakeup (the global due counts in `queue_stats` are a full scan) |
| `queue_tasks_expired_lease_idx (locked_until, id) WHERE running` | reaper |
| `queue_tasks_terminal_cleanup_idx (completed_at, id) WHERE done/dead/cancelled` | retention; the admin Completed list and overview done counts |
| `queue_tasks_failed_idx (status, completed_at DESC, id DESC) WHERE dead/cancelled` | admin Failed and Cancelled lists; overview dead counts and failure groups |
| `queue_tasks_failed_name_idx (task_name, status, completed_at DESC, id DESC) WHERE dead/cancelled` | bulk replay; Failed and Cancelled lists filtered by name |

The last two are partial on `dead`/`cancelled`, so enqueue, claim and completion
never maintain them. `queue_task_attempts` has no index beyond its primary key
`(task_id, lock_token)`, which serves every lookup by task, and
`queue_task_attempts_started_idx`: closing an
attempt sets `finished_at`, `outcome` and `error`, and an index on any of them
would make every close a non-HOT update that writes all of the table's indexes (`performance::attempt_close_stays_hot_eligible`). The overview's
failed-attempt groups read the newest attempts through
`queue_task_attempts_started_idx`.

### `queue_task_attempts`

Each claim inserts one row with `attempt_no`, `lock_token`, `worker_id` and
`started_at` in the same statement as the claim. Completion, retry, permanent
failure, release, the reaper and an operator's cancel close it with
`finished_at`, an `outcome` (`done | retry | dead | lease_expired | released |
cancelled`), and `error`. Rows cascade when their task is deleted by retention.

The primary key is `(task_id, lock_token)`, with an index on
`(task_id, attempt_no)`. Two CHECKs hold the row's shape: `attempt_no >= 1`, and
`(finished_at IS NULL) = (outcome IS NULL)`, so an attempt is open with neither
or closed with both. A third CHECK, `queue_task_attempts_error_on_failure`,
allows an `error` only on `retry`, `dead`, `lease_expired` and `cancelled`, so an
open, `done` or `released` attempt has none. Closing matches only an open
attempt, so an attempt closes once; closing a closed one is `Invariant`.
A task import must write a running task's open attempt; the reaper and cancel
repair a missing one. `worker_id` has the identifier CHECK
`queue_task_attempts_worker_id_identifier`.

### `queue_outbox`

Commands emitted by a successful completion: `(id, task_id, command_key,
created_at)`. `task_id` is the task row that emitted the command and is unique, so
a task row emits at most one command. It has no foreign key: task retention is
independent of the outbox's, and identity values never repeat, so the column
stays unique after the task is deleted. A key reused after retention is a new task
row and emits its own command. `command_key` is globally unique; completion
inserts with `ON CONFLICT (command_key) DO NOTHING`, and a key already present is
`SchedulerError::OutboxConflict` rather than a silent deduplication. `CommandKey`
allows at most 2048 bytes, a margin below PostgreSQL's B-tree entry limit of
about 2704 bytes, so the unique index can hold every key the type accepts, and
`queue_outbox_command_key_length` holds the column to 1 to 2048 bytes too. The
command and its `created_at` are written once; no publication time is recorded.

`queue_outbox_topics (outbox_id, topic)` and `queue_outbox_payloads (outbox_id,
payload)` are key-and-fact relations: every command has exactly one of each.
Completion writes the command, its topic, payload and pending rows in one
statement, and the `NOT DEFERRABLE` reverse keys `queue_outbox_topic_fk` and
`queue_outbox_payload_fk` reject a command without them. Both cascade from
`queue_outbox`. `topic` has the identifier CHECK
`queue_outbox_topics_topic_identifier`.

`queue_outbox_pending (outbox_id)` is an optional key-and-fact relation: a row
exists exactly while the command awaits a relay. The relay polls through
`queue_outbox_pending_pkey`, joins the topic and payload, delivers, and publishes
by deleting the pending row in the same transaction. Outbox stats count and age
the pending rows through their join to `queue_outbox`.

`queue_outbox_created_idx (created_at, id)` serves retention. Published rows are
kept this long after creation, once published; cleanup deletes only expired rows
with no pending row, so a pending command survives however old it is.

### `queue_admin_actions`

The audit trail for administrative actions: one row per replay, cancel, pause,
resume or schedule delete, however many tasks it changed. It holds the action,
the filter of a bulk action (`task_name`, `queue`, `error_filter`,
`last_error_filter`), `max_task_id` (the bulk id bound), a schedule action's
`job_id` and `schedule_name`, `operator`, `reason` and `at`. A row never changes
after its insert, and nothing deletes one. A single replay or cancel names its task in `task_id`
(`affected = 1`) and has no membership rows; `UNIQUE (id, action, bulk)` is the
target of `queue_admin_action_tasks`' foreign key.

A CHECK fixes the shape of each action:

| Action | Carries |
| --- | --- |
| queue pause, resume | `queue` only |
| schedule pause, resume, delete | `job_id` and `schedule_name` only, with no foreign key, so a deleted schedule keeps its record |
| single replay or cancel | `task_id`, `task_name` and `queue`; `task_id` names its task, and it has no `queue_admin_action_tasks` row |
| bulk replay or cancel | `task_name` and `max_task_id`, optionally `queue`; a bulk replay always has `error_filter` (`any`, `missing` or `exact`), and `last_error_filter` exactly when it is `exact`; a bulk cancel has neither |

`task_name`, `queue` and `schedule_name` have identifier CHECKs, which a NULL passes.

### `queue_admin_action_tasks`

One row per task a bulk replay or cancel changed: `action_id`, `action`,
`task_id` and `bulk`, with primary key `(action_id, task_id)`. The statement
that changes the task inserts it, so the audit cannot drift from what was
applied. Membership rows are bulk-only: `bulk` is `true`, and the composite
foreign key `(action_id, action, bulk)` to `queue_admin_actions (id, action,
bulk)` binds the row to a bulk replay or cancel action (`action` is CHECKed to
those two). There is no foreign key to the task, so the audit outlives task
retention.

A bulk batch skips the tasks its action already changed, so an action changes
each task at most once, and `store::resume_bulk` continues an action with the
same guarantee. An action's `affected` is its count of rows, read up to the
admin UI's count cap. `queue_admin_action_tasks_task_idx (task_id, action_id)`
lists the actions that changed a task.

### `queue_pauses`

One row per paused queue: `queue` (primary key) and the `action_id` of the
pause action that created it. A composite foreign key `(action_id, action,
queue)` to `queue_admin_actions (id, action, queue)`, with `action` fixed to
`'pause'`, ties the row to a pause action for the same queue. The operator,
reason and time are the action's, read by a join. Claims and the next-due wakeup
skip a queue with a row, reading it by `queue` alone. `queue` has the identifier
CHECK `queue_pauses_queue_identifier`.

### `queue_workers`

The display-only worker registry: one row per running scheduler, written by the
worker itself (see [Worker Runtime](#worker-runtime)). Nothing in claiming,
ownership or health reads it. `queue_workers` holds `worker_id`, `started_at`,
`last_seen_at` and `lost_after`. `lost_after` is
`statement_timestamp() + 3 × registry_interval` at each write, so a reader can tell a lost
worker without knowing the worker's configuration. The same statement writes
`last_seen_at` and `lost_after`, establishing `last_seen_at < lost_after`.

Exactly one `queue_worker_statuses (worker_id, status)` row holds each worker's
status. A `NOT DEFERRABLE` reverse foreign key from `queue_workers` rejects a
worker without its status; the upsert's first statement writes both through a
CTE. Optional `queue_worker_labels (worker_id, label)` and
`queue_worker_errors (worker_id, last_error)` rows exist only while those
observations are present.

Three more child tables hold what the worker serves:

- `queue_worker_queues (worker_id, queue)`: `slot_limit ≥ 1` and `in_use`
  between 0 and `slot_limit`;
- `queue_worker_queue_finishes (worker_id, queue)`: the optional
  `last_finished_at` for that queue;
- `queue_worker_task_names (worker_id, task_name)`: one row per task name the
  worker has a handler for.

Every `worker_id`, `queue` and `task_name` in the registry tables has an
identifier CHECK. All these relations cascade from `queue_workers`, so pruning
and removal delete every observation with the worker.

Each write synchronizes all these rows and removes optional rows whose values
are no longer reported. Whether a queue is paused is not stored here:
`store::workers` reads it from `queue_pauses` when it lists the workers, so it
is always current. `store::workers` is one statement: it joins the status,
label and error, and subqueries aggregate each worker's queues and finishes as
JSON and its task names as an array. One statement snapshot therefore covers
the whole registry at any isolation level, inside a caller's transaction too.

### `scheduler_jobs` (`cron` feature)

Recurring definitions: a unique schedule `name` (`ScheduleName`), the
`task_name` each occurrence runs (several schedules may share one), the cron
expression, the payload template (`job_args`), `max_attempts ≥ 1`, the queue,
and timestamps. `name`, `task_name` and `queue` have identifier CHECKs
(`scheduler_jobs_name_identifier` and so on). `updated_at` is changed by
`ensure_job` (on every call, even one that changes nothing) and definition
updates, never by the materializer or `reschedule`.

`scheduler_job_cursors (job_id, next_run_at)` holds each schedule's cursor: the
next occurrence to materialize. `next_run_at` is `queue_timestamptz`.
`scheduler_job_cursors_due_idx (next_run_at)` finds due schedules. A job
imported by SQL needs its `scheduler_job_cursors` row, or it is invisible to
`jobs::get` and `jobs::list` and never materialized.

`scheduler_job_pauses (job_id, paused_at)` holds one row per paused schedule.
`scheduler_job_rejections (job_id, diagnostic)` holds one row per schedule the
materializer cannot run, with the error as its nonblank `diagnostic`. A pause is
an operator's; a rejection is the materializer's, and the two are independent.
There is no rejection time: nothing reads one, and the error log carries it. All
three cascade from `scheduler_jobs`, so deleting a schedule deletes its cursor,
its pause and its rejection.

None of these tables is part of the queue protocol. A schedule only produces
`queue_tasks` rows (see [Recurring Schedules](#recurring-schedules)).

## Normal Form

The schema is in sixth normal form (6NF): a relation holds a key and one fact.
Several facts share a relation only when splitting them would lose one of these:

- a **CHECK that its writers establish**: one statement writes every column the
  CHECK relates, so the order or shape is true by construction;
- a **guard** that one statement reads under one row lock;
- a **candidate key**.

Every other grouping is an explicit exception below, with its reason. Optional
facts are rows of their own relation, and multi-valued facts are relations keyed
against repeats. A pause is therefore a row in `queue_pauses` or
`scheduler_job_pauses`; a worker's queues and task names are keyed rows, not
JSONB or arrays.

No ordering CHECK is kept unless its writer establishes it. The worker sighting
CHECK qualifies because one statement writes both columns. The task
`created_at <= updated_at` and worker `started_at <= last_seen_at` checks do not:
their columns are written by different statements under a wall clock that can
step back. Likewise, `ensure_job` samples `db_now` before it can wait on a
competing insert, so it can write an `updated_at` earlier than the winner's
`created_at`. Those timestamp groupings are recorded exceptions instead.

A task's payload is a key-and-fact relation, `queue_task_payloads`, not a column
of its mutable state. Each enqueue writes a second row and primary-key entry;
each claimed task costs one primary-key probe to read the payload. Its optional
last error is likewise a row in `queue_task_errors`: each retry, fail and reap
writes or replaces that row and its primary-key entry, and replay deletes it.
Readers use primary-key joins and error probes; `Missing` is `NOT EXISTS`, while
`Exact` is `EXISTS` with the text comparison. Claims, heartbeats and transitions
write narrower `queue_tasks` tuple versions, and retention cascades to both
relations.

JSONB documents (task payloads, job arguments, outbox payloads) are opaque values
at the scheduler boundary; the normal form claims nothing about their internals.

| Grouping | Kind | Reason |
| --- | --- | --- |
| `queue_tasks.queue`, `priority`, `due_at` (the claim index) and `task_name` (the claim predicate and the failed-task indexes) beside the state | **Exception (user): the claim's access path** | An index or a per-row predicate cannot span relations. The claim would join on every candidate. |
| `queue_tasks.created_at`, `updated_at` | **Exception** | Row times with no order their writers establish |
| `queue_task_attempts.attempt_no`, `worker_id`, `started_at` beside the close columns | **Exception** | The attempt's opening facts, written once by the claim |
| `queue_outbox.created_at` beside the command | **Exception** | Written once with the command; the retention index reads it |
| `queue_admin_actions.operator`, `reason`, `at` beside the target | **Exception** | The audit's who, why and when, written once |
| `queue_workers.started_at` beside the sighting | **Exception** | Written once, at the first registration |
| `scheduler_jobs`' definition, with its `created_at` and `updated_at` | **Exception (user)** | `ensure_job` replaces it whole, and `updated_at` dates it whole |
| `queue_tasks` state: `status`, `attempts`, `max_attempts`, `locked_by`, `locked_until`, `completed_at` | Rule: CHECK | The state CHECKs, all written by each transition's one statement |
| `queue_tasks.lock_token` with `locked_by` and `status` | Rule: guard | The ownership guard reads them under the row lock |
| `queue_tasks.task_key` | Rule: key | Candidate key, and enqueue's `ON CONFLICT` target |
| `queue_task_attempts` `finished_at`, `outcome`, `error` | Rule: CHECK | Written by the close's one statement (#9) |
| `queue_outbox.task_id`, `command_key` | Rule: key | Candidate keys: one command per task row, and completion's `ON CONFLICT` target |
| `queue_outbox_topics`, `queue_outbox_payloads` | key-and-fact | One topic and one payload per command, required by reverse keys |
| `scheduler_job_rejections` | key-and-fact | A rejected schedule and its diagnostic |
| `queue_installation` | key-and-fact | The singleton key holds exactly one row; its one fact is the installation's UUID that every lease carries |
| `queue_admin_actions` target columns, `task_id` and `bulk` | Rule: CHECK, key | The shape CHECK, and the membership key's discriminator |
| `queue_worker_queues.slot_limit`, `in_use` | Rule: CHECK | `in_use <= slot_limit`, written in one statement |
| `queue_workers.last_seen_at`, `lost_after` | Rule: CHECK | Written in one statement |

The schedule cursor, the pause's operator, reason and time, and a bulk action's
running count are relations of their own or derived. Every cursor write happens
under its job's row lock (`FOR UPDATE` on `scheduler_jobs`), from the
materializer, `jobs::reschedule`, or the statement in `jobs::create` and
`jobs::ensure_job` that inserts the job, so the lock order is job → cursor →
pause → rejection.

Every timestamp column is `queue_timestamptz`, a `TIMESTAMPTZ` domain that is
finite and below 262143-01-01, where chrono's range ends. PostgreSQL accepts
`infinity`, `-infinity` and years chrono cannot hold, so without the domain a
SQL import could write a row that fails to decode. With it, every stored
timestamp decodes, and the browse pages' `±infinity` first-page bounds still lie
outside it.

A stored timestamp is the time of the statement that wrote it
(`statement_timestamp()`). It becomes visible when its transaction commits, which
in a caller's transaction can be later. Lease expiries use `clock_timestamp()`.

## Design Choices

| Choice | Reason |
| --- | --- |
| Attempts are keyed by `(task_id, lock_token)`, with an index on `(task_id, attempt_no)` | Replay resets `attempts`, so the next claim reuses `attempt_no = 1`; a committed claim's `lock_token` never repeats. |
| A claim adds `task_name = ANY($registered)` | A worker claims only names it can execute. |
| A `queue` column; each claim reads one queue; per-queue handler limits; the claim and due indexes lead with `queue` | Priority alone lets sustained high-priority work starve the rest. Separate queues with their own limits keep one kind of work from taking another's handlers. |
| Enqueue notifies only when it inserted a row | A duplicate adds no work. |
| Cancel moves `queued` or `running` to `cancelled`, as an admin operation only; `cancelled` is terminal and replayable | Operators must be able to stop work, and fencing already removes a cancelled task from its worker. |
| Replay accepts `cancelled` as well as `dead` | It is the way back from a mistaken cancel. |
| A `queue_pauses` row stops claims from that queue on every worker | An operator can stop a queue's work without a deploy. |
| One `queue_admin_actions` table audits replay, cancel and pause | A durable audit with operator and reason, one row per action even in bulk. |
| A display-only worker registry | The admin UI shows which workers serve which queues; ownership still rests only on the lease. |
| Release (`running → queued`, `attempts − 1`) at worker shutdown | A deploy should neither use up an attempt nor leave the task until its lease expires. |
| Retention is the idempotency horizon | A key is reserved for exactly as long as its row exists, so there is one period per terminal status and nothing for two settings to disagree on. |
| An optional `cron` producer | Recurring work, layered on enqueue: each occurrence is an ordinary task with a deterministic key. |

## State Machine

```text
              claim
    queued -------------> running
      ^ ^                 |  |  |
      | +-- release ------+  |  +---- success ----> done
      |     (shutdown)       |
      | retryable failure    |
      | or expired lease     +------- permanent / exhausted ---> dead
      +----------------------+                                   |
      ^                                                          |
      +-------------------- administrative replay ---------------+

    queued  --+
              +-- administrative cancel --> cancelled -- administrative replay --> queued
    running --+
```

A claim needs `due_at <= statement_timestamp()`. A retryable failure or an expired lease goes
back to `queued` while attempts remain, and to `dead` once `attempts` has
reached `max_attempts`. Two CHECKs on `queue_tasks` keep the budget honest:
`attempts <= max_attempts`, and `status <> 'queued' OR attempts < max_attempts`
(the claim's predicate depends on it; a queued row with no attempts left would
never run and never be cleaned up). The budget counts claims, not handler runs: a
claim spends an attempt before dispatch, so expired leases can take a task to
`dead` with no handler ever started, and a shutdown release gives its attempt
back. Remote effects can therefore happen zero, one or several times
([External Effects](Concurrency.md#external-effects)). Code never writes `status` outside these transitions.
Cancel and replay are admin operations; workers never cancel. A cancelled
running task's worker finds out at its next heartbeat, when the guarded
statement matches no row.

## Transitions

Every function takes `&mut AsyncPgConnection`, so it composes with a caller's
transaction (nested transactions become savepoints).

| Operation | Function | Notes |
| --- | --- | --- |
| Enqueue | `queue::enqueue::<T>(conn, key, args, opts)` | `INSERT … ON CONFLICT (task_key) DO NOTHING`, then a SELECT of the existing row. It is returned when the task name is the same and the stored payload, decoded as `T::Args` as the worker decodes it, equals `args` by `PartialEq` (equal `HashSet`s match in any serialization order; with `Args = Value`, `1` and `1.0` still conflict). `queue` is not compared, like priority. Anything else, including a stored payload that does not decode, returns `SchedulerError::IdempotencyConflict`. If that row is gone (cleanup deleted it in between), the insert runs again, for at most 3 passes, then `SchedulerError::Contention`. A key starting with `schedule:` is `SchedulerError::ReservedTaskKey`, and `args` whose JSON text the claim's parser rejects (nesting deeper than 128, for example) are `SchedulerError::Serde`, both before any SQL. Before the insert, `SELECT $1::jsonb::text` returns the payload as PostgreSQL will store it, and that text is decoded as `T::Args`, as the worker decodes it: a decode failure (a bare `f64` NaN, stored as `null`) is `Serde`, and a value that differs from the arguments (`T::Args: PartialEq`; JSONB normalizes numbers, so `1e18` comes back as an integer) is `SchedulerError::PayloadNotPreserved`. Before that, `queue::typed_payload` decodes the JSON the producer sends and rejects a value that differs the same way, so `Some(f64::INFINITY)` (written as `null`, decoded as `None`) is `PayloadNotPreserved` before any SQL. Nothing is written either way. |
| Claim | `store::claim(conn, worker, queue, names, limit, lease)` | One writable CTE: `SKIP LOCKED` candidates → `running`, `attempts + 1`, `lock_token + 1`, `locked_until = clock_timestamp() + lease` → attempt rows inserted → rows returned, `payload` as text. Each row is then converted on its own, and the call returns a `ClaimBatch`: `ready` holds the typed claims, and `poisoned` each row whose attempt number, `task_key`, payload or `max_attempts` fails, still leased and untouched. `claim` runs no dead-letter statement. Returns nothing while the queue has a `queue_pauses` row. Requires an autocommit connection: `SchedulerError::Config` inside a diesel-async transaction. |
| Dead-letter | `store::dead_letter(conn, &poisoned)` | Fails a `PoisonedClaim` permanently by its ownership key, through the same lock-then-check path as permanent failure, with its reason (for example `invalid payload: …`) as the error. `LostOwnership` once the lease has expired or moved on. The worker calls it on a task of its own after dispatching the batch's ready rows, one such task at a time per scheduler (rows claimed while it runs are left to the reaper); a row it misses stays `running` until the reaper requeues it, and a later claim poisons it again until its attempts run out. |
| Heartbeat | `store::heartbeat(conn, lease, duration)` | In one transaction, locks the row, then extends `locked_until` from `clock_timestamp()`. |
| Lock for DB work | `store::lock_owned(conn, lease)` | `SELECT … FOR UPDATE` with the ownership predicate. |
| Complete | `store::complete(conn, lease)` | Task → `done`, attempt → `done`. |
| Complete + outbox | `store::complete_with_outbox(conn, lease, cmd)` | Completion and the outbox insert in one guarded statement: the command keyed by the task row, with its topic, payload and pending rows. A `command_key` already in the outbox is `SchedulerError::OutboxConflict`, and the completion rolls back; the existing command is untouched. |
| Retry | `store::retry(conn, lease, error, delay)` | `queued` at `statement_timestamp() + delay`, or `dead` if `attempts >= max_attempts`. |
| Permanent failure | `store::fail_permanently(conn, lease, error)` | Task and attempt → `dead`. |
| Release | `store::release(conn, lease)` | Worker shutdown only. `running → queued`, `attempts − 1`; `due_at` and `last_error` unchanged, so the task is due at once and keeps its place. Attempt → `released`. |
| Reap | `store::reap_expired(conn, batch, crash_retry_delay)` | Bounded `SKIP LOCKED` batch of expired leases, back to `queued` at `statement_timestamp() + crash_retry_delay` or to `dead`. Closes the attempt as `lease_expired` in the same statement. |
| Replay | `queue::replay(conn, id, operator, reason)` | `dead` or `cancelled` → `queued`, due now, with the same `task_key`: `attempts = 0`, `lock_token + 1` (which fences a very late worker), `last_error` cleared, with an audit row and its membership row. One transaction containing the transition/audit/notification statement, followed by the error deletion statement. A genuinely new effect needs a new `task_key`, not a replay. |
| Cancel | `store::cancel(conn, id, operator, reason)` | `queued` or `running` → `cancelled`: lock fields cleared, `completed_at` set, open attempt closed as `cancelled`, audit row and membership row. One statement that locks the row `SKIP LOCKED`; a row held elsewhere is retried every 100 ms for 2 s, then `Busy`. Terminal or missing: `NotCancellable`. |
| Bulk cancel / replay | `store::start_bulk`, then `store::resume_bulk` | By task name (and optionally queue; replay by an `ErrorFilter`: any `last_error`, none, or exactly a text, where `''` is not none). One audit row with `max_task_id = max(id)` at the start; then batches of 500 `SKIP LOCKED` rows with `id ≤ max_task_id` that the action has not changed yet. Each batch, cancel or replay, is one READ COMMITTED transaction: a lock statement, then an apply statement that rechecks eligibility and membership in a later snapshot, makes the transition, inserts a membership row per changed task and, for replay, clears the errors (its `cleared` CTE) and sends one `NOTIFY`. So an action changes each task at most once. `BulkOutcome::stopped` says why it stopped: `ShortBatch` (a batch came back short, so the matches ran out or locked rows were skipped) or `BudgetSpent` (a full batch ended after the 10 s budget). |
| Resume a bulk action | `store::resume_bulk(conn, action_id, budget)` | More batches of that bulk replay or cancel, with its filter, bound, operator and reason, and no new audit row. The caller decides who may do this. `None` if no bulk action has that id. |
| Pause / resume | `store::pause_queue`, `store::resume_queue` | Pause inserts the audit action and then the `queue_pauses` row in one transaction, and rolls back when the queue is already paused, so an audit row exists only when the state changed. Resume deletes the row and writes its audit row. Resume sends `NOTIFY queue_available`. |
| Cleanup | `store::cleanup(conn, &retention)` | One bounded delete per terminal status (so `completed_at` is an index condition): `done`, then `dead`, then `cancelled` (kept for `Retention.dead`), each up to its own `batch_size`, so a backlog in one status never starves the others; then one of published outbox rows. `CleanupSummary` reports each count. A retention over 5 years is `SchedulerError::Config` before any delete. The deletes commit separately, so a database error mid-call leaves the earlier ones committed. |

Every worker-owned transition uses the full ownership predicate:

```sql
WHERE id = $task_id
  AND status = 'running'
  AND locked_by = $worker_id
  AND lock_token = $lock_token
  AND locked_until > clock_timestamp()
```

The predicate also names the installation that issued the lease: every
guarded statement, and the lock statement that precedes it, also requires
`EXISTS (SELECT 1 FROM queue_installation WHERE id = $installation_id)`. A
lease therefore belongs to one installation: a claim in one schema cannot
complete, heartbeat, retry, fail, release or dead-letter the same-keyed task
in another, even when `(task_id, worker_id, lock_token)` match, and
`completed_by` and `lease_status` answer `false` and `None` for a foreign
lease.

Each transition first locks the row in a statement of its own:

```sql
SELECT id FROM queue_tasks
WHERE id = $1 AND locked_by = $2 AND lock_token = $3
FOR UPDATE
```

It then runs the guarded statement as a new statement in the same
transaction. After a lock wait, PostgreSQL re-evaluates a statement's `WHERE`
only when the blocker updated the row, so a blocker that only locked it would
leave the scan's `clock_timestamp()` check stale. Under READ COMMITTED the new
statement takes a fresh snapshot and evaluates the expiry after the wait. The
lock statement matches the ownership identity without the expiry, so a stale or
fenced worker matches no row at once instead of waiting on the current owner.

The lease is checked when the transition runs. A caller that holds the row lock
and commits after `locked_until` still has exclusive ownership: the lock keeps
the reaper (`SKIP LOCKED`) and every other worker away until the commit.

Zero rows, from either statement, returns
`SchedulerError::LostOwnership(task_id)`. Inside a transaction, that error rolls
the transaction back. A transition that also closes the attempt does so in the
same transaction, and fails with an invariant error unless exactly one attempt
row closes.

## Recurring Schedules

With the `cron` feature, `jobs::create` and `jobs::ensure_job` write a schedule.
`CreateJob::for_task::<T>` takes the task name, queue and argument type from
`T: Task`; `CreateJob::new` takes a `TaskName` and any serializable arguments,
for a task whose type is not at hand. For a `for_task` spec, `create` and
`ensure_job` first check the arguments' stored form as `enqueue` does, and
return `SchedulerError::PayloadNotPreserved` without writing if it decodes to
different values.

- `ensure_job` inserts by name, or on conflict updates the task name, cron,
  arguments, `max_attempts` and queue, and deletes the schedule's rejection
  under the row lock its update holds. It never changes the pause state or the
  `next_run_at` cursor, so a redeploy cannot resume a schedule an operator
  paused. If a concurrent `jobs::delete` removes the row while the update waits
  on its lock, the update finds nothing and `ensure_job` inserts again, for at
  most 3 passes in its one transaction; if every pass finds the row gone, it
  returns `SchedulerError::Contention`.
- `jobs::pause` and `jobs::resume` lock the job row `FOR KEY SHARE`, so it
  cannot be deleted under them, then add or delete its `scheduler_job_pauses`
  row. They do not change `updated_at`, and `resume` does not clear a
  rejection.
- `jobs::reschedule` locks the job row `FOR UPDATE`, then moves its cursor. It
  does not change `updated_at`.
- `jobs::delete` deletes the schedule and, by cascade, its cursor, pause and
  rejection.
- `store::pause_schedule`, `resume_schedule` and `delete_schedule`, the
  admin's audited forms of the three calls above, lock the job row
  `FOR UPDATE`, read its name, make the same change and, only when it changed
  something, insert their `queue_admin_actions` row, all in one transaction.
- `jobs::get` and `jobs::list` read the cron as `StoredCron`, so a schedule
  whose stored cron does not parse is returned as `StoredCron::Invalid`, with
  the parser's message; other columns still decode strictly. `Job::lifecycle`
  is the operator's pause only, `Job::rejection` the diagnostic, and
  `Job::materializes()` is true when the schedule is active, not rejected, and
  its cron parses. `jobs::reschedule` with `SetNextRunAt` works on any stored
  cron; `ResetFromNow` on one that does not parse is
  `SchedulerError::CorruptJob`.

Every scheduler materializes due schedules at most once per
`max_poll_interval`, one schedule per transaction, on a task and connection of
its own. Each transaction runs at READ COMMITTED, sets
`idle_in_transaction_session_timeout`, `lock_timeout` and `statement_timeout` to
30 s (keeping a stricter host lock or statement timeout), finds the oldest due
cursor that is neither paused nor rejected through
`scheduler_job_cursors_due_idx`, locks its schedule's row
`FOR UPDATE SKIP LOCKED`, re-reads its cursor, pause and rejection in a new
statement, and parses its cron expression, the next occurrence after the
database's `statement_timestamp()`, its task name, queue and `max_attempts`. If
any of them is invalid, which only direct SQL can cause (for the task name or
queue, only once its CHECK is dropped), the schedule is rejected: a
`scheduler_job_rejections` row holds the error (`ON CONFLICT DO NOTHING`), the
error is logged, the cursor is left alone, and the pass goes on. Later passes
skip the schedule until `ensure_job` rewrites it; if the new definition still
cannot run, the next pass rejects it again. Otherwise the occurrence for the current `next_run_at` is
inserted with `task_key = "schedule:{id}:{next_run_at}"` (microsecond RFC 3339)
and `ON CONFLICT DO NOTHING`, and `next_run_at` moves to the next future
occurrence, in the same transaction. The insert copies `job_args` from the
schedule row in SQL (`INSERT … SELECT`), so the materializer never decodes them,
and the `queue_timestamptz` domain keeps `next_run_at` decodable. After
downtime, one occurrence is created for the missed slot.

The re-read needs READ COMMITTED. Neither a cursor write, a pause nor a
rejection changes the job row, so locking the row rechecks none of them and
raises no serialization error.
Without the re-read, a reschedule committed between the scan's snapshot and its
lock would be materialized from the stale slot and then overwritten, and a pause
would get one more occurrence; under REPEATABLE READ the re-read would see the
same old snapshot as the scan. So
`store::materialize_due_jobs` runs each job's transaction at READ COMMITTED,
whatever the session default. On a connection already in a transaction it runs
each job in a savepoint, and if that transaction is not READ COMMITTED it
returns `SchedulerError::Config` and materializes nothing. diesel-async cannot
see a transaction opened with raw SQL, so it must not be called inside one.

Keys starting with `schedule:` are reserved for occurrences: `enqueue` rejects
one with `SchedulerError::ReservedTaskKey`. The first materialization of an
occurrence defines its content for as long as its task row is retained; a later
materialization of the same slot inserts nothing, and its content is not
compared.

## Worker Runtime

```text
startup:  generate UUID worker_id; the loop's first iteration spawns the LISTEN receiver,
          a task that holds one pooled connection, runs LISTEN queue_available, and reads
          notifications continuously, turning each queue_available into one stored wakeup
          (a burst is one wakeup; other channels are ignored);
          spawn maintenance (reaper + cleanup every reaper_interval);
          [cron] spawn the materializer (materialize due schedules now and every
          max_poll_interval, on its own connection; publish each run's result);
          spawn the registry task (write the queue_workers rows now and every
          registry_interval, then prune rows not written for 24 h; display only)
loop:     if the receiver has finished (never started, no connection, a failed LISTEN or a
          failed connection), spawn it again, and claim only once its LISTEN is in effect
          if no queue has a free permit: no claim cycle; wait as below, capped at
          max_poll_interval (a finishing handler, a notification or shutdown wakes it)
          for each queue with a free permit, in configuration order, on one connection:
            claim up to min(its free permits, claim_batch_size) from that queue
            spawn one dispatch per ready claim, holding one of that queue's permits
            then, if any rows were poisoned and the scheduler's one dead-letter slot is
            free, spawn a task that dead-letters them on a connection of its own
            (logged on failure; if the slot is busy the rows are logged at warn
            and left to the reaper)
          if any batch was full of ready claims: loop again immediately
          otherwise wait for the first of: notification, next due_at among queues
          that still have a free permit (clamped to 10 ms..max_poll_interval;
          max_poll_interval if none has, or if a due task could not be claimed
          because another transaction locks it), a dispatch or dead-letter task
          finishing, shutdown; each loop publishes health the moment its pass
          ends — a failed reap pass or materializer run counts at once, even
          while a claim is in flight, and a loop that exits unexpectedly
          degrades health without waiting for shutdown
maintain: every reaper_interval, rounds of one reap batch then one cleanup batch
          until both run short
dispatch: if the local deadline has already passed (a slow claim response),
          start nothing: count a lost lease and leave the task to the reaper
          run the handler and the lease keeper concurrently
          lease keeper: heartbeat every heartbeat_interval: take a connection,
                        then run the heartbeat's transaction on a spawned task;
                        on LostOwnership or local deadline → drop the
                        handler, then cancel ctx.cancellation;
                        if the row under this lock_token is cancelled, count a
                        cancellation, otherwise a lost lease
          Ok      → complete   (LostOwnership after a handler-side completion or an
                                operator's cancel is benign and counted as such)
          retry   → retry with exponential backoff + jitter
          interrupted → release during shutdown, otherwise retry
          permanent → fail_permanently
shutdown: stop claiming, maintenance and the materializer, abandoning any pool or
          query wait in the loop;
          the registry task writes `stopping` once (bounded by 500 ms) and exits;
          cancel every ctx.cancellation; the receiver runs UNLISTEN queue_available on its
          own task (never delays the drain);
          drain handlers until shutdown_timeout; then drop the rest and release
          their tasks, waiting up to 5 s (RELEASE_TIMEOUT); abort what remains
          (a completion, retry, failure or release in flight runs on its own task
          and still commits or rolls back; the reaper recovers the other tasks
          after the lease); delete the registry row (bounded by 500 ms)
dropped:  if the run future is dropped instead (aborted, or a failed try_join! sibling),
          maintenance and the materializer stop, handlers are aborted, health
          becomes Stopped, and the receiver runs UNLISTEN queue_available on a task
          spawned on the worker's runtime
          (even if the drop happens off-runtime) before it returns to the pool
```

The lease keeper is a separate future, not a `select!` arm body. A DB-contained
handler holds its task row lock while the heartbeat waits on that lock, and the
handler must keep being polled so it can commit. Each heartbeat's transaction
runs on a spawned task, which owns its connection, so a lease keeper dropped
mid-heartbeat (its handler finished, or the local deadline passed) cannot leave
the heartbeat's transaction open, holding the row lock. The keeper takes the
connection itself, so a wait for one is dropped with it, and spawns nothing if
the deadline has passed by then. The spawned transaction first sets
`lock_timeout` and `statement_timeout` to the time left until the local
deadline (milliseconds rounded up, at least 1, at most `i32::MAX`, about 24.8
days), except that each keeps the session's value when that is non-zero and
smaller, so the heartbeat never raises a timeout the host set. `lock_timeout`
applies to each lock wait, and a statement can wait more than once, so
`statement_timeout` bounds each statement as a whole, and the lock statement
ends by the deadline. After the row lock it checks a token that the dispatch
cancels however it ends (finished, lease lost, released, or dropped with the
scheduler future, but not when graceful shutdown begins), and rolls back without
renewing if it is cancelled. A dispatch that ends between that check and the
update still gets that one renewal.

The local deadline is `Instant` at claim send + `lease_duration`, moved forward
on each successful heartbeat. It only gives up ownership early. PostgreSQL alone
decides whether a lease is valid.

Backoff for attempt `n` is exactly
`min(base_retry_delay · 2^(n−1), max_retry_delay) + uniform(0..=retry_jitter)`
for every `n`. The product is computed in nanoseconds as a saturating `u128`
with the doubling count clamped to 127; both limits lie far above the 5-year
cap on `max_retry_delay`, so neither changes the result. The worker computes
the delay, and PostgreSQL adds it to its `statement_timestamp()`, so a host clock never
decides when a retry is due.

A panicking handler is not finalized. Its attempt stays open until the reaper
recovers it after the lease expires.

## Configuration

| Builder method | Default |
| --- | --- |
| `queue(name, limit)` | `default`, 16 handlers per scheduler; configuring any queue replaces it |
| `claim_batch_size` | 16 per queue claim (`NonZeroU32`) |
| `lease_duration` | 60 s (checked as a `LeaseDuration`: 1 µs to 5 years) |
| `heartbeat_interval` | 20 s (must be ≤ lease / 3) |
| `max_poll_interval` | 1 s |
| `base_retry_delay` / `max_retry_delay` / `retry_jitter` | 1 s / 5 min / 1 s |
| `reaper_interval` / `reaper_batch_size` | 20 s / 100 (`NonZeroU32`) |
| `crash_retry_delay` | 10 s |
| `retention` | done 30 d, dead and cancelled 30 d, published outbox 7 d, batch 1000; a `task_key` stays reserved for as long as its row is kept |
| `shutdown_timeout` | 25 s |
| `registry_interval` | 15 s; the row reads as lost after 3 × this |
| `label` | `HOSTNAME` if set and non-empty, else none (the worker id is shown) |

`build()` rejects, checking the lease first and retention second:

- a `lease_duration` under 1 µs or over 5 years;
- a retention duration over 5 years (`store::cleanup` applies the same check);
- a scheduler with no handler registered;
- any other duration over 5 years;
- a heartbeat, poll, reaper or registry interval under 1 µs, the resolution
  PostgreSQL stores;
- a queue limit above `tokio::sync::Semaphore::MAX_PERMITS`;
- `heartbeat_interval > lease_duration / 3`;
- `base_retry_delay > max_retry_delay`.

`max_attempts` is set per task at enqueue (default 3).

## Rust Boundaries

- `Task` ties a stable name, a default queue and one
  `Serialize + DeserializeOwned + PartialEq` payload type together. `enqueue::<T>`,
  `register_task::<T>` and `CreateJob::for_task::<T>` all use it. `enqueue`
  and `CreateJob` parse the JSON text of the arguments back with the claim's
  parser, so they reject a payload the worker could not parse. The typed
  `enqueue::<T>`, and `jobs::create` and `jobs::ensure_job` for a
  `CreateJob::for_task::<T>` spec, first decode the JSON they send as `T::Args` (`queue::typed_payload`), then
  decode the payload as PostgreSQL stores it as `T::Args`, and reject arguments that come back as different values
  (`PayloadNotPreserved`). `store::task` returns the payload as a
  `TaskPayload`: `Json`, or `Unreadable { text, error }` for a stored value that
  does not parse (one written by direct SQL), and the key as a `StoredTaskKey`:
  `Valid`, or `Invalid { text, error }` for a stored key that breaks the
  identifier rule (possible only once its CHECK is dropped by hand). Either way
  its dead letter can still be read.
- Text identifiers are validated newtypes: `TaskKey`, `TaskName`, `QueueName`,
  `WorkerId`, `ScheduleName` and `Topic` (1 to 255
  characters, no leading or trailing whitespace, no NUL), and `CommandKey`
  (non-empty, no NUL, at most 2048 bytes). They are validated when constructed,
  by the CHECKs when stored, and again when decoded from the database. The
  identifier CHECKs call `queue_is_identifier`, whose whitespace class spells
  out what `str::trim` strips, because `[[:space:]]` follows the locale and
  misses U+0085 and U+00A0; it counts code points, so the migrations require a
  UTF8 database and fail otherwise. In a database whose CHECK was dropped by
  hand, a row with an invalid value is a decode error. The claim and
  `store::task` read `task_key` as text instead, so such a row can still be
  dead-lettered and opened. `TaskId`, `LockToken` and `JobId` carry no rule.
  `enqueue` also rejects a `TaskKey` with the reserved `schedule:` prefix.
- `TaskLease { task_id, worker_id, lock_token, attempt_no }` is the ownership
  proof every guarded transition takes. Handlers receive it as `ctx.lease`.
  `attempt_no` is an `AttemptNo`, which counts from 1; the attempt counts on
  `TaskView` and `TaskRow` are `u32`.
- Store inputs carry their own rules. `claim` and `next_due_in` take
  `&[TaskName]`. `claim` and `heartbeat` take a `LeaseDuration` (1 µs to 5
  years). Claim, reap and cleanup batch sizes are `NonZeroU32`. A delay that may
  be zero stays a `Duration`; one too large for a PostgreSQL interval is
  `SchedulerError::Config`, never saturated.
- `TaskContext` carries the lease, `task_key`, `task_name`, `max_attempts`
  (`MaxAttempts`), `locked_until` (as of claim; heartbeats do not update it),
  and a `CancellationToken`. On lease loss or cancel the handler future is
  dropped before the token fires, so only work the handler spawned observes it.
- Read models are sums that mirror the CHECKs. `TaskState` is `Queued`,
  `Running { locked_by, locked_until }` or `Finished { status, completed_at }`,
  and `AttemptState` is `Open` or `Closed { finished_at, outcome, error }`. A row the
  CHECKs forbid is `SchedulerError::Invariant`. An admin action's
  `AdminActionTarget` is `Task`, `Bulk` or `Queue`.
- Page limits and count caps are `NonZeroU32`. Cursor positions use checked
  arithmetic, and one that would overflow is `SchedulerError::InvalidCursor`.
- `TaskError::{retry, permanent, interrupted}` is the handler's failure
  classification: retryable when a later attempt may succeed, permanent when
  repeating the same operation cannot help. The error text is stored with each
  NUL escaped as `\0`, because PostgreSQL text cannot hold NUL, so the chosen
  outcome always lands.
- Observability goes through the `tracing` and `metrics` facades. The crate
  installs no subscriber or recorder. The metric names and labels are a public
  contract, listed in the [README](../README.md#observability).

## Performance

- Claiming is one round trip per batch. Handlers hold no connection while
  running.
- Heartbeat is a two-statement transaction: the row lock, then the guarded
  `UPDATE`. The worker's heartbeat sets its timeouts first, so it is three.
  Completion, retry, failure and release add the attempt close, so they are
  three.
- A typed `enqueue`, and a typed schedule's `create` or `ensure_job`, run one
  more query first, to check the arguments' stored form.
- The reaper and cleanup loop over bounded batches on a separate task, so a large
  backlog never stalls claiming. A reap batch runs before every cleanup batch, so
  a cleanup backlog never delays lease recovery.
- `store::queue_stats` scans retained rows for its status counts. Poll it at a
  modest interval. The admin read APIs bound the rows they return, not the
  work: a sparse filter, such as an exact error, can scan many index entries to
  fill a page. Each statement has an EXPLAIN test in `tests/performance.rs`.
- A claim whose worker registers few task names, among a deep backlog of due
  tasks with other names, scans past those tasks, and `next_due_in` pays the same.
  Separate queues are the control for disjoint handler sets.
- A pause adds one primary-key probe of `queue_pauses` to every claim. The
  registry adds one transaction of five statements per worker every
  `registry_interval`: upsert the worker row, delete and upsert its queue rows,
  delete and insert its task names. `store::workers` reads it back in one
  statement. Bulk cancel by name reads every queued and running row through
  their partial indexes (its status test is written as `OR`, which matches
  them; `IN` would scan every retained row) and filters by name, because an
  index on `task_name` there would tax every enqueue.
- With `cron`, `scheduler_job_cursors_due_idx` is not partial: a pause or a
  rejection is a row of its own relation, so a paused or rejected schedule that
  is due stays at the front of the index. Each materializer statement that
  finds the next due schedule walks past every such schedule and probes the
  pause and rejection tables for each. That is O(paused-or-rejected-and-due)
  per statement, which is cheap at realistic counts. The due cursor reaches its
  schedule by primary key. A schedule the materializer locks gets one more
  probe of its cursor, pause and rejection, which closes the race with a
  concurrent reschedule or pause.
- The claim index is a starting point, not an optimum. Benchmark it against
  realistic scheduled-task and priority distributions before tuning: very many
  future tasks or unusual priority mixes may justify bounded priority classes
  or priority-specific indexes.

## Testing Contract

Each requirement below has an automated test against PostgreSQL.

| # | Requirement | Test |
| --- | --- | --- |
| 1 | duplicate enqueue | `enqueue::concurrent_duplicate_enqueue_creates_one_task` |
| 2 | conflicting duplicate | `enqueue::conflicting_duplicate_is_rejected` |
| 3 | concurrent claim | `claim::concurrent_claims_produce_one_owner` |
| 4 | bulk concurrency | `worker::bulk_workers_process_each_task_once` |
| 5 | scheduled timing | `claim::future_task_is_not_claimed_until_due` |
| 6 | priority | `claim::higher_priority_due_task_is_claimed_first` |
| 7 | retry | `transitions::retry_requeues_with_db_time_delay_then_dies`, `worker::retryable_error_requeues_with_backoff_then_dies` |
| 8 | hard lease | `transitions::every_transition_fails_after_hard_lease_expiry`, `transitions::complete_waiting_on_a_lock_gives_up_at_expiry` |
| 9 | reaper | `maintenance::reaper_requeues_with_crash_retry_delay`, `maintenance::reaper_kills_exhausted_task` |
| 10 | stale ACK | `transitions::stale_token_cannot_complete_after_reclaim` |
| 11 | DB-only atomicity | `transitions::db_contained_failure_rolls_back_effect_and_completion` |
| 12 | external idempotency | `worker::crash_after_remote_accept_does_not_duplicate_external_effect` |
| 13 | outbox ownership | `transitions::stale_worker_cannot_emit_outbox_command` |
| 14 | transactional enqueue | `enqueue::enqueue_rolls_back_with_callers_transaction` |
| 15 | retention | `maintenance::cleanup_deletes_only_eligible_terminal_rows_in_batches` |

Process-kill fault injection at random points around claim, external effect,
completion and heartbeat is not automated yet. See
[Concurrency Model](Concurrency.md#validation-status).
