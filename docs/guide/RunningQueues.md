# Running Queues

Advice for choosing queues, sizing workers and deploying. The API is in
[Queues](Worker.md#queues) and [Shutdown](Worker.md#shutdown).

## Organising tasks into queues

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

## Pausing a queue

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

## Sizing workers

- The handlers needed across all instances are about arrival rate × average
  handler duration (Little's law). Set each instance's limit to that number
  divided by the number of instances, times 1.5 to 2 to leave room for bursts
  and retries.
- Run separate deployments for queues that scale differently. Each process
  configures only its own queues.
- Size the pool at the sum of the queue limits + 6 per scheduler, or + 7 with
  `cron`, plus whatever handlers take (see Connections under
  [Operations](Operations.md)). Keep (instances × pool size) under PostgreSQL's
  `max_connections`, with room to spare.
- A `claim_batch_size` above a queue's limit gains nothing.
- If your tasks emit outbox commands, size `Retention::batch_size` for them. Task
  cleanup runs until nothing expired is left, but outbox cleanup looks at only one
  batch per pass: by default 1,000 rows every 20 s (`reaper_interval`), or 50 rows
  a second. Above that rate the table can grow for ever. Start with
  `batch_size` = 2 × peak commands per second across the whole schema ×
  `reaper_interval` in seconds, rounded up, and set it on every scheduler: for 250
  commands a second, 10,000 each, even with four instances.
  - Do not divide it by the number of schedulers. Each one scans for itself, so
    schedulers that clean at the same moment look at the same rows, and all but
    one of them delete nothing.
  - The factor of 2 is an estimate. Pending rows past the retention period, rows
    locked elsewhere and overlapping scans all use up part of a batch. Watch the
    overdue count (see [Keeping queues healthy](#keeping-queues-healthy)) and
    raise `batch_size` if it grows.
  - A batch must finish well within `stall_timeout` (30 s), so measure it on your
    data (`pg_task_scheduler_db_query_seconds{operation="cleanup"}`). In our
    measurement (PostgreSQL 18, 1 KB payloads) a batch of 10,000 took 0.2 to 0.4 s
    and one of 50,000 took 1 to 1.6 s.
  - Raise `batch_size` rather than shorten `reaper_interval`, which also sets how
    often leases are reaped.
- A claim whose worker registers few names, among a deep backlog of due tasks
  with other names, scans past those tasks, and `next_due_in` pays the same.
  Give handler sets that do not overlap their own queues (see
  [Organising tasks into queues](#organising-tasks-into-queues)).

## Keeping queues healthy

Poll `store::queue_stats` on a timer and publish the values as gauges (see
[Observability](Operations.md#observability)).

| Signal | Meaning | Action |
| --- | --- | --- |
| `QueueDepth.oldest_due_age` above the queue's latency target | under capacity, or no worker serves the queue | check a worker serves it and registers a handler for the task name, then add capacity |
| `due` growing steadily | arrivals exceed capacity | add instances or raise the limit |
| p95 of `claim_latency_seconds{queue}` | the worker-side view of the same thing | same as above |
| `tasks_dead_total`, `leases_lost_total`, `leases_expired_total` | handler bugs, or a lease too short for the work | fix the handler or raise `lease_duration` |
| `tasks_released_total` | rises at deploys, which is expected | outside deploys, look for restart loops |
| one task name released at every deploy, with `running` above zero between deploys | probably hung: releases never count attempts | add a timeout in the handler |
| overdue outbox rows (the query below) growing | published rows are outliving their retention: outbox cleanup cannot keep up | raise `Retention::batch_size` (see [Sizing workers](#sizing-workers)) |
| `tasks_cancelled_total` | an operator cancelled running tasks | expected after a cancel; `queue_admin_actions` says who and why |

Overdue outbox rows are published commands past `Retention::outbox_published`
(7 days here). This is a different fault from relay lag, which is the age of the
oldest row in `queue_outbox_pending`, so alert on each separately:

```sql
SELECT count(*) FROM (
    SELECT 1 FROM queue_outbox o
    WHERE o.created_at < now() - interval '7 days'
      AND NOT EXISTS (SELECT 1 FROM queue_outbox_pending p WHERE p.outbox_id = o.id)
    LIMIT 100000
) overdue
```

Up to about one `batch_size` is normal, as rows expire between passes. The query
stops counting at 100,000, so read that value as "at least 100,000".

The admin UI's overview turns the same signals into a status per queue, without
scanning retained rows (see
[admin/README.md](../../admin/README.md#queue-status-what-it-means-and-what-to-do)).

## Deploys and shutdown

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
- A DB-contained handler dropped before it sends `COMMIT` rolls back, once any
  statement it is running ends, if its connection came from
  `SchedulerPool::acquire`. If `COMMIT` is already on its way, PostgreSQL may
  still commit. With the completion in the same transaction, as in
  [PostgreSQL-contained work](Worker.md#postgresql-contained-work), the task is then
  done, with its effect, and is not run again. A connection from Deadpool's own
  `get` can stay idle in transaction, holding the task's row lock. Every
  transition bounds its transaction before it locks, so the server ends that
  session within the lease left at the handler's last transition call
  (`lock_owned` or a later one) after its last statement, which releases the
  row; then peers' reapers recover the task. The worker spawns its four
  finalizers (complete, retry, fail and release) on tasks of their own, so
  shutdown's final abort never leaves one mid-transaction. Dead-lettering runs
  in the dispatch set, which that abort can cut off, but it is bounded by
  `BOUND` (through `fail_owned`) like every transition, so its session ends
  within two to three times the lease left.
- A release sends no notification, so another worker picks the task up within
  `max_poll_interval`.
