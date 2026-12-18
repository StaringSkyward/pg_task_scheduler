# Database roles

Keep the queue in a schema of its own, owned by a role that only runs migrations.
Then a compromised or buggy application cannot drop a table, and a producer cannot
mark a task done. As a superuser, create the schema and the roles; keep only the
ones you use:

```sql
CREATE ROLE task_migrator LOGIN PASSWORD '...';
CREATE ROLE task_producer LOGIN PASSWORD '...';
CREATE ROLE task_worker LOGIN PASSWORD '...';
CREATE ROLE task_relay LOGIN PASSWORD '...';
CREATE SCHEMA task_queue AUTHORIZATION task_migrator;
-- the crate's SQL names no schema, so each role must find this one
ALTER ROLE task_migrator SET search_path = task_queue;
ALTER ROLE task_producer SET search_path = task_queue;
ALTER ROLE task_worker SET search_path = task_queue;
ALTER ROLE task_relay SET search_path = task_queue;
```

If a role also uses your application's tables, list both schemas
(`SET search_path = app, task_queue`). Every schema on the path must be one that
only trusted roles can create objects in: an object there could stand in for the
queue's. In PostgreSQL 14, and in databases upgraded from it, any role can create
objects in `public`.

Apply the migrations as `task_migrator`, then, still as that role, grant:

```sql
GRANT USAGE ON SCHEMA task_queue TO task_producer, task_worker, task_relay;
-- the identifier CHECKs call this (PUBLIC can by default)
GRANT EXECUTE ON FUNCTION queue_is_identifier(text) TO task_producer, task_worker;

-- producer: enqueue, and read back the task a repeated key names. It can set only
-- these columns, so a new task always starts queued and unclaimed
GRANT SELECT ON queue_tasks, queue_task_payloads TO task_producer;
GRANT INSERT (task_key, task_name, priority, due_at, max_attempts, queue)
    ON queue_tasks TO task_producer;
GRANT INSERT ON queue_task_payloads TO task_producer;

-- worker: claim, heartbeat, finish, reap, and delete old tasks
GRANT SELECT ON queue_installation, queue_pauses, queue_task_payloads TO task_worker;
GRANT SELECT, UPDATE, DELETE ON queue_tasks TO task_worker;
GRANT SELECT, INSERT, UPDATE ON queue_task_attempts, queue_task_errors TO task_worker;
-- worker: emit outbox commands, and delete old published ones
GRANT SELECT, INSERT, UPDATE, DELETE ON queue_outbox TO task_worker;
GRANT INSERT ON queue_outbox_topics, queue_outbox_payloads TO task_worker;
GRANT SELECT, INSERT ON queue_outbox_pending TO task_worker;
-- worker: its own rows in the worker registry
GRANT SELECT, INSERT, UPDATE, DELETE ON queue_workers, queue_worker_labels,
    queue_worker_errors, queue_worker_queues, queue_worker_queue_finishes TO task_worker;
GRANT SELECT, INSERT, UPDATE ON queue_worker_statuses TO task_worker;
GRANT SELECT, INSERT, DELETE ON queue_worker_task_names TO task_worker;

-- relay: poll (FOR UPDATE needs UPDATE), then delete the pending row
GRANT SELECT ON queue_outbox, queue_outbox_topics, queue_outbox_payloads TO task_relay;
GRANT SELECT, UPDATE, DELETE ON queue_outbox_pending TO task_relay;
```

With the `cron` feature, a worker also creates each schedule's tasks:

```sql
GRANT EXECUTE ON FUNCTION queue_is_nonblank(text) TO task_worker;
GRANT INSERT (task_key, task_name, due_at, max_attempts, queue) ON queue_tasks TO task_worker;
GRANT INSERT ON queue_task_payloads TO task_worker;
GRANT SELECT, UPDATE ON scheduler_jobs, scheduler_job_cursors TO task_worker;
GRANT SELECT ON scheduler_job_pauses TO task_worker;
GRANT SELECT, INSERT ON scheduler_job_rejections TO task_worker;
-- if it also defines schedules, with `jobs::ensure_job`
GRANT INSERT ON scheduler_jobs, scheduler_job_cursors, scheduler_job_pauses TO task_worker;
GRANT DELETE ON scheduler_job_rejections TO task_worker;
```

- **Nothing is needed on sequences:** the ids are identity columns.
- **A process with two jobs needs both sets.** A handler that enqueues follow-up
  tasks needs the producer's grants on the worker's role. A handler's role also
  needs whatever your own tables require.
- **Operators' actions are separate.** `store::cancel`, `queue::replay`, bulk
  actions and pauses write the audit tables, which none of these roles can. They
  need the admin UI's role: see
  [its recipe](../../admin/README.md#database-role).
  That role can cancel or replay any task, so keep the admin endpoint on a private
  address, behind authentication and TLS.
- **Wakeups are not access-controlled.** `NOTIFY queue_available` is open to every
  role of the database. It carries no data, and a false wakeup costs one claim.
- **After an upgrade** with new migrations, run the grants again from that version's
  copy of this page.

`tests/role_grants.rs` reads this page, runs each role's work with it, and checks
that the runtime roles cannot alter the schema and that a producer cannot perform a
worker's transitions.
