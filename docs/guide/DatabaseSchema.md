# Database Schema

The crate ships forward-only SQL. It does not install schema automatically.
Include it in the host application's migrations before starting workers. The
files are in the published crate, and in the repository's
[`migrations/`](https://github.com/StaringSkyward/pg_task_scheduler/tree/v0.1.1/migrations) directory at the tag matching your
version:

| File | Contents |
| --- | --- |
| `migrations/0001_create_queue_tables/up.sql` | the UTF8 check; `queue_is_identifier`, the identifier rule that every identifier column's CHECK calls; `queue_installation` (one row, the installation's identity); `queue_tasks` (with the `cancelled` status), `queue_task_attempts`, `queue_outbox` |
| `migrations/0002_create_schedule_tables/up.sql` | `scheduler_jobs`, `scheduler_job_cursors`, `scheduler_job_pauses` and `scheduler_job_rejections` (only with the `cron` feature) |
| `migrations/0003_admin/up.sql` | `queue_admin_actions` and `queue_admin_action_tasks` (the tasks each replay or cancel changed); `queue_pauses`; `queue_workers`, `queue_worker_queues`, `queue_worker_task_names`; partial indexes on dead/cancelled tasks (none on `queue_task_attempts`, so closing an attempt can stay a HOT update) |

Every user needs `0003`, whether or not they run the admin UI: cancel, pause and
the worker registry are part of the core crate and always on.

A clone of a schema or database — a logical copy via `pg_dump`/`pg_restore`, or a
physical copy such as a file-level copy of the data directory — copies
`queue_installation.id`, so leases from one copy would match transitions in the
other. Rotate it before any worker or lease-bearing caller uses the copy:
`UPDATE queue_installation SET id = gen_random_uuid();`. A restore to an earlier
point needs the same rotation, even when it is the only copy: rewinding rows can
reissue task ids and `lock_token` fences under the same UUID, so rotate the UUID
before a pre-restore lease can reach the restored database.

The crate's API is the only supported writer of these tables. The one exception
is the relay statements in [Transactional outbox](Worker.md#transactional-outbox): the
poll, and the delete of pending rows. The DDL enforces each row's shape; the
crate's statements keep the lifecycle across rows (one open attempt for a running
task, and a command's topic, payload and pending rows). Direct SQL may read. It
must not insert or transition tasks, attempts or outbox rows. Producers in other
languages are unsupported in 0.1.x, and the crate does not validate rows written
behind its back.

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
