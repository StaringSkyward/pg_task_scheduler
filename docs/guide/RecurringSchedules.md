# Recurring Schedules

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
(see [Enqueue](Enqueue.md)), and return `PayloadNotPreserved` without writing if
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

`ensure_job` is last-writer-wins on a schedule's definition: whichever process
registers last sets it. Roll out a changed definition in the order given in
[Changing a task's arguments](ChangingTaskArguments.md).

A paused schedule has a row in `scheduler_job_pauses`; `jobs::pause` adds it and
`jobs::resume` removes it. `ensure_job` reconciles a schedule's configuration but
never its pause state or `next_run_at`, so a redeploy cannot resume a schedule an
operator paused. `jobs::pause`, `resume` and `delete` are unaudited; the audited
`store::pause_schedule`, `resume_schedule` and `delete_schedule` take an
operator and reason, record them in `queue_admin_actions` and run bounded to 30 s. Deleting a schedule deletes its pause, so a schedule recreated
under the same name does not inherit it. Where a schedule's defect shows
depends on what is wrong:

- **Arguments:** an argument the worker cannot parse dead-letters that
  occurrence's task, and the schedule keeps advancing. Such arguments come from
  direct SQL, or from `CreateJob::new` with the wrong type for the handler.
- **Cron or routing:** a bad cron expression, task name, queue or `max_attempts`
  (only possible through direct SQL, and for a task name or queue only once its
  CHECK is dropped) rejects the schedule, with an error logged, rather than
  stopping other schedules. The rejection is a `scheduler_job_rejections` row
  holding the error, read back as `Job::rejection`, and it is not a pause: the
  cursor stays where it was, and later passes skip the schedule until
  `ensure_job` rewrites its definition, which deletes the rejection. `resume`
  does not clear it. `Job::materializes()` derives from the stored state
  whether the materializer creates the schedule's tasks: not paused, not
  rejected, and a cron that parses. `jobs::get` and `jobs::list` still return
  a schedule whose cron does not parse, as `StoredCron::Invalid`.
