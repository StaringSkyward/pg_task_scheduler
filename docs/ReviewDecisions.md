# Review Decisions and Expected Behaviour

This records what was decided about each finding of the sixteen
whole-repository reviews made before the first release, and what each decision
looks like from outside. Most of the reviews are kept out of the repository, so
each entry restates its finding.

- **Review 01** was run at `ee353a0` and triaged against `cade0a5`. Entries
  1–16 follow its findings in order; entries 17–20 cut across them.
- **Review 02** was run at `8cc77e3`, the head of PR #9. Entries 21–32 follow
  its findings 1–12 in order; entry 33 cuts across them.
- **Review 03** was run at `1390560`, the head of PR #9. Entries 34–42 follow
  its findings 1–9 in order.
- **Review 04** was run at `a3ab225`, the head of PR #9. Entries 43–46 follow
  its findings 1–4 in order; entry 47, approved after its triage, cuts across
  them and earlier entries.
- **Review 05** was run at `6cd99f4`, the head of PR #9. Entries 48–49 follow
  its findings 1–2 in order.
- **Review 06** was run at `21da0b6`, the head of PR #9. Entries 50–52 follow
  its findings 1–3 in order.
- **Review 07** was run at `fecccd3`, the head of PR #9. Entries 53–55 follow
  its findings 1–3 in order.
- **Review 08** was run at `237be0a`, the head of PR #9. Entries 56–69 follow
  its findings 1–14 in order.
- **Review 09** was run at `4b05d6d`, the head of PR #9. Entries 70–82 follow its
  findings 1–13 in order.
- **Review 10** was run at `3adb3f6`. Entries 83–96 follow its findings 1–14 in
  order.
- **Review 11** was run at `3adb3f6` with review 10's fixes uncommitted.
  Entries 97–105 follow its must-fix, should-fix, decision and open items.
- **Review 2026-11-30** was run at `4e7b23d`, main after PR #9 merged
  (docs/reviews/whole-repo-review-20261130-001.md). Entries 106–125 follow its
  findings 1–20 in order, with the design review's revisions
  (docs/reviews/review-20261130-fixes-design-review.md).
- **Review 2026-12-15** was run at `9080557`
  (docs/reviews/whole-repo-review-20261215-001.md, triaged in
  docs/plans/2026-12-15-whole-repo-review-fixes.md). Entries 126–130 follow its
  findings 1–5 in order; findings 6–10 are recorded as deferred. Entries
  131–133 follow its 15 December follow-up items (must-fix 1, should-fix 2 and
  3), triaged in docs/plans/2026-12-15-followup-review-fixes.md.
- **Review 2026-12-16** was run at `876ce13`, main after PR #10 merged, and
  triaged in docs/plans/2026-12-16-release-readiness.md. Entries 134–147 follow
  its findings 1–14 in order.
- **The beta review of 2026-12-16** was run at `2f07695`, main after PR #11 merged
  (docs/reviews/whole-repo-review-20261215-002.md), and planned in
  docs/plans/2026-12-16-beta-readiness.md. Entries 148–152 follow its findings 1–5
  in order; entry 153 is the recovery exercise it asked for.
- **The beta follow-up of 2026-12-17** was run at `90ea9e2`, the head of PR #12, in
  three passes (docs/reviews/whole-repo-review-20261217-001.md to -003.md). Entries
  154–159 cover its findings in the README, the recovery runner, the
  release steps, the admin UI and the test diagnostics. A fourth pass (-004.md), at
  `aab30b9`, gave entries 160 and 161, and a fifth (-005.md), at `288c993`, entries
  162–164. The findings on the saved release
  scripts concern files kept outside the repository, and were fixed there.

It describes the code as shipped. Each entry has a source: **(user)** means the
user decided it; **(call)** means it was a judgement call, open to change.
**Ruling** marks a call made during implementation, recorded in the entry it
affects. Where a later review changed an entry, that entry ends with a
**Changed by review 02**, **Changed by review 03** or **Changed by review 04**
line that says what is different now and links to the later entry. An entry
that entry 47 changed has a **Changed by entry 47** line in the same way. A
**Changed by entry N** pointer (47 to 52, 54 to 56, 62, 66, 68, 70, 72, 73, 74, 75, 77, 79, 80, 81, 86, 89, 90, 91, 92, 93, 94, 96, 106, 113, 116, 119, 120, 134, 144, 148, 149, 150, 151, 155, 156 or 158) says what that entry
changed; when it changes one bullet only, it may sit inside that bullet instead
of ending the entry.

**Existing databases:** the migrations were edited in place, in reviews 01 and
02 (entries 17 and 33), for entry 47 and in review 06 (entry 52's `isfinite`
CHECKs on `completed_at` and `locked_until`) and in review 07 (entry 55's
`queue_timestamptz` domain) and in review 08 (entry 61's attempt-budget CHECKs
and entry 62's admin-action foreign key) and in review 09 (entries 71, 73, 76, 77 and 82); reviews 03, 04 and 05's findings
changed none. Review 10 edited migration 0002 for entry 87's job cursor foreign key,
migration 0001 for entry 89's payload relation and entry 91's attempt-close CHECK. Review 2026-11-30 edited
migration 0001 for entries 106 and 119's outbox relations, 0002 for entry 113's rejection relation and 0003
for entry 122's schedule audit columns. Review 2026-12-15 edited migration 0001
for entry 126's `queue_installation` relation. Review 2026-12-16 edited migration 0003 for entry 141's
index and 0001 for entry 146's. A database built by an earlier
version of this repository must be dropped and recreated.

## Review 01: findings

### 1. A stored schedule that cannot run pauses only itself

- **Finding:** `0 0 31 2 *` parses but never occurs. The materializer's error
  for the missing next occurrence rolled back without pausing the job and ended
  the pass, so one such row, stored by direct SQL, stopped every later schedule
  on every pass.
- **Source:** call.
- **Decision:** Before it writes anything, the materializer parses every
  job-local column of a due schedule: the cron expression, its next occurrence,
  the task name, the queue and `max_attempts`. Any failure pauses that job and
  is logged, and the pass continues. Only database errors end a pass.
- **Why:** One bad row must not block the other schedules. Each of these values
  is local to its job, and only direct SQL can make one invalid.
- **Expected behaviour:**
  - An unsatisfiable oldest job gets a `scheduler_job_pauses` row, and a later
    valid job materializes in the same pass
    (`materialize::unsatisfiable_cron_pauses_its_job_and_later_jobs_still_materialize`).
  - A due job with an invalid stored queue is paused, and the pass continues
    (`materialize::invalid_stored_queue_pauses_its_job_and_the_pass_continues`).
    Before, the bad queue was copied into a task row that then failed to load.
    An invalid task name or `max_attempts` is handled the same way; neither was
    checked here before.
  - The log is an error, `unschedulable job; pausing it`, with the job id and
    the defect (for example `queue: identifier must not be empty`).
- **Changed by review 02:** the materializer no longer reads `job_args` (the
  insert copies them in SQL), and a CHECK keeps `next_run_at` finite, so neither
  can end a pass
  ([entry 23](#23-the-materializer-decodes-nothing-a-stored-value-can-break)).
- **Changed by entry 47:** `scheduler_jobs.task_name` and `queue` have
  identifier CHECKs (`queue` had none), so direct SQL can store an invalid one
  only after dropping its CHECK by hand. The materializer still parses them and
  pauses such a job; the queue test drops `scheduler_jobs_queue_identifier`
  first
  ([entry 47](#47-identifier-columns-carry-the-identifier-rule-as-sql-checks)).
- **Changed by entry 113:** superseded. Such a job is rejected, not paused: the
  materializer inserts a `scheduler_job_rejections` row with the error, leaves
  the cursor alone and logs `unschedulable job; rejecting it`. The tests are now
  `materialize::unsatisfiable_cron_rejects_its_job_and_later_jobs_still_materialize`
  and `materialize::invalid_stored_queue_rejects_its_job_and_the_pass_continues`
  ([entry 113](#113-a-schedule-the-materializer-cannot-run-is-rejected-not-paused)).

### 2. The schedule key prefix is reserved

- **Finding:** A producer can enqueue a task under a schedule occurrence's key.
  The materializer's `ON CONFLICT DO NOTHING` then inserts nothing and still
  advances the schedule, so the occurrence is lost without an error.
- **Source:** call (verdict: valid but overstated).
- **Decision:** No code change. The README documents `schedule:` as a reserved
  task-key prefix.
- **Why:** A collision needs a forged `schedule:<job uuid>:<timestamp to the
  microsecond>` key: another schedule's id and the exact time of one of its
  occurrences. No producer writes that by accident.
- **Expected behaviour:** The README's Recurring Schedules section says: "Task
  keys starting with `schedule:` are reserved for schedule occurrences; a
  producer that uses one can collide with an occurrence, which is then silently
  skipped." The materializer behaves as before.
- **Changed by review 02:** superseded. `enqueue` rejects the prefix with
  `SchedulerError::ReservedTaskKey`, and the README sentence quoted above was
  replaced ([entry 26](#26-enqueue-rejects-the-reserved-schedule-prefix)).

### 3. Retention is the idempotency horizon

- **Finding:** `store::cleanup` took any `Retention`, while only
  `SchedulerBuilder::build` checked that terminal retention was at least
  `Retention::idempotency_horizon`. A direct call with `done: Duration::ZERO`
  freed keys inside the advertised horizon.
- **Source:** call.
- **Decision:** `Retention::idempotency_horizon` is deleted. A `task_key` stays
  reserved for as long as its row exists: `Retention::done` for `done` tasks
  and `Retention::dead` for `dead` and `cancelled` ones.
- **Why:** With one period per terminal status there is nothing for `build`
  and `cleanup` to disagree on. Deleting the second setting fixes the gap
  without adding a check to keep in step.
- **Expected behaviour:**
  - The defaults are 30 days for both, so a key is reserved for 30 days after
    its task finishes.
  - `cleanup(&Retention { done: Duration::ZERO, .. })` deletes finished `done`
    tasks at once and frees their keys. That is now the stated horizon, not a
    bypass.
  - `build()` no longer has a horizon rule; it still rejects any duration over
    5 years.
- **Changed by review 03:** `store::cleanup` applies the same 5-year cap before
  its first delete, so a retention it cannot apply deletes nothing
  ([entry 39](#39-cleanup-checks-retention-before-its-first-delete)).

### 4. Identifiers are checked when read from the database

- **Finding:** `TaskName`, `TaskKey`, `QueueName` and `WorkerId` validated in
  their constructors, but their Diesel decoding wrapped any database string, so
  a row written by direct SQL with `queue = ''` loaded as `QueueName("")`.
- **Source:** call. It reverses the earlier decision, in `ids.rs`, to trust
  values read back from the database.
- **Decision:** Every validated string newtype decodes through
  `TryFrom<String>`, using `#[diesel_newtype(try_from)]` from
  `diesel-derive-newtype` 2.1.3. That covers `TaskName`, `TaskKey`,
  `QueueName`, `WorkerId`, `ScheduleName`, `EffectName`, `Topic` and
  `CommandKey`. The materializer reads its columns as plain strings and parses
  them itself (entry 1), and so does the claim for `task_key`.
- **Why:** A value of a validated type must satisfy its rule wherever it came
  from.
- **Expected behaviour:** Reading a row with an invalid identifier is
  `SchedulerError::Database`, with a message naming the rule
  (`identifier_checks::decode_error_names_the_identifier_rule`). A read that
  includes such a row fails as a whole: an admin list containing it shows an
  error, and other lists keep working. `TaskId`, `LockToken` and `JobId` have
  no rule and decode as before. The claim is the exception: it commits in one
  statement before decoding, so it reads `task_key` as text and checks each
  row itself. A claimed row whose key breaks the rule (`queue_tasks` has no
  identifier CHECK, so a raw-SQL producer can write one) is logged at error
  level and marked `dead` through `fail_permanently`, with its attempt closed
  and `last_error` `invalid task_key: <rule>`. The rest of the batch is
  returned (`claim::claim_dead_letters_a_row_with_an_invalid_task_key_and_returns_the_rest`).
  `task_name` and `queue` cannot be invalid there, because the claim matches
  them against valid values.
- **Changed by review 02:** the claim also parses the payload, the attempt
  number and `max_attempts` per row, dead-letters by the ownership key instead
  of through `fail_permanently`, and logs and skips a row it cannot dead-letter
  instead of failing the call
  ([entry 22](#22-claim-dead-letters-any-row-that-fails-conversion)).
- **Changed by review 04:** the claim returns a row with an invalid key in
  `ClaimBatch::poisoned` instead of dead-lettering it, and the worker
  dead-letters it after dispatching the rest; the test is now
  `claim::claim_poisons_a_row_with_an_invalid_task_key_and_returns_the_rest`
  ([entry 45](#45-claim-returns-poisoned-rows-for-the-caller-to-dead-letter)).
  `store::task` reads `task_key` as text too, so such a row can be opened, with
  `TaskView.task_key` as `StoredTaskKey::Invalid`
  ([entry 44](#44-a-dead-letter-with-an-invalid-task-key-can-be-opened)).
- **Changed by entry 47:** every identifier column, `queue_tasks.task_key`
  among them, now has an identifier CHECK, so a raw-SQL producer can no longer
  write an invalid key, name or queue. The decode checks and the claim's
  key check stay, for a database whose CHECK was dropped by hand; the decode
  and claim tests drop the named constraint first
  ([entry 47](#47-identifier-columns-carry-the-identifier-rule-as-sql-checks)).

### 5. The schema puts optional and multi-valued facts in their own relations

- **Finding:** The schema was intentionally wide, with nested relations: a
  worker's queues in a JSONB column and its task names in an array, with no keys
  against repeats. The repository did not show these were needed.
- **Source:** user for the policy and the outbox exception; call for the other
  exceptions and the new CHECKs.
- **Decision:** A nullable fact, or a nested collection, that varies
  independently of its entity moves to a relation of its own. The NOT NULL
  attributes of one entity stay together.
  - `scheduler_jobs.is_paused` became `scheduler_job_pauses (job_id, paused_at)`,
    which cascades from its job, like `queue_pauses`.
  - `queue_workers.queues` became `queue_worker_queues (worker_id, queue,
    slot_limit, in_use, last_finished_at)`, keyed `(worker_id, queue)`.
  - `queue_workers.task_names` became `queue_worker_task_names (worker_id,
    task_name)`, keyed by both.
  - The registry no longer copies each queue's `paused` flag; `store::workers`
    reads it from `queue_pauses` when it lists the workers.
  - New CHECKs: on `queue_task_attempts`, `attempt_no >= 1` and
    `(finished_at IS NULL) = (outcome IS NULL)`; on `queue_admin_actions`, one
    shape per action (see the
    [design](SchedulerDesign.md#queue_admin_actions)).

  The documented exceptions are `queue_tasks`, `queue_outbox.published_at`
  (user), the attempt close columns, `queue_admin_actions`, and the registry's
  display-only nullable columns. Each reason is in
  [Normal Form](SchedulerDesign.md#normal-form).
- **Why:** The user asked for a 6NF schema. The exceptions are kept only where a
  state-shape CHECK, an action shape or a hot query needs the columns in one
  row.
- **Expected behaviour:**
  - **Schedule pause:** `jobs::pause` adds a pause row and `jobs::resume`
    deletes it. `ensure_job` adds one only when it creates a schedule from a
    `Paused` spec, and otherwise never touches it, so a redeploy keeps a
    schedule paused
    (`jobs::created_paused_job_is_paused_and_ensure_keeps_it_paused`).
    Deleting a schedule deletes its pause, so one recreated under the same
    name starts active (`jobs::recreated_schedule_is_not_paused`).
  - **`updated_at`:** pausing or resuming a schedule, and the materializer's
    own pause, no longer change `Job.updated_at`.
  - **Locking:** `jobs::pause` and `jobs::resume` lock the job row
    `FOR KEY SHARE`, so it cannot be deleted before the pause row references
    it. They wait for an in-flight materialization of that job, and the
    materializer (`FOR UPDATE SKIP LOCKED`) skips a job while one of them
    holds the lock. That lock alone does not close the race: `SELECT_DUE`'s
    pause anti-join reads the statement's snapshot, and a pause does not
    change the job row, so a pause that commits after that snapshot but
    before the materializer locks the row would not be re-checked, and one
    more occurrence would be inserted. So once it holds the row lock, the
    materializer re-reads `scheduler_job_pauses` in a new statement and
    skips the job if a pause is there. A pause that comes later blocks on
    that lock until the materializer commits.
  - **Admin role:** PostgreSQL requires UPDATE privilege for `FOR KEY SHARE`,
    so the admin role keeps `UPDATE` on `scheduler_jobs` and needs `SELECT`,
    `INSERT` and `DELETE` on `scheduler_job_pauses` (`admin/README.md`).
  - **Registry write:** one transaction of five statements per worker every
    `registry_interval`, not one upsert: upsert the worker row, delete the
    queues it no longer reports, upsert its queues, delete the task names it no
    longer has, insert the rest. A worker that re-registers with fewer queues
    loses the old rows
    (`registry::reregistering_with_fewer_queues_drops_the_old_ones`). Ruling:
    that test reuses one registration, because a fresh worker id each time
    would not exercise the delete.
  - **Registry reads:** a worker's queues are listed by queue name, not in
    configuration order. A pause shows on every serving worker as soon as it
    commits (`registry::paused_is_read_when_listed`). Removing a worker removes
    its queue and task-name rows (`registry::removing_a_worker_removes_its_queues_and_names`).
  - **CHECKs:** an attempt numbered 0, an open attempt with an outcome, and an
    admin action of the wrong shape are rejected
    (`schema_checks::attempt_number_starts_at_one`,
    `schema_checks::attempt_cannot_close_without_an_outcome`,
    `schema_checks::admin_action_shape_is_checked`).
- **Changed by review 02:** the policy is named 5NF, with optional and
  multi-valued facts in their own relations, not a form of 6NF, and the
  approved exceptions now include the `scheduler_jobs` cursor and every
  observed registry value
  ([entry 24](#24-the-schema-is-in-5nf-with-approved-6nf-exceptions)). `due_at`
  and `next_run_at` have `isfinite` CHECKs (entries 22 and 23). The materializer
  enforces the READ COMMITTED its pause re-check needs
  ([entry 25](#25-the-materializer-runs-at-read-committed)), and
  `store::workers` reads the registry in one statement
  ([entry 31](#31-the-worker-registry-is-read-in-one-statement)).

### 6. A conflicting outbox effect is an error

- **Finding:** `complete_with_outbox` returned `Ok(false)` when the task's
  effect already existed, even with a different command key, topic or payload,
  so a completion could commit next to an older, incompatible command.
- **Source:** call. The review's trigger, cancel and replay, cannot happen,
  because a completed task is `done` and neither cancellable nor replayable.
  The real one is a `task_key` reused after cleanup while its outbox row, still
  unpublished or within its own retention, survives.
- **Decision:** `complete_with_outbox` returns `OutboxWrite::Inserted` or
  `OutboxWrite::AlreadyPresent`. An existing `(task_key, effect_name)` row with
  a different `command_key`, `topic` or `payload` is
  `SchedulerError::OutboxConflict`, and the completion rolls back.
- **Why:** A duplicate must mean the same command; anything else needs an error
  channel.
- **Expected behaviour:**
  - The same effect with the same content is `AlreadyPresent`
    (`transitions::same_effect_and_content_is_already_present`); payloads are
    compared as canonical JSONB text, so key order and whitespace do not matter
    (`transitions::outbox_payload_key_order_is_not_a_conflict`) but numeric
    scale does: `{"n":1}` against `{"n":1.0}` is `OutboxConflict`, because a
    receiver decodes them apart
    (`transitions::outbox_payload_scale_difference_is_a_conflict`).
  - Different content is `OutboxConflict`, and the task stays `running` with
    its attempt open
    (`transitions::same_effect_with_different_content_conflicts_and_rolls_back`).
    A handler that propagates it with `?` fails the task permanently. (Changed by
    entry 66: `?` no longer converts; the handler classifies it.)
  - A `command_key` already used by another task still fails on its unique
    constraint (`transitions::command_key_collision_across_tasks_fails`).
  - The example app ignores the `OutboxWrite` value, and turns any error,
    including a conflict, into a retry.
- **Changed by review 02:** the example app fails the task permanently on an
  `OutboxConflict`
  ([entry 32](#32-ci-checks-the-minimum-rust-and-postgresql-18)).
- **Changed by entry 106:** superseded. A command belongs to the task row that
  emitted it; `OutboxWrite`, `AlreadyPresent` and the content comparison are
  gone, `complete_with_outbox` returns `()`, and a `command_key` held by another
  row is `OutboxConflict` ([entry 106](#106-an-outbox-command-belongs-to-the-task-row-that-emitted-it)).

### 7. A schedule has its own name and a typed constructor

- **Finding:** `CreateJob::new` took a `TaskName` and any `Serialize` value, so
  a schedule could pair a handler with the wrong argument type, and every
  occurrence then died at deserialization. The schedule's unique name was also
  its task name, so one handler could have only one schedule.
- **Source:** user (a separate schedule identity); call (the typed
  constructor).
- **Decision:**
  - `scheduler_jobs.name` is the schedule's own unique name (`ScheduleName`),
    and the new `scheduler_jobs.task_name` selects the handler.
  - `CreateJob::for_task::<T>(name, cron, max_attempts, lifecycle, args:
    T::Args)` takes `T::NAME` and `T::QUEUE`.
  - `CreateJob::new(name, task_name, …)` stays as the untyped boundary, for a
    task whose type is not at hand, with the `default` queue.
  - `.queue(..)` overrides the queue for either.
- **Why:** The schedule producer gets the same link between task and arguments
  as `enqueue::<T>`, and several schedules can run one handler.
- **Expected behaviour:**
  - Two schedules can run one task (`jobs::two_schedules_can_run_one_task`).
    An occurrence runs the task name, not the schedule name
    (`materialize::occurrence_runs_the_task_name_not_the_schedule_name`).
  - `for_task` takes the name and queue from the task
    (`jobs::for_task_takes_name_and_queue_from_the_task`).
  - `ensure_job` also reconciles `task_name` on conflict.
  - `GET /api/jobs` rows gain `task_name` (entry 18).
  - The example app builds its `digest` schedule with `for_task::<Digest>`.
- **Changed by review 02:** `ensure_job` inserts again when a concurrent delete
  removes the schedule it is reconciling
  ([entry 30](#30-ensure_job-survives-a-concurrent-delete)).

### 8. Public views are sums of the states the database allows

- **Finding:** `TaskView` and `TaskRow` carried a status beside optional owner,
  expiry and completion fields; `Attempt` optionalized its finish time and
  outcome; `AdminAction` combined a tag with optional targets. Shapes the CHECKs
  forbid were representable, and browse cursors filled missing fields with
  year-1 or year-9999 timestamps.
- **Source:** call.
- **Decision:**
  - `TaskState` is `Queued`, `Running { locked_by, locked_until }` or
    `Finished { status: TerminalStatus, completed_at }`. It replaces the status
    and three optional fields on `TaskView` and `TaskRow`, and
    `TaskState::status()` gives the old `TaskStatus`.
  - `AttemptState` is `Open` or `Closed { finished_at, outcome }`, on `Attempt`
    and in `TaskRow.attempt: Option<AttemptRun>`.
  - `max_attempts` is `MaxAttempts` on `TaskView`, `TaskRow`, `ClaimedTask` and
    `TaskContext`.
  - Browse cursors are built fallibly.
  - `AdminAction` carries an `AdminActionTarget` (`Task`, `Bulk` or `Queue`),
    and `AdminAction::kind()` is derived from it.
- **Why:** A consumer should not have to rediscover the state-shape rules, and
  a corrupt row should be an error, not a plausible timestamp.
- **Expected behaviour:**
  - Every shape the CHECKs allow decodes, and every other shape, or an unknown
    status or outcome, is `SchedulerError::Invariant`
    (`models::state_tests::task_state_accepts_each_checked_shape`,
    `models::state_tests::task_state_rejects_shapes_the_checks_forbid`,
    `models::state_tests::attempt_state_pairs_finish_and_outcome`).
  - A running or finished page given a row in another state returns
    `Invariant` instead of a substitute timestamp
    (`browse::tests::cursor_builders_reject_a_row_in_the_wrong_state`). The
    year-1 and year-9999 bounds remain only as the first page's starting point.
    **Changed by entry 52:** a first page binds `NULL` for its timestamp and
    starts from `-infinity` or `infinity`; the year-1 and year-9999 bounds are
    gone
    ([entry 52](#52-browse-pages-start-from-infinity-not-year-1-or-9999)).
  - `TaskRow.attempt` is `None` when no attempt carries the task's current
    `lock_token`: never claimed, or replayed since. Ruling: this doc fix and the
    cursor test were folded into the work on entry 10, which touched the same
    code.
  - An admin action row whose columns do not fit its action is `Invariant`
    (`admin action row violates its shape`). The table's CHECK makes that
    unreachable for rows written since.
  - `claim` reads `max_attempts` through `MaxAttempts`; a stored value below 1,
    which the CHECK forbids, would be `Invariant`.
  - The admin JSON and pages show the same values as before (entry 18).
- **Changed by review 02:** `TaskLease.attempt_no` and `Attempt.attempt_no` are
  `AttemptNo`, and the attempt counts on `TaskView` and `TaskRow` are `u32`
  ([entry 29](#29-store-inputs-have-checked-types)). A claimed row whose
  `max_attempts` is below 1 is dead-lettered, not `Invariant`
  ([entry 22](#22-claim-dead-letters-any-row-that-fails-conversion)).
- **Changed by review 04:** the claim returns such a row as poisoned, and the
  worker dead-letters it
  ([entry 45](#45-claim-returns-poisoned-rows-for-the-caller-to-dead-letter)).

### 9. Intervals must be at least one microsecond

- **Finding:** Durations were checked at nanosecond resolution, then truncated
  to PostgreSQL's microseconds. A 3 ns lease passed `build()` and was stored as
  zero, so every completion lost ownership.
- **Source:** call.
- **Decision:** `build()` rejects a lease, heartbeat, poll, reaper or registry
  interval under 1 µs, the resolution PostgreSQL stores.
- **Why:** One rule at the builder covers the case the review demonstrated.
- **Expected behaviour:** A 3 ns lease fails to build with `lease_duration
  must be at least 1 microsecond`, and a 999 ns poll interval with `heartbeat,
  poll, reaper and registry intervals must be at least 1 microsecond`; 1 µs
  builds (`builder::tests::build_rejects_intervals_below_one_microsecond`).
  Retry delays, jitter, the crash-retry delay, the shutdown timeout and
  retention may still be zero. `store::claim` and `store::heartbeat` take a
  `LeaseDuration`, with the same bounds as the builder's lease. Store functions
  that take a delay as a `Duration`, such as `store::retry`, truncate it to
  microseconds, and one too large for a PostgreSQL interval is
  `SchedulerError::Config`.
- **Changed by review 02:** the store functions took any `Duration`, and
  `pg_interval` saturated a huge one. The lease is now a `LeaseDuration`,
  checked before the other settings, with its own messages; the shared message
  named the lease too ([entry 29](#29-store-inputs-have-checked-types)).

### 10. Limits and counts have types that fit their bounds

- **Finding:** A queue limit of `usize::MAX` built and then panicked when the
  semaphore was made. Page limits and count caps were `i64`, so
  `running_page(..., i64::MAX)` overflowed `limit + 1`, negative values reached
  SQL, and a deserialized cursor position could overflow.
- **Source:** call.
- **Decision:**
  - A queue limit above `tokio::sync::Semaphore::MAX_PERMITS` is a `Config`
    error at `build()`.
  - Page limits and count caps are `NonZeroU32`: the store's page functions,
    `admin_actions`, `count_cancellable`, `count_replayable`, the four
    `OverviewParams` caps, `AdminConfig.page_size`, and the standalone server's
    `count_cap`.
  - Cursor position arithmetic is checked, and an overflow is
    `SchedulerError::InvalidCursor`.
- **Why:** A function that returns `Result` should never panic on, or
  reinterpret, a value it accepted.
- **Expected behaviour:**
  - `MAX_PERMITS` builds and `MAX_PERMITS + 1` fails
    (`builder::tests::build_rejects_queue_limit_above_semaphore_max`).
  - The largest page limit works (`browse::largest_page_limit_does_not_overflow`).
  - A queued cursor at position `i64::MAX` is `InvalidCursor`
    (`browse::queued_cursor_at_max_position_is_invalid`).
  - The admin Queued list answers a forged cursor whose position would overflow
    with 400 `invalid cursor`.
  - `count_cap = 0` in the standalone TOML fails at load
    (`config::tests::rejects_zero_count_cap`).
- **Changed by review 02:** batch sizes are `NonZeroU32` too: `store::claim`,
  `store::reap_expired`, `Retention.batch_size`, and the builder's
  `claim_batch_size` and `reaper_batch_size`
  ([entry 29](#29-store-inputs-have-checked-types)).

### 11. Retry backoff doubles until it reaches the cap

- **Finding:** `retry_delay` clamped the exponent at 31, so with a 1 ns base and
  a 300 s cap, attempts from 33 on stayed at about 2.1 s.
- **Source:** call.
- **Decision:** The delay is exactly `min(base · 2^(n−1), max)`, plus jitter,
  for every attempt `n`. It is computed in nanoseconds as a `u128`, with the
  doubling count clamped to 127 and a saturating multiply.
- **Why:** The documented rule should hold for every accepted setting. Ruling:
  saturating arithmetic is allowed here despite the rule against silent
  defaults, because 2^127 ns is far above the 5-year limit on `max`, so neither
  the clamp nor the saturation can change the result.
- **Expected behaviour:** With a 1 ns base, attempt 34 waits 2^33 ns, and
  attempt 40 and `i32::MAX` wait exactly `max`
  (`worker::tests::retry_delay_keeps_doubling_past_attempt_32`). Attempt numbers
  below 1 count as attempt 1 (entry 19).
- **Changed by review 02:** `retry_delay` takes an `AttemptNo`, so no attempt
  number below 1 reaches it ([entry 29](#29-store-inputs-have-checked-types)).

### 12. A bulk result says why it stopped

- **Finding:** Bulk actions stop at a short `SKIP LOCKED` batch and then reported
  `more_remain = false`, though locked matching rows could remain; `true` after
  an exactly full last batch did not prove more existed either. The page hid
  its Continue button on `false`.
- **Source:** call.
- **Decision:** `BulkOutcome.stopped` is `BulkStop::BudgetSpent` (a full batch
  ended after the budget) or `BulkStop::ShortBatch` (a batch came back short:
  the matches ran out, or locked rows were skipped). It replaces `more_remain`.
  The admin result page offers a re-run after either.
- **Why:** The outcome should state what the call observed, not a conclusion it
  cannot draw.
- **Expected behaviour:**
  - With one matching row locked elsewhere, bulk cancel changes nothing and
    returns `ShortBatch` (`bulk::bulk_cancel_that_skips_a_locked_row_reports_short_batch`).
  - The result page always has a form that re-posts the same name, queue, error
    filter, typed name and reason as a new action
    (`actions::bulk_cancel_runs_and_offers_rerun`). After `BudgetSpent` its
    button is Continue, with `More tasks may match.`
    (`actions::tests::budget_spent_result_offers_continue`). After `ShortBatch`
    it is Run again, with `Finished, or some rows were locked by other work and
    skipped; run again to catch them.`
  - Ruling: that note was softened from "Rows locked by other work were
    skipped", because a short batch is also how a normal run finishes, and the
    page must not claim more than the call knows.
- **Changed by entry 73:** Continue posts only the action id and runs more
  batches of that action (`store::resume_bulk`); Run again still re-posts the
  fields as a new action
  ([entry 73](#73-admin-actions-record-the-tasks-they-changed-continue-resumes-an-action)).

### 13. The design docs are self-contained

- **Finding:** `SchedulerDesign.md` called a specification normative that is not
  in the repository, and source comments cited its section numbers (`§18`,
  `§10.2`), which no reader could resolve.
- **Source:** user.
- **Decision:** `SchedulerDesign.md` is the design, with no outside
  specification: the invariants and rationale it relied on are written into it,
  and a "Design choices" table replaces the list of deviations. Every `§`
  reference in the code either describes its rule in place or names a
  `docs/AdminUI.md` entry. This record keeps the review's history apart from
  the design.
- **Why:** The crate's most important correctness claims must be checkable from
  the repository.
- **Expected behaviour:** `grep -rn "§" src admin/src` finds only
  `docs/AdminUI.md §N.M` references. No document in the repository links to a
  file outside it. No automated link check was added.

### 14. Manifest metadata needed no change

- **Finding:** The manifests lacked description, license, repository and
  `rust-version`.
- **Source:** call.
- **Decision:** No change: PR #8 had already added them (see
  [Publishing](Publishing.md)). A CI job on the minimum Rust version stays
  optional.
- **Expected behaviour:** Both crates declare `license = "MIT"`, a description,
  the repository and `rust-version = "1.88"`. CI builds and tests on the
  toolchain pinned in `rust-toolchain.toml` (1.100.0), and uses nightly only
  for the format check. Its `msrv` job checks the workspace, with every
  feature, on Rust 1.88
  ([Publishing, entry 10](Publishing.md#10-minimum-rust-version-is-188)).
- **Changed by review 02:** CI had no job on Rust 1.88, so a newer language
  feature could raise the real minimum unnoticed
  ([entry 32](#32-ci-checks-the-minimum-rust-and-postgresql-18)).

### 15. Example app integration tests are deferred

- **Finding:** The example's database guarantees (rollback of the first
  attempt, one order and one outbox row per task, publish after delivery) are
  checked by hand, not by tests.
- **Source:** call.
- **Decision:** Deferred until after 0.1.0.
- **Why:** The core crate's tests cover the primitives the example composes, and
  the example is not published.
- **Expected behaviour:** The example keeps its three pure unit tests; its
  walkthrough was checked from the command line
  ([Example app decisions, §6.3](ExampleApp.md#63-behavioural-checks-were-driven-from-the-command-line)).
- **Changed by review 02:** nothing; it stays deferred
  ([entry 32](#32-ci-checks-the-minimum-rust-and-postgresql-18)).

### 16. Outbox identities are typed and NUL is rejected

- **Finding:** `OutboxCommand` took plain strings for its effect, command key
  and topic, so empty or swapped values were accepted. Identifier validation
  accepted NUL, which PostgreSQL text cannot store, so the error came from the
  database instead.
- **Source:** call.
- **Decision:**
  - `EffectName` and `Topic` follow the identifier rule: 1 to 255 characters,
    no leading or trailing whitespace.
  - `CommandKey` is non-empty and at most 2048 bytes, a margin below the
    B-tree entry limit (about 2704 bytes) of the outbox's unique index; hash
    an over-long `(task_key, effect_name)` encoding.
  - Every identifier constructor rejects NUL (`IdentifierError::ContainsNul`).
- **Why:** These values identify and route a command, so they get the same
  boundary as the queue's own identifiers.
- **Expected behaviour:** `ids::identifier_tests::nul_is_rejected`,
  `ids::identifier_tests::effect_name_and_topic_follow_the_identifier_policy`
  and `ids::identifier_tests::command_key_allows_long_values_and_spaces`. The
  three types are exported from the crate root, and the README and the example
  app build commands with them.
- **Changed by review 02:** `CommandKey` had no length limit
  ([entry 28](#28-a-command-key-is-at-most-2048-bytes)).
- **Changed by entry 106:** `EffectName` is removed; the test is now
  `ids::identifier_tests::topic_follows_the_identifier_policy`
  ([entry 106](#106-an-outbox-command-belongs-to-the-task-row-that-emitted-it)).

## Review 01: cross-cutting decisions

### 17. The migrations were edited in place

- **Source:** user.
- **Decision:** `0001`–`0003` were rewritten into their final form, and no
  `0004` was added. `0001` creates `queue_tasks` and `queue_task_attempts` with
  the `cancelled` status, `admin_action_id` and the attempt CHECKs. `0003` no
  longer alters earlier tables: it creates its own tables and two partial
  indexes on `queue_tasks`. The old replay table, with `0003`'s copy and drop
  of it, is gone.
- **Why:** The first release should ship a schema with no upgrade history.
- **Expected behaviour:**
  - A database that ran the earlier migrations has different tables (for
    example `scheduler_jobs.is_paused` and the JSONB `queue_workers.queues`),
    and must be dropped and recreated. There is no upgrade path, and a
    migration runner that tracks applied versions will not re-run the edited
    files.
  - The example app needs `docker compose down -v` once.
  - The integration tests build a fresh schema for each test.
  - [Admin UI decisions §9](AdminUI.md#9-upgrade) and
    [Publishing, entry 12](Publishing.md#12-the-readme-describes-the-first-release-not-its-history)
    are marked accordingly.
- **Changed by review 02:** two CHECKs were added the same way
  ([entry 33](#33-the-migrations-were-edited-in-place-again)).

### 18. The admin JSON API keeps its wire fields

- **Source:** call.
- **Decision:** The JSON keeps `status`, `locked_by` and `completed_at` on
  tasks, and `is_paused` on jobs, derived from the new types. Jobs gain
  `task_name`.
- **Why:** A JSON client should not break because the Rust types changed shape.
- **Expected behaviour:** `GET /api/tasks/:id` returns the same fields as
  before; `max_attempts` is now serialized from a `u32`, which is the same JSON
  for every valid value. `GET /api/jobs` rows are `id`, `name`, `task_name`,
  `cron_expression` and `is_paused` (`api::list_jobs_returns_view`). Ruling: the
  names `is_paused` in `admin/src/api.rs` and `admin/tests/api.rs` are this
  wire field, kept on purpose.
- **Changed by review 03:** `GET /api/tasks/:id` gains `payload`, tagged
  `json` or `unreadable`
  ([entry 36](#36-producers-reject-payloads-the-worker-cannot-parse)).
- **Changed by review 04:** `task_key` in `GET /api/tasks/:id` is no longer a
  string. It is tagged like `payload`: `{"valid": "<key>"}`, or
  `{"invalid": {"text", "error"}}` for a stored key that breaks the identifier
  rule ([entry 44](#44-a-dead-letter-with-an-invalid-task-key-can-be-opened)).

### 19. Left out of scope

- **Source:** call.
- **Decision:** These stay as they are:
  - `TaskLease` keeps public fields. It is a fencing credential checked by
    PostgreSQL, and a private constructor would not replace that check.
  - Attempt numbers stay `i32`; a typed attempt number is deferred, so
    `retry_delay` counts an attempt number below 1 as 1.
  - `Count { value, capped }` is unchanged.
  - `OutboxCommand.command_key` stays caller-chosen.
- **Expected behaviour:** No change in these APIs.
- **Changed by review 02:** attempt numbers are now `AttemptNo`, so the second
  item no longer holds ([entry 29](#29-store-inputs-have-checked-types)). The
  other three are unchanged.

### 20. Every change is also linted with default features

- **Source:** call (Ruling).
- **Decision:** Each change was checked with
  `cargo clippy --workspace --all-targets -- -D warnings` (default features),
  as CI runs it, as well as with `just build::check`.
- **Why:** `just build::check` lints only with `--all-features`. A
  `#[cfg(feature = "cron")]` left on the wrong import broke the default build,
  and only the default-feature run caught it.
- **Expected behaviour:** Clippy passes with default features and with all
  features, and the library also builds with none
  (`cargo check --no-default-features --lib`).

## Review 02: findings

### 21. A transition checks the lease after it locks the row

- **Finding:** The ownership predicate compared `locked_until` with
  `clock_timestamp()` while the scan located the row. After a lock wait,
  PostgreSQL re-evaluates a statement's `WHERE` only when the blocker updated
  the row, so a transition that waited behind a transaction that only locked
  the row went ahead with no fresh expiry check: `complete` returned `Ok(())`
  after the lease had expired. The README also said a late transaction rolls
  back, which a caller that commits after `complete` can defeat.
- **Source:** user (fix both the SQL and the docs).
- **Decision:**
  - Heartbeat, `lock_owned`, `complete`, `complete_with_outbox`, `release`,
    `retry` and `fail_permanently` first lock the task row in a statement of
    their own, then run the ownership-guarded statement as a new statement in
    the same transaction. Under READ COMMITTED that statement takes a fresh
    snapshot and evaluates `clock_timestamp()` after the wait. Heartbeat is now
    a transaction.
  - Ruling: the lock statement matches the ownership identity,
    `SELECT id FROM queue_tasks WHERE id = $1 AND locked_by = $2 AND
    lock_token = $3 FOR UPDATE`, not the id alone as the spec said, and expiry
    stays in the second statement. A stale or fenced worker then fails at once
    instead of waiting on, or deadlocking with, the current owner's lock, and
    expiry is still checked after any wait. If wrong, revert to the id alone
    (one line).
  - The worker's lease keeper runs each heartbeat on a spawned task. When the
    handler finishes, or the local deadline passes, the lease keeper is
    dropped; a heartbeat dropped with it would leave its connection idle in a
    transaction, holding the row lock that the handler's completion then waits
    behind. The worker puts no timeout on its completion, retry and failure
    calls, so outside shutdown's final abort the heartbeat is the only
    transition it drops. A heartbeat task that panics is counted as a failed
    heartbeat.
  - The README and [Concurrency Model](Concurrency.md#ownership) say that the
    lease is checked when the transition runs, and that the row lock it takes
    keeps the reaper away until the caller's transaction ends. A direct store
    caller that commits after `locked_until` still holds exclusive ownership;
    the docs no longer say the late commit rolls back.
    **Changed by [entry 56](#56-a-dropped-db-contained-handlers-lock-ends-within-one-lease-of-its-last-statement):**
    that holds while the transaction is not idle longer than the lease left
    when it called `lock_owned`; past that the server ends the session and the
    transaction rolls back. For runtime handlers the
    whole transaction, including its commit, must finish within the lease: a
    handler holding the row lock (`lock_owned`) blocks every heartbeat, and the
    worker drops a handler whose lease deadline passes, abandoning its
    transaction.
- **Why:** The hard-lease promise must hold when the check runs, after any
  wait. Exclusive ownership was never at risk, because the reaper skips locked
  rows; the expiry promise was.
- **Expected behaviour:**
  - A `complete` or heartbeat that starts before expiry, waits past
    `locked_until` on a row lock held by another transaction, and resumes when
    that transaction rolls back, returns `LostOwnership`.
    **Changed by [entry 70](#70-every-transition-bounds-its-transaction-before-it-locks):**
    the wait now ends at expiry with the bound's statement or lock timeout,
    before the holder releases, and changes nothing
    (`transitions::complete_waiting_on_a_lock_gives_up_at_expiry`,
    `transitions::heartbeat_waiting_on_a_lock_gives_up_at_expiry`). The check
    after the wait still covers a wait that ends within the bound's rounding.
  - A worker whose `lock_token` was bumped by a replay or a reclaim gets
    `LostOwnership` without waiting on the new owner's lock.
  - After a DB-contained handler commits while a heartbeat waits on its lock,
    no connection is left idle in a transaction
    (`worker::db_contained_handler_survives_heartbeat_while_holding_row_lock`).
  - Each transition runs one more statement.
- **Changed by review 03:** the lease keeper takes the connection itself and
  spawns only the transaction, which waits for the row lock at most until the
  local deadline and renews nothing once its dispatch has ended
  ([entry 35](#35-a-heartbeat-is-bounded-by-the-lease-and-ends-with-its-dispatch)).

### 22. Claim dead-letters any row that fails conversion

- **Finding:** Claim commits its batch in one statement before Rust reads the
  rows. `payload` and `due_at` were decoded with the result, so a row
  PostgreSQL accepts but Rust cannot read (JSONB `{"x":1e500}`, or
  `due_at = '-infinity'`) failed the whole call after every row of the batch
  was `running`; the healthy rows then lost attempts to the reaper. The
  dead-letter path for an invalid `task_key` (entry 4) also used `?`, so an
  error there withheld the rest of the batch.
- **Source:** call.
- **Decision:**
  - `queue_tasks.due_at` has `CHECK (isfinite(due_at))`. A claimed row is due,
    so it is finite and at most `now()`, which chrono can represent.
    **Changed by entry 55:** the column is `queue_timestamptz`, which is finite
    and below chrono's limit, in place of the CHECK.
  - Claim reads `payload` as text and parses it per row. A row whose attempt
    number, `task_key`, payload or `max_attempts` fails to convert is logged at
    error level (`claimed task is unusable; marking it dead`) and dead-lettered
    on its own: the task and its attempt become `dead`, and `last_error` names
    the field (for example `invalid payload: …`).
  - Dead-lettering is keyed by the ownership identity (task id, worker,
    `lock_token`) and takes the same lock-then-check path as
    `fail_permanently`. No `TaskLease` is built for a row that failed
    conversion.
  - An error while dead-lettering, such as lost ownership or a database error,
    is logged (`could not dead-letter the task; skipping it`) and that row is
    skipped. It never withholds the healthy rows.
- **Why:** The claim has already committed, so a defect in one row must stay in
  that row.
- **Expected behaviour:**
  - Inserting `due_at = '-infinity'` fails the CHECK
    (`schema_checks::infinite_due_at_is_rejected`).
  - From a batch of a `{"x":1e500}` row and a healthy one, claim returns the
    healthy one, and the other is `dead` with its attempt closed `dead`
    (`claim::claim_dead_letters_a_row_whose_payload_does_not_parse_and_returns_the_rest`).
    In a running worker the healthy task completes
    (`worker::healthy_task_in_a_batch_with_a_bad_payload_runs`).
  - A row whose `max_attempts` is below 1 is dead-lettered; it used to fail the
    claim with `Invariant` (entry 8). The `max_attempts` CHECK and the claim's
    `attempts + 1` make that branch and the attempt-number one unreachable
    through the schema; they guard the row anyway.
  - Unchanged: a task dead-lettered for its payload still fails to decode in
    `store::task`, the one view that reads the payload, as entry 4 accepts for
    reads.
- **Changed by review 03:** `enqueue` and `CreateJob` reject a payload the claim
  could not parse, and `store::task` returns an unparseable payload as
  `TaskPayload::Unreadable` instead of failing, so the last item no longer
  holds ([entry 36](#36-producers-reject-payloads-the-worker-cannot-parse)).
  The dead letter's error text has each NUL escaped
  ([entry 37](#37-task-diagnostics-escape-nul)).
- **Changed by review 04:** `claim` no longer dead-letters. It returns a
  `ClaimBatch`: the typed claims in `ready`, and each row that fails conversion
  in `poisoned`, still leased and untouched, with the same reason text.
  `store::dead_letter` fails a poisoned row by the same ownership key and
  lock-then-check path. The worker dispatches the ready rows first, then logs
  and dead-letters the poisoned ones on a task of its own, with the same log
  messages, so a slow dead-letter cannot spend a healthy row's lease
  ([entry 45](#45-claim-returns-poisoned-rows-for-the-caller-to-dead-letter)).
  The payload test is now
  `claim::claim_poisons_a_row_whose_payload_does_not_parse_and_returns_the_rest`,
  and dead-letters each poisoned row itself.

### 23. The materializer decodes nothing a stored value can break

- **Finding:** The due-schedule query decoded `next_run_at` as a timestamp and
  `job_args` as JSON before the per-job quarantine of entry 1. An oldest
  schedule with `next_run_at = '-infinity'` failed every pass without being
  paused, so no later schedule ran.
- **Source:** call.
- **Decision:**
  - `scheduler_jobs.next_run_at` has `CHECK (isfinite(next_run_at))`. A due
    cursor is finite and at most `now()`, so it decodes. **Changed by entry
    55:** the column is `queue_timestamptz` in place of the CHECK.
  - The materializer no longer reads `job_args`. The occurrence's insert copies
    them from the schedule row in SQL
    (`INSERT … SELECT … FROM scheduler_jobs j WHERE j.id = $6`).
- **Why:** A value that direct SQL can make unreadable must not be decoded
  before the per-job boundary: a constraint rules it out, or the code never
  decodes it.
- **Expected behaviour:**
  - Inserting `next_run_at = '-infinity'` fails the CHECK
    (`schema_checks::infinite_next_run_at_is_rejected`).
  - A schedule whose `job_args` is `{"x":1e500}` materializes, its task's
    payload is the same JSONB, and the schedule is not paused
    (`materialize::job_args_that_serde_cannot_parse_are_copied_into_the_task`).

### 24. The schema is in 5NF, with approved 6NF exceptions

- **Finding:** The design called the schema "targeted sixth normal form", but
  its rule (give a nullable or nested fact that varies independently its own
  relation; keep an entity's NOT NULL attributes together) is narrower than
  6NF, whose test is the absence of nontrivial join dependencies.
  `scheduler_jobs`, for example, splits losslessly into its `next_run_at`
  cursor and the rest, and `queue_worker_queues.last_finished_at` is
  independent of the CHECK beside it.
- **Source:** user (option a: keep the schema, name the policy honestly, and
  approve each exception explicitly).
- **Decision:**
  - [Normal Form](SchedulerDesign.md#normal-form) no longer uses that name.
    It names the policy, 5NF with optional facts and multi-valued facts in
    their own relations, and says plainly that this is not 6NF.
  - Each grouping that 6NF would split is an approved exception, with its
    reason in the design:
    - `queue_tasks` (its state-shape CHECKs);
    - `queue_task_attempts` (the CHECK that pairs finish and outcome);
    - `queue_outbox.published_at` (user; relay polling);
    - `queue_admin_actions` (an append-only audit with a shape CHECK);
    - the `scheduler_jobs` cursor and definition (`next_run_at` in the row with
      the definition);
    - the worker registry's observed values (`queue_workers.label`,
      `last_error`, `status`, `last_seen_at`, `lost_after`;
      `queue_worker_queues.in_use`, `last_finished_at`).
  - The section also names the two `isfinite` CHECKs (entries 22 and 23).
- **Why:** The schema keeps groups together where a constraint, a single-row
  write or a hot query needs them. Calling that 6NF overstated it. Naming the
  rule and approving each exception records the choice before the first schema
  is released.
- **Expected behaviour:** No schema change beyond the two CHECKs. Entry 5's
  title, which used the old name, was renamed, and its links updated.
- **Changed by review 03:** `queue_admin_actions` is described as one durable
  row per action with a running `affected` count, not as append-only
  ([entry 42](#42-queue_admin_actions-is-one-durable-row-per-action)).
- **Changed by entry 62:** `queue_pauses` is an approved exception too, and each
  exception's reason is labelled
  ([entry 62](#62-tasks-reference-their-admin-action-a-pause-repeats-its-audit-row-by-decision)).
- **Changed by entry 89:** the policy is now 6NF: only a writer-established
  CHECK, a guard or a candidate key justifies a grouping without a recorded
  exception
  ([entry 89](#89-the-schema-is-in-6nf-the-remaining-groups-are-explicit-exceptions)).

### 25. The materializer runs at READ COMMITTED

- **Finding:** The pause re-check of entry 5 closes the race with a concurrent
  pause only at READ COMMITTED. A pause does not change the job row, so locking
  it raises no serialization error, and under REPEATABLE READ the re-check reads
  the same old snapshot. The materializer used the session's default isolation,
  and could run inside a caller's transaction, so a pause committed before the
  lock could still get one more occurrence.
- **Source:** call.
- **Decision:**
  - `materialize_due_jobs` runs each job's transaction at READ COMMITTED,
    whatever the session's `default_transaction_isolation`.
  - On a connection already in a transaction, it reads `transaction_isolation`
    first. At any other level it returns `SchedulerError::Config`
    (`materialize_due_jobs needs READ COMMITTED; the caller's transaction is
    <level>`) and materializes nothing; at READ COMMITTED it runs each job in a
    savepoint. `read uncommitted` is accepted, since PostgreSQL runs it as READ
    COMMITTED. Nested, it skips the 30 s `idle_in_transaction_session_timeout`
    guard, which would outlive the savepoint and apply to the caller's
    transaction.
  - Its doc says that diesel-async cannot see a transaction opened with raw SQL
    (a `BEGIN` sent through `batch_execute`), so it must not be called inside
    one. PostgreSQL then either switches that block to READ COMMITTED, if it
    has run no query yet, or rejects the materializer's `BEGIN`. The re-check
    never runs at REPEATABLE READ, but the materializer's commit or rollback
    ends the caller's block.
  - Ruling: the test of a REPEATABLE READ transaction opens it through
    diesel-async's tracked `begin_transaction_sql`, not the raw `BEGIN` the
    plan specified, which cannot produce the `Config` error. Both outcomes of a
    raw `BEGIN` are safe, so no probe for one was added. If wrong, a probe that
    sets a local setting and reads it back can be added later, at two more
    round trips per pass.
- **Why:** A guarantee that rests on an isolation level should establish that
  level, not inherit it.
- **Expected behaviour:**
  - With a session default of REPEATABLE READ, each job's transaction runs at
    READ COMMITTED
    (`materialize::materialize_runs_read_committed_under_a_repeatable_read_session`).
  - Inside a REPEATABLE READ transaction the call is a `Config` error
    (`materialize::materialize_inside_a_repeatable_read_transaction_is_a_config_error`);
    inside a READ COMMITTED one it materializes
    (`materialize::materialize_inside_a_read_committed_transaction_runs`).
  - The worker calls it on a pooled connection with no open transaction, so a
    role or database whose default is REPEATABLE READ now materializes at READ
    COMMITTED.
  - `SchedulerError::Config` is no longer only a builder error, and its doc
    says so.
- **Changed by review 03:** the doc of `materialize_due_jobs` says it runs one
  bounded pass of at most 100 due schedules, not that it materializes all due
  jobs
  ([entry 41](#41-max_poll_interval-is-a-wake-cadence-not-a-latency-bound)).

### 26. Enqueue rejects the reserved schedule prefix

- **Finding:** Entry 2 reserved `schedule:` in prose only. `TaskKey` and
  `enqueue` accepted such keys, and the materializer treats any key conflict as
  an occurrence already created, even when its content differs.
- **Source:** call.
- **Decision:**
  - `enqueue` rejects a key starting with `schedule:` with
    `SchedulerError::ReservedTaskKey`, before any SQL. `TaskKey` still accepts
    the prefix, because occurrence keys and rows read back use it. One
    constant holds the prefix for both `enqueue` and the materializer.
  - The first materialization of an occurrence defines its content for as long
    as its task row is retained. This is documented, not compared.
- **Why:** The producer's boundary is where a reserved key should fail. An
  occurrence is identified by its schedule and slot and, like every task a
  schedule has already created, does not change when the schedule is edited.
- **Expected behaviour:**
  - `enqueue` with `schedule:imported-1` returns `ReservedTaskKey` and inserts
    nothing (`enqueue::enqueue_rejects_the_schedule_prefix`).
  - The README says so, and that re-pointing a schedule at a slot it already
    ran creates nothing new. A key written by direct SQL is not checked.
  - `SchedulerError` has a new variant.

### 27. Fencing is not deduplication

- **Finding:** The README offered fencing by `lock_token` as an alternative to
  deduplication for exactly-once external effects. A receiver that accepts only
  increasing tokens accepts worker A's call with token 1, then worker B's retry
  with token 2, so the effect happens twice.
- **Source:** call.
- **Decision:** The README's at-least-once guarantee and
  [Concurrency Model](Concurrency.md#external-effects) say that:
  - a non-idempotent external effect needs deduplication on the receiving
    side, keyed to the logical effect (`task_key`, which is stable across
    retries and replay, with the effect's name if a task has several);
  - fencing by `lock_token` only rejects stale writes from an earlier owner,
    and tokens are ordered only within one task row. A `task_key` can be reused
    once retention has deleted its row, and the new row's tokens start again,
    so a remote fence is scoped to the task id, not to the key.
- **Why:** The two mechanisms solve different problems, and only deduplication
  prevents a duplicate.
- **Expected behaviour:** Documentation only.

### 28. A command key is at most 2048 bytes

- **Finding:** `CommandKey` accepted any length, but `queue_outbox.command_key`
  has a unique B-tree index, whose entries PostgreSQL limits to about 2704
  bytes. A 9,600-byte key passed `CommandKey::try_from`, and
  `complete_with_outbox` then failed with an index-row size error.
- **Source:** call.
- **Decision:** `CommandKey` allows at most 2048 bytes, a margin below that
  limit, and rejects a longer key with `IdentifierError::CommandKeyTooLong`
  (`command key must be at most 2048 bytes`). The README's outbox example says
  the `(task_key, effect_name)` encoding must fit, and to hash it, for example
  as a hex SHA-256, if long keys could exceed it, as the JSON encoding of two
  near-maximum identifiers can.
- **Why:** A value the type accepts must be storable. The error belongs where
  the key is built, not at commit.
- **Expected behaviour:**
  - 2048 ASCII bytes and 512 four-byte characters are accepted; 2049 bytes and
    600 four-byte characters are `CommandKeyTooLong`
    (`ids::identifier_tests::command_key_byte_limit`).
  - An incompressible 2048-byte key of mixed one- to four-byte characters is
    stored by `complete_with_outbox`
    (`transitions::largest_command_key_is_stored`).
  - `IdentifierError` has a new variant.
- **Changed by entry 106:** the README no longer encodes `(task_key,
  effect_name)`; its key is a queue-installation namespace plus the task id
  ([entry 106](#106-an-outbox-command-belongs-to-the-task-row-that-emitted-it)).

### 29. Store inputs have checked types

- **Finding:** The builder checked its own settings, but direct store callers
  bypassed them. A 1 ns lease passed to `claim` or `heartbeat` was stored as
  zero, and `pg_interval` saturated a huge duration. `claim` took `&[String]`
  handler names and silently capped its batch size at `i64::MAX`. Attempt
  numbers were `i32`, and retry arithmetic treated a negative one as
  attempt 1.
- **Source:** call.
- **Decision:**
  - **Durations:** `LeaseDuration` (1 µs to 5 years; `LeaseDurationError` is
    `BelowOneMicrosecond` or `AboveFiveYears`) for `store::claim`,
    `store::heartbeat` and the scheduler's lease. `pg_interval` returns an
    error instead of saturating: a `Duration` above `i64::MAX` microseconds is
    `SchedulerError::Config` (`duration too large for a PostgreSQL interval`).
    Delays that may be zero (`store::retry`, the reaper's crash-retry delay,
    retention) stay `Duration`.
  - **Handler names:** `claim` and `next_due_in` take `&[TaskName]`.
  - **Batch sizes:** `claim`, `reap_expired` and `Retention.batch_size`, and the
    builder's `claim_batch_size` and `reaper_batch_size`, are `NonZeroU32`,
    bound exactly, with no `unwrap_or(i64::MAX)`. The registry write converts
    its slot counts exactly too.
  - **Attempts:** `AttemptNo` (positive; built with `TryFrom<u32>`, read with
    `get()`, and `AttemptNo::FIRST`) for `TaskLease.attempt_no` and
    `Attempt.attempt_no`, and the worker's retry backoff takes it. The attempt
    counts on `TaskView` and `TaskRow` are `u32`. A read that finds a stored
    value outside these types is `SchedulerError::Invariant`; the claim
    dead-letters such a row instead (entry 22).
  - **Builder:** `lease_duration` is stored as given and checked in `build()`
    with `LeaseDuration::try_from`, before the other rules. So a bad lease is
    now reported even when no handler is registered; before, the empty
    registry was reported first. The lease's messages are `lease_duration must
    be at least 1 microsecond` and `lease_duration must be at most 5 years`;
    the other four intervals share `heartbeat, poll, reaper and registry
    intervals must be at least 1 microsecond`.
  - **Deferred:** attaching the current attempt to `TaskState::Running`, and an
    `AttemptState::Open` that cannot carry an error, until they become part of
    the public contract.
- **Why:** The store functions are public. Each input should carry its rule in
  its type, not rely on the builder having run.
- **Expected behaviour:**
  - `LeaseDuration` rejects 999 ns and anything over 5 years, and accepts 1 µs
    (`models::task_enum_tests::lease_duration_bounds`); `pg_interval` rejects
    `Duration::MAX`
    (`models::task_enum_tests::pg_interval_rejects_what_it_cannot_represent`).
  - `AttemptNo` rejects 0 and anything above `i32::MAX`
    (`models::max_attempts_tests::attempt_no_rejects_zero_and_above_i32_max`),
    and the first attempt waits the base delay
    (`worker::tests::retry_delay_first_attempt_is_base`).
  - `build()` stores the checked lease
    (`builder::tests::build_stores_the_checked_lease`).
  - The admin JSON and pages show the same values as before: `attempts` and
    the attempt numbers now come from a `u32`.
- **Changed by review 03:** `build()` checks retention second, also before the
  empty registry
  ([entry 39](#39-cleanup-checks-retention-before-its-first-delete)).
- **Changed by review 04:** the claim returns a row with an out-of-range stored
  value as poisoned, and the worker dead-letters it
  ([entry 45](#45-claim-returns-poisoned-rows-for-the-caller-to-dead-letter)).

### 30. `ensure_job` survives a concurrent delete

- **Finding:** `ensure_job` inserts with `ON CONFLICT DO NOTHING`, then updates
  by name. When `jobs::delete` committed while that update waited on the row
  lock, the update found no row, and `ensure_job` returned `Database(NotFound)`
  with no schedule in place.
- **Source:** call.
- **Decision:** When the reconcile update finds no row, `ensure_job` runs its
  insert-then-update pass again, for at most 3 passes in its one transaction.
  Each statement is new, so at READ COMMITTED it sees the delete. If all 3
  passes find the row gone, it returns `SchedulerError::Database(NotFound)`.
  Creating still adds the pause for a `Paused` spec, and reconciling still
  leaves the pause and the `next_run_at` cursor alone.
- **Why:** A delete racing an ensure is a normal interleaving of two public
  operations, and an ensure should end with the schedule in place.
- **Expected behaviour:** When the schedule's row is locked by a transaction
  that then deletes it and commits while `ensure_job` waits, `ensure_job`
  returns a schedule that exists
  (`jobs::ensure_job_survives_a_concurrent_delete`). It is a new row, with a
  new id and a cursor computed from the database's `now()`, and, like any
  schedule recreated under the same name, it does not inherit the deleted
  one's pause.
- **Changed by review 03:** exhausting the 3 passes returns
  `SchedulerError::Contention`, not `Database(NotFound)`
  ([entry 38](#38-enqueue-retries-when-cleanup-deletes-the-incumbent)).

### 31. The worker registry is read in one statement

- **Finding:** `store::workers` read `queue_workers`, `queue_worker_queues` and
  `queue_worker_task_names` in three statements, in a REPEATABLE READ
  transaction of its own, or in the caller's transaction when one was open. The
  admin UI reads inside a transaction at the connection's default isolation,
  normally READ COMMITTED, so each statement took its own snapshot, and a
  registration change between them could pair a worker with empty or newer
  queues and raise false alerts.
- **Source:** call.
- **Decision:** `store::workers` is one SQL statement. Subqueries aggregate each
  worker's queues as JSON (with `paused` read from `queue_pauses`) and its task
  names as an array, so one statement snapshot covers all three tables at any
  isolation level. Its own REPEATABLE READ transaction is gone. The admin's
  read transaction stays as it is
  ([Admin UI decisions §3.9](AdminUI.md#39-overview-statements-see-slightly-different-moments)).
  Queue JSON that does not decode is `SchedulerError::Invariant`.
- **Why:** One statement gives one snapshot by construction, whatever the
  caller's transaction.
- **Expected behaviour:** Queues are still listed by name, task names in order,
  and `paused` is read live. Inside a READ COMMITTED transaction each worker
  comes back with its queues and task names
  (`registry::workers_reads_consistently_inside_a_read_committed_transaction`).
  That test covers the transaction path; the single statement is what makes
  the read consistent. The registry write is unchanged.

### 32. CI checks the minimum Rust and PostgreSQL 18

- **Finding:** CI built on the pinned 1.100 toolchain and ran its database
  suite only on PostgreSQL 13, and nothing checked the declared minimum, Rust
  1.88. The example used `postgres:13`, whose last upstream release was in
  November 2025. The default connection has no TLS, and no document said how
  to reach a database that requires it. The example retried an
  `OutboxConflict`, which fails the same way every time.
- **Source:** user (PostgreSQL 13 stays the documented minimum); call (the
  rest).
- **Decision:**
  - CI's `test` job runs against PostgreSQL 13 and 18, as a matrix that does
    not stop at the first failure. A separate `msrv` job runs
    `cargo +1.88 check --workspace --all-features --locked`.
  - The example uses `postgres:18`, with its data volume mounted at
    `/var/lib/postgresql`, as the 18 image requires.
  - The example's order handler fails the task permanently on an
    `OutboxConflict`, an identifier error or a JSON error; database and other
    scheduler errors are still retried.
  - The README's Operations section has a "Database TLS" note: build the pool
    with a TLS-capable connection through `ManagerConfig::custom_setup`.
  - The example app's integration test stays deferred (entry 15).
  - Ruling: installing the Rust 1.88 toolchain locally and starting a
    temporary `postgres:18` container, to verify this change, were in scope.
    The user approved a plan that named them, and both are local and
    reversible. If wrong, remove the toolchain or the container.
- **Why:** The release should be checked on the oldest Rust it claims and on a
  maintained PostgreSQL, and a demo that readers copy should not retry an error
  that cannot succeed.
- **Expected behaviour:**
  - `cargo +1.88 check --workspace --all-features --locked` passes.
  - The whole suite passes on PostgreSQL 18. One EXPLAIN test,
    `performance::replay_matching_uses_failed_name_index`, now seeds 5000 dead
    rows and runs `ANALYZE` first, like its sibling browse test: on an empty
    table PostgreSQL 18 chose a different index. The production SQL is
    unchanged.
  - An existing example database must be recreated with
    `docker compose down -v`: a PostgreSQL 13 data directory does not run on
    18, and the migrations changed (entry 33).
- **Changed by entry 96:** the documented minimum is PostgreSQL 14, and CI runs
  14 and 18 ([entry 96](#96-postgresql-14-is-the-minimum-local-development-runs-18)).

## Review 02: cross-cutting decisions

### 33. The migrations were edited in place again

- **Source:** call, following entry 17.
- **Decision:** The two `isfinite` CHECKs (entries 22 and 23) were added to
  `0001` and `0002` in place. There is no `0004`.
- **Why:** As in entry 17, the first release should ship a schema with no
  upgrade history.
- **Expected behaviour:** A database built before these changes lacks the
  CHECKs and must be dropped and recreated, as must the example's.

## Review 03: findings

### 34. A handler never starts on a claim that arrived after its lease

- **Finding:** The claim cycle computes a local deadline from when it sent the
  claim, but the worker spawned the dispatch, and polled the handler first,
  even when the claim's response arrived after that deadline. A handler could
  start external work on a lease that had already expired. A later
  `LostOwnership` protects the database, not an external effect. The review
  reproduced it with a 60 ms lease and a trigger that delayed the claim's
  response by 200 ms.
- **Source:** call.
- **Decision:** `dispatch` checks the claim's monotonic deadline (`sent +
  lease`, with `sent` taken before the claim request) before it builds the
  `TaskContext` or polls the handler. If the deadline has passed, it starts
  nothing: it increments `pg_task_scheduler_leases_lost_total`, logs a warning
  (`claim arrived after its lease; handler not started`), and leaves the task
  to the reaper. The post-lock checks in SQL stay the authority for every
  transition.
- **Why:** An external effect cannot be undone, so the worker must not start one
  on a lease it already knows has passed.
- **Expected behaviour:**
  - With a 90 ms lease and a trigger that delays the claim's response past it,
    the handler never runs
    (`worker::handler_does_not_start_when_the_claim_arrives_after_its_lease`).
  - The task stays `running` until its lease expires. The reaper then closes
    the attempt as `lease_expired`, and requeues the task or marks it `dead`,
    as for any expired lease, so the attempt counts.

### 35. A heartbeat is bounded by the lease and ends with its dispatch

- **Finding:** The spawned heartbeat of entry 21 owned both the pool
  acquisition and the whole update, so cancelling the lease keeper dropped only
  a `JoinHandle`. A heartbeat waiting on a pool or a row lock could renew a
  valid lease after its dispatch and its scheduler had stopped, which postponed
  crash recovery for a task with no handler, and a stuck wait could keep the
  task and its pool reference alive past shutdown. The review reproduced the
  renewal after aborting the scheduler future.
- **Source:** user (approach b: keep the two-statement heartbeat, and bound it).
- **Decision:**
  - **Acquisition:** the lease keeper takes the pool connection itself, in its
    cancellable future, so a wait for one is dropped with the keeper. Only the
    transaction is spawned, and it owns the connection. `SchedulerPool::Conn`
    gains a `'static` bound, which the deadpool and bb8 adapters already meet.
  - **Bounded wait:** the transaction first sets `lock_timeout` and
    `statement_timeout`, local to the transaction, both to the time left until
    the local deadline, in milliseconds rounded up and at least 1 (0 would mean
    no timeout). PostgreSQL applies `lock_timeout` to each lock wait, and a
    statement can wait more than once, so `statement_timeout` bounds each
    statement as a whole. The spawned transaction's lock statement therefore
    ends by the local deadline, even after the keeper has stopped awaiting it.
  - **Cancellation check:** after the lock statement, the transaction checks a
    per-dispatch token, and if it is cancelled rolls back without renewing
    (`LostOwnership`). A drop guard cancels the token however the dispatch ends:
    finished, lease lost, released, or dropped with the scheduler future.
    Graceful shutdown does not cancel it, so handlers keep their leases while
    they drain. A window of one round trip remains between the check and the
    update: a dispatch that ends inside it gets one last renewal, which delays
    the reaper by at most one lease.
  - **API:** `store::heartbeat` is unchanged. The worker calls
    `store::heartbeat_bounded`, which also takes the lock wait and the token; it
    is exported hidden from the docs, like the SQL constants, for the
    integration tests.
  - Ruling: both timeouts are capped at `i32::MAX` milliseconds (about 24.8
    days), the largest value PostgreSQL accepts. `LeaseDuration` allows 5
    years, and without the cap every heartbeat of a lease over 24.8 days would
    fail. With such a lease, an orphaned heartbeat can wait on a lock for up to
    24.8 days, but it still renews nothing once its dispatch has ended.
  - Ruling: the lease keeper checks the deadline after each sleep, and returns
    before starting a beat it could not await. Before, after failing beats it
    slept to the deadline and then started one more, which a pool with a free
    connection could spawn after the keeper had given up. It checks again after
    taking a connection, and returns without spawning if no time is left, so a
    slow pool cannot start a beat at the deadline either.
  - Ruling: when the lease keeper gives up, the dispatch cancels the token at
    once. Otherwise the guard would fire only after the check for a completion
    or cancel made elsewhere, which can take up to `heartbeat_interval`, and an
    in-flight heartbeat could renew meanwhile.
- **Why:** Ending a dispatch must end its hold on the lease, and no spawned
  work should outlive the lease it serves. Keeping the two statements keeps
  entry 21's guarantee that a dropped heartbeat never leaves an idle
  transaction holding the row.
- **Expected behaviour:**
  - With a heartbeat blocked on a row lock, aborting the scheduler future and
    then releasing the lock leaves `locked_until` unchanged
    (`worker::dropped_scheduler_does_not_renew_a_pending_heartbeat`).
  - A handler that ignores `ctx.cancellation` and outlives three leases while
    graceful shutdown drains it still completes its task, `done` with one
    `done` attempt (`worker::draining_handler_keeps_its_lease`).
  - A bounded heartbeat whose lock wait outlasts its bound returns a database
    error (`statement timeout`, or `lock timeout`) soon after the bound
    (`transitions::bounded_heartbeat_gives_up_when_its_lock_wait_exceeds_the_bound`),
    and one whose token is cancelled returns `LostOwnership` without moving
    `locked_until` (`transitions::cancelled_heartbeat_does_not_renew`).
  - The timeout value is milliseconds rounded up, from `1ms` to
    `2147483647ms`
    (`transitions::tests::lock_timeout_is_whole_ms_at_least_one_at_most_i32_max`).
  - A DB-contained handler that commits while a heartbeat waits on its lock
    still leaves no connection idle in a transaction
    (`worker::db_contained_handler_survives_heartbeat_while_holding_row_lock`).
  - The worker's heartbeat runs three statements: the timeout settings, the
    row lock and the update.
  - A custom `SchedulerPool` whose `Conn` borrows from the pool no longer
    compiles.
- **Changed by review 04:** each timeout is the time left, or the session's own
  value when that is non-zero and smaller, so the heartbeat never raises a
  stricter timeout the host set, instead of overriding it
  ([entry 46](#46-the-heartbeat-never-raises-the-hosts-timeouts)). The helper is
  now `timeout_budget`, and its test
  `transitions::tests::timeout_budget_is_whole_ms_at_least_one_at_most_i32_max`.

### 36. Producers reject payloads the worker cannot parse

- **Finding:** `enqueue` and `CreateJob` converted arguments with
  `serde_json::to_value`, which has no nesting limit, while the claim parses
  the payload text with `serde_json::from_str`, which stops at 128 levels. A
  payload 140 arrays deep was enqueued and then dead-lettered by the claim with
  a recursion-limit error. `store::task` decoded the same payload, so it could
  not read that row either, and the operator could not open the record that
  explained the dead letter.
- **Source:** call.
- **Decision:**
  - **Producer boundary:** `enqueue` and `CreateJob::{new, for_task}` serialize
    the arguments to JSON text and parse it back with the claim's parser, in
    one shared crate-private helper. The typed `enqueue::<T>` and
    `CreateJob::for_task::<T>` also decode the parsed value as `T::Args`, as
    the worker does, so an `f64` NaN, which serializes as `null`, is rejected;
    the untyped `CreateJob::new` has no type to decode into. A failure is
    `SchedulerError::Serde`, and nothing is written. The claim still
    dead-letters a row written outside this boundary, by direct SQL (entry 22).
  - **Reading back:** `TaskView.payload` is a `TaskPayload`, exported from the
    crate root: `Json(serde_json::Value)`, or `Unreadable { text, error }`,
    with the stored text as PostgreSQL prints it and `serde_json`'s error.
    `store::task` reads `payload::text`, and returns every other field even
    when the payload does not parse.
  - **Admin:** the task page shows an unreadable payload as its text, then
    `Unreadable payload:` and the error. `GET /api/tasks/:id` gains `payload`,
    a tagged sum like `TaskPayload`: `{"json": <value>}`, or `{"unreadable":
    {"text": "...", "error": "..."}}`. The spec said the JSON kept `payload`,
    but it had no such field, so it is new.
  - Ruling (controller, final review): the admin JSON tags the two cases.
    Before, `payload` held either the value or the raw text as a JSON string,
    and only a separate `payload_error` told them apart, so a client reading
    `payload` alone could take an unreadable payload's text for a string
    argument.
  - Ruling: the test checks the `Unreadable` text by its `{"x": 1000` prefix,
    not by containing `1e500`, because PostgreSQL prints the JSONB number
    `1e500` as a 1 followed by 500 zeros. The plan's expected text was wrong
    about PostgreSQL's output; the intent, that the raw text is preserved,
    holds. If wrong, it is a test string.
- **Why:** A producer's success should mean the worker can parse the payload
  and, for a typed producer, decode it as the handler's arguments, and the
  record that explains a dead letter must stay readable. Nothing checks what
  the handler then does with the arguments.
- **Expected behaviour:**
  - `enqueue` of a value 140 arrays deep is `Serde` and inserts nothing
    (`enqueue::enqueue_rejects_a_payload_the_worker_cannot_parse`);
    `CreateJob::new` rejects the same value
    (`jobs::create_job_rejects_a_payload_the_worker_cannot_parse`).
  - A task stored by SQL with the payload `{"x":1e500}` is dead-lettered by the
    claim, and `store::task` then returns it, `dead`, with an `Unreadable`
    payload (`claim::task_with_an_unparseable_payload_is_still_readable`).
  - `enqueue` of a `T::Args` with an `f64` field set to NaN is `Serde` and
    inserts nothing (`enqueue::enqueue_rejects_args_that_do_not_round_trip`),
    and `CreateJob::for_task` rejects the same value
    (`jobs::for_task_rejects_args_that_do_not_round_trip`).
  - `GET /api/tasks/:id` returns `"payload": {"json": {}}` for a task enqueued
    with `{}`, and `{"unreadable": {...}}` with the text and error for the
    dead-lettered `{"x":1e500}`
    (`api::task_route_payload_is_json_or_unreadable`).
  - Code that read `TaskView.payload` as a `serde_json::Value` matches on
    `TaskPayload` instead.
- **Changed by review 04:** the typed producers decode the payload as PostgreSQL
  stores it, not the value before storage, and reject arguments that decode to
  different values with `SchedulerError::PayloadNotPreserved`. `enqueue::<T>`
  checks before its insert, and `jobs::create` and `jobs::ensure_job` check a
  `for_task` spec before writing. `for_task` still rejects a NaN when built
  ([entry 43](#43-typed-producers-check-their-arguments-as-jsonb-stores-them)).
  The claim returns a row it cannot parse as poisoned, and the worker
  dead-letters it
  ([entry 45](#45-claim-returns-poisoned-rows-for-the-caller-to-dead-letter)).

### 37. Task diagnostics escape NUL

- **Finding:** The worker binds a failure's text as PostgreSQL `TEXT`, which
  cannot hold NUL. A NUL from handler code or a dependency made the retry or
  permanent-failure update fail, the transition and its attempt close rolled
  back, and the task stayed `running`. The reaper could then run it again with
  the attempts it had left, and replace the diagnostic with `worker lease
  expired`.
- **Source:** call.
- **Decision:** A crate-private `Diagnostic` escapes each NUL as the two
  characters `\0`. It is the one place task error text is bound: the
  `last_error` of `retry` and of `fail_permanently` (whose path the claim's
  dead-letter also takes), and the attempt close's `error`. The public
  parameters stay `&str`. Fixed texts, such as the reaper's `worker lease
  expired`, do not go through it, and the admin replay's `last_error` filter is
  an operator's search, not a diagnostic.
- **Why:** The outcome the worker chose, retry or permanent, must land whatever
  the message says; the message only describes it.
- **Expected behaviour:**
  - `fail_permanently` and `retry` with the error `"bad\0news"` (a Rust string
    with a NUL) record `bad\0news`, a backslash and a zero, as `last_error`, and
    close the attempt (`transitions::fail_permanently_with_a_nul_is_recorded`,
    `transitions::retry_with_a_nul_is_recorded`,
    `transitions::tests::diagnostic_escapes_every_nul`).
  - A handler that returns `TaskError::permanent("bad\0news")` leaves its task
    `dead` after one attempt, with that `last_error`
    (`worker::permanent_failure_with_a_nul_in_its_message_is_recorded`).
  - Text that already contains a backslash followed by `0` reads the same as an
    escaped NUL.
- **Changed by review 04:** the claim's dead-letter is now `store::dead_letter`,
  which the worker calls after the claim; it binds its reason the same way
  ([entry 45](#45-claim-returns-poisoned-rows-for-the-caller-to-dead-letter)).

### 38. Enqueue retries when cleanup deletes the incumbent

- **Finding:** `enqueue` inserts with `ON CONFLICT DO NOTHING`, then reads the
  conflicting row in a second statement. Cleanup could delete that finished row
  in between, even at READ COMMITTED, and `enqueue` returned
  `Invariant("conflicting task_key not visible")` with no task in place.
- **Source:** call.
- **Decision:**
  - When the read-back finds the row gone, `enqueue` runs its insert again, for
    at most 3 passes, all on the caller's connection, so the task still
    commits with the caller's transaction. The content check applies to every
    incumbent it does find.
  - Exhausting the passes returns a new `SchedulerError::Contention(&'static
    str)`, which says to retry the call (`concurrent changes kept invalidating
    the operation: task_key vanished during enqueue`).
  - `ensure_job`'s exhausted passes (entry 30) return the same variant
    (`schedule deleted during ensure_job`), replacing the manufactured
    `Database(NotFound)`.
- **Why:** Cleanup and enqueue are both supported concurrent operations, so
  their interleaving is not a broken invariant. An enqueue should end with the
  task in place, or with an error that says to retry.
- **Expected behaviour:**
  - With `enqueue` held between its conflicting insert and its read-back while
    cleanup deletes the finished incumbent, it inserts a fresh `queued` task
    and returns `inserted = true`
    (`enqueue::enqueue_survives_cleanup_deleting_the_incumbent`).
  - `SchedulerError` has a new variant.

### 39. Cleanup checks retention before its first delete

- **Finding:** `cleanup` converted every interval before deleting, but
  `pg_interval` checks only that a duration fits a PostgreSQL interval, not
  that `now()` minus it is a valid timestamp. With `done = 0` and `dead` near
  `i64::MAX` microseconds, the `done` delete committed, the next delete failed
  with `timestamp out of range`, and the error did not say what had been
  deleted. The builder's 5-year cap excluded this input, but direct callers
  bypassed it.
- **Source:** call.
- **Decision:**
  - A crate-private `Retention::check` applies the 5-year cap to `done`, `dead`
    and `outbox_published` (`SchedulerError::Config`, `every retention duration
    must be at most 5 years`). `build()` and `store::cleanup` both run it
    before anything else.
  - `cleanup`'s doc says that its batches commit separately, so a database
    error mid-call leaves the earlier batches committed. The error does not
    report them.
  - Ruling: `build()` checks retention right after the lease, before the
    empty-registry check, so a bad retention is reported even when no handler
    is registered. Its message was `every duration must be at most 5 years`.
- **Why:** The builder's cap is a range the deletes can use, and a public
  function must not rely on the builder having run. Checking first means a bad
  input deletes nothing.
- **Expected behaviour:** `cleanup` with `done = 0` and `dead = i64::MAX` µs
  returns `Config` and leaves the old `done` row in place
  (`maintenance::cleanup_rejects_retention_it_cannot_apply_before_deleting`).
  Retention from zero to 5 years behaves as before.

### 40. Schedule reads do not decode arguments

- **Finding:** `jobs::get` and `jobs::list` selected the whole `SchedulerJob`
  row, including `job_args`, which the public `Job` does not return. A schedule
  whose arguments PostgreSQL accepts but `serde_json` cannot read
  (`{"x":1e500}`) materialized, as entry 23 intends, but broke both reads, so
  `GET /api/jobs` hid every schedule from the operator who needed to find it.
- **Source:** call.
- **Decision:**
  - The crate-internal `SchedulerJob` read projection drops `job_args`, so no
    read of a `Job` decodes them. The write path (`NewJob`) and the
    materializer's copy in SQL keep them.
  - The README says where each schedule defect shows:
    - **Arguments:** an argument the worker cannot parse dead-letters that
      occurrence's task, and the schedule keeps advancing.
    - **Cron or routing:** a bad cron expression, task name, queue or
      `max_attempts` pauses the schedule.
- **Why:** A read should decode only what it returns, as entry 23 settled for
  the materializer.
- **Expected behaviour:**
  - A schedule with unreadable `job_args` is listed and found by id
    (`jobs::schedules_list_even_when_their_args_are_unreadable`), and
    `GET /api/jobs` returns 200 with it
    (`api::list_jobs_survives_unreadable_args`).
  - Its occurrences are still created, and the claim dead-letters each of them
    (entries 22 and 23).
- **Changed by review 04:** the claim returns each such occurrence as poisoned,
  and the worker dead-letters it
  ([entry 45](#45-claim-returns-poisoned-rows-for-the-caller-to-dead-letter)).

### 41. `max_poll_interval` is a wake cadence, not a latency bound

- **Finding:** The README said an occurrence becomes a task within
  `max_poll_interval` of its time. A materializer pass handles at most 100 due
  schedules, counting any it pauses or skips, so with 101 due at once one pass
  cannot reach them all, and query time and lock contention add delay of their
  own. `materialize_due_jobs`'s doc said it materializes all due jobs.
- **Source:** call.
- **Decision:** Documentation only; the cap stays.
  - The README calls `max_poll_interval` the wake cadence for one bounded pass
    of at most 100 due schedules, and says a larger backlog catches up over
    later passes and that query time and lock contention add delay.
  - `materialize_due_jobs`'s doc says it runs one bounded pass, and that each
    due job the pass reaches uses one of the 100, inserted or not.
- **Why:** The cap limits how long materializing can delay the claims that
  follow it in the worker's loop. The docs should state the timing the cap
  gives, not a bound it cannot meet.
- **Expected behaviour:** No code change. A backlog of N due schedules needs at
  least ⌈N / 100⌉ passes, shared by the running schedulers.
- **Changed by entry 72:** materializing no longer runs in the claim loop, so
  the cap bounds how long one run holds the materializer's own connection, not
  how long it delays claims ([entry 72](#72-materialization-and-registry-pruning-run-off-the-claim-and-reap-paths)).

### 42. `queue_admin_actions` is one durable row per action

- **Finding:** [Normal Form](SchedulerDesign.md#normal-form) called
  `queue_admin_actions` append-only and said its rows are never updated, but
  bulk cancel and replay add to `affected` after every batch. A role
  configured from the design could lack `UPDATE` and fail on bulk actions; the
  admin README's grants already include it.
- **Source:** call.
- **Decision:** Documentation only. The exception describes one durable row per
  action, with a running `affected` count that each bulk batch updates, and
  says that a role running bulk actions needs `UPDATE`. Its reason stays the
  action's shape CHECK. The table's own section says the same of `affected`.
- **Why:** A downstream role is configured from the design, so the design must
  say which statements the table takes.
- **Expected behaviour:** No code or schema change.
- **Changed by entry 77:** there is no running `affected` count and no `UPDATE`
  grant. The audit row never changes after its insert, and `affected` is a
  capped count of `queue_admin_action_tasks` rows
  ([entry 77](#77-three-relations-split-the-schedule-cursor-bulk-progress-and-the-pause)).

## Review 04: findings

### 43. Typed producers check their arguments as JSONB stores them

- **Finding:** The typed `enqueue::<T>` and `CreateJob::for_task::<T>` decoded
  the arguments as `T::Args` from the `serde_json::Value` before PostgreSQL
  stored it as JSONB, but the worker decodes the stored text, and JSONB
  normalizes numbers. An untagged enum of `Count(u64)` and `Ratio(f64)` passed
  the check as `Ratio(1e18)`, PostgreSQL stored the number as
  `1000000000000000000`, and the worker decoded `Count(1000000000000000000)`, a
  different effect. A type that accepts only a JSON float passed with `1e18`,
  then failed to decode in the worker, a permanent failure after a successful
  enqueue.
- **Source:** user (approach a: keep JSONB, and check the stored form before
  writing).
- **Decision:**
  - **The check:** before writing, a typed producer asks PostgreSQL for the
    stored form of the payload (`SELECT $1::jsonb::text`), parses that text and
    decodes it as `T::Args`, as the worker does. A decode failure is
    `SchedulerError::Serde`. If the stored form differs from the payload, the
    decoded value is serialized again, and if that differs from the payload
    too, the call returns the new `SchedulerError::PayloadNotPreserved`
    (`task arguments change meaning when stored as JSONB`). `Value` equality
    tells a `u64` number from an `f64` one. Nothing is written either way.
  - **Where it runs:** `enqueue::<T>` runs it once, before its insert.
    `CreateJob::for_task::<T>` records it for `T::Args` as a function pointer,
    and `jobs::create` and `jobs::ensure_job` run it before their transaction.
    `CreateJob::new` has no argument type, so it records none. `for_task` still
    decodes the serialized value when it is built, so a NaN fails there, as in
    entry 36.
  - **Idempotency** compares the canonical JSONB text (see the ruling
    below), not JSONB equality. **Changed by entry 54:** a typed retry
    compares decoded arguments by `PartialEq`.
  - **Cost:** one more query per typed `enqueue`, and per `create` or
    `ensure_job` of a `for_task` spec.
  - Ruling: when the stored form parses to a `Value` equal to the payload, the
    check accepts without serializing the decoded value again; otherwise it
    compares as specified. The spec compared the re-serialized value always,
    which rejected a `HashSet<String>` of 20 entries, because a new `HashSet`
    serializes in another order. When storage changed nothing, the worker
    decodes exactly what the producer serialized, so this accepts only cases
    where meaning cannot have changed. The remaining gap, arguments with both
    an unordered collection and a whole float of at least 1e16 (a `HashSet`
    beside an `f64` of `1e18`), is marked `ponytail:` in `check_stored`:
    accepting them would need `PartialEq` on `Task::Args`. If wrong, those
    arguments are still wrongly rejected, which is safe.
  - Ruling: idempotency must not merge payloads the handler decodes
    differently. JSONB equality says `1 = 1.0`, so `Count(1)` then `Ratio(1.0)`
    on one key returned `inserted: false` and the worker decoded `Count(1)`.
    `enqueue` now compares `payload::text = $3::jsonb::text`: JSONB text sorts
    keys and normalizes whitespace but keeps numeric scale, so identical
    arguments and reordered keys still match, and a scale difference is
    `IdempotencyConflict`
    (`enqueue::idempotency_distinguishes_payloads_that_decode_differently`,
    `enqueue::idempotency_ignores_payload_key_order`). The same rule applies
    to the outbox (entry on `complete_with_outbox`): receivers decode payloads.
    **Changed by entry 54:** a typed retry now compares decoded arguments, and
    `Count(1)` then `Ratio(1.0)` still conflict.
  - Caveat: `Value` equality treats `-0.0` and `0.0` as equal and JSONB stores
    `0.0`, so a negative zero is accepted and the worker decodes `+0.0`.
- **Why:** A producer's success should mean the handler decodes the arguments
  the producer sent. Checking the stored form covers every codec, not just
  untagged enums, and keeps the JSONB column; idempotency compares the
  canonical JSONB text, so it stays in step with what the handler decodes.
- **Expected behaviour:**
  - `enqueue` of `Amount::Ratio(1e18)` is `PayloadNotPreserved` and inserts
    nothing (`enqueue::enqueue_rejects_args_whose_meaning_changes_in_jsonb`).
    `jobs::create` and `jobs::ensure_job` reject the same `for_task` schedule
    and write no row
    (`jobs::for_task_rejects_args_whose_meaning_changes_in_jsonb`).
  - A struct with an `f64` of `1e18`, and `Amount::Count(5)`, are accepted, and
    their claimed payloads decode to equal values
    (`enqueue::accepted_args_decode_equal_after_storage`). A `HashSet<String>`
    of 20 entries is accepted
    (`enqueue::enqueue_accepts_args_that_reserialize_in_another_order`).
  - A task with `Args = serde_json::Value` holding an `f64` of magnitude 1e16
    or more in the 64-bit integer range, such as `json!({"x": 1e18})`, is now
    `PayloadNotPreserved`. `serde_json` writes such a float in exponent form,
    JSONB stores it as an integer, and the handler would receive an integer
    `Value`. Smaller floats, and floats beyond the 64-bit range, which read
    back as floats, are accepted as before. The `enqueue` rustdoc and the
    README's Enqueue section say so.
  - `enqueue` of an `f64` NaN is still `Serde`, now because the stored `null`
    does not decode.
  - `SchedulerError` has a new variant.
- **Changed by entry 48:** the stored-form check now starts from the caller's
  exact value, because `serde_json` parses floats exactly
  ([entry 48](#48-serde_json-parses-floats-exactly)).
- **Changed by entry 50:** the check compares decoded `T::Args` values, which
  now need `PartialEq`, not `Value`s, and the error reads `task arguments change
  meaning when stored as JSON`
  ([entry 50](#50-typed-producers-require-arguments-to-decode-back-equal)).
- **Changed by entry 106:** the outbox no longer compares commands, by
  canonical JSONB text or otherwise; a `command_key` held by another row is
  `OutboxConflict` ([entry 106](#106-an-outbox-command-belongs-to-the-task-row-that-emitted-it)).

### 44. A dead letter with an invalid task key can be opened

- **Finding:** The claim reads `task_key` as text, so it can dead-letter a row
  whose key breaks the identifier rule (entry 4), but `store::task` decoded the
  column as a `TaskKey` and failed on that row. The admin task page and
  `GET /api/tasks/:id` both read through it, so an operator could not open the
  dead letter, the failure that entry 36 removed for an unparseable payload.
  The review stored an empty key by SQL: the claim marked the row `dead` with
  `invalid task_key`, and `store::task` returned an error for its id.
- **Source:** call.
- **Decision:**
  - `TaskView.task_key` is a `StoredTaskKey`, exported from the crate root:
    `Valid(TaskKey)`, or `Invalid { text, error }` with the stored text and the
    `IdentifierError`. `StoredTaskKey::as_str` gives the key or the raw text.
    `TaskKey` keeps its rule.
  - `store::task` reads `task_key::text` and returns every other field even
    when the key is invalid; `store::task_detail` reads through it.
  - **Admin:** `GET /api/tasks/:id` tags `task_key` like `payload`:
    `{"valid": "<key>"}`, or `{"invalid": {"text": "...", "error": "..."}}`.
    It was a string. The task page shows the stored text followed by
    `(invalid: <error>)`.
- **Why:** The record that explains a dead letter must stay readable, whatever
  made the row unusable.
- **Expected behaviour:**
  - After the claim poisons a row with a 300-character key and it is
    dead-lettered, `store::task` returns it with `StoredTaskKey::Invalid`, the
    300-character text and `IdentifierError::TooLong`
    (`claim::claim_poisons_a_row_with_an_invalid_task_key_and_returns_the_rest`).
  - `GET /api/tasks/:id` returns `{"valid": ...}` for an enqueued task, and
    `{"invalid": {...}}` with the text and a non-empty error for one with a
    300-character key (`api::task_route_task_key_is_valid_or_invalid`).
  - The page of a dead task with a 300-character key shows the key and
    `(invalid: identifier must be at most 255 characters)`
    (`pages::task_page_shows_why_a_task_key_is_invalid`).
  - Code that read `TaskView.task_key` as a `TaskKey` matches on
    `StoredTaskKey` or calls `as_str()`. A JSON client reads `task_key.valid`.
- **Changed by entry 47:** `queue_tasks.task_key` has an identifier CHECK, so
  SQL can no longer store the review's empty key or a 300-character one; only a
  database whose CHECK was dropped by hand can hold an invalid key.
  `StoredTaskKey`, the tagged JSON and the page's key error stay as defence in
  depth (user decision), and the three tests above drop
  `queue_tasks_task_key_identifier` first
  ([entry 47](#47-identifier-columns-carry-the-identifier-rule-as-sql-checks)).

### 45. Claim returns poisoned rows for the caller to dead-letter

- **Finding:** Claim leases its whole batch in one statement, then awaited a
  dead-letter transition for each row that failed conversion before returning
  the healthy rows. A slow dead-letter therefore spent the healthy rows' lease.
  The review delayed the dead-letter update by 220 ms under a 90 ms lease:
  claim returned the healthy row with its lease already expired, so entry 34's
  deadline check rightly started no handler, but the row lost an attempt, and
  repeated delays could exhaust its attempts.
- **Source:** call.
- **Decision:**
  - **Return type:** `store::claim` returns a
    `ClaimBatch { ready, poisoned }` and runs no dead-letter statement.
    `ready` holds the `ClaimedTask`s. Each row whose attempt number,
    `task_key`, payload or `max_attempts` fails to convert is a
    `PoisonedClaim { task_id, worker_id, lock_token, reason }`, still
    `running` under its lease, with the reason text entry 22 records (for
    example `invalid payload: …`).
  - **Dead-lettering:** `store::dead_letter(conn, &PoisonedClaim)` fails the
    row permanently by its ownership key, through the same lock-then-check
    path as `fail_permanently`, with `reason` as its error. It returns
    `LostOwnership` once the lease has expired or moved on.
  - **Direct callers:** `claim`'s doc tells them to dead-letter each poisoned
    row after dispatching the ready ones. A row left alone stays `running`
    until the reaper requeues it, and a later claim poisons it again until its
    attempts run out. `Scheduler` does this itself.
  - **Worker:** it dispatches every ready claim first, then, if the batch has
    poisoned rows, spawns one task for them, which the claim cycle never
    awaits. The task logs each row (`claimed task is unusable; marking it
    dead`), takes a connection of its own and dead-letters the rows in turn. A
    failure is logged (`could not dead-letter the task; skipping it`, or
    `could not dead-letter the tasks; skipping them` when it cannot get a
    connection), and the reaper recovers the row. The task runs in the same
    set as the dispatches, so shutdown drains it like one.
  - Ruling: `ClaimBatch` and `PoisonedClaim` stay in `store`, with the other
    store results, reached as `store::ClaimBatch`; the crate root does not
    re-export them. If wrong, it is a one-line re-export.
  - Ruling: a full batch, and whether the cycle claimed anything, count only
    ready rows. Counting poisoned rows too, as first implemented, removed the
    back-pressure: a poisoned row takes no permit, so a full batch of them made
    the loop claim again at once and spawn a connection-holding dead-letter
    task per batch of a poisoned backlog. Counting ready rows restores the
    wait, which a finished task ends, and that paces dead-letter work to about
    one task per queue at a time. If wrong, a one-permit semaphore is the
    alternative. **Changed by entry 49:** that semaphore is now in place too,
    so at most one dead-letter task runs per scheduler, and rows poisoned
    while it runs are left to the reaper
    ([entry 49](#49-dead-lettering-has-a-fixed-one-connection-budget)).
- **Why:** The claim has already committed every row's lease, so quarantine
  work for one row must not spend another's. The reaper is already the
  recovery path for a lease nobody finishes.
- **Expected behaviour:**
  - Right after `claim`, a row with an unparseable payload is in `poisoned`,
    with its id, worker, `LockToken(1)` and an `invalid payload: …` reason, and
    the task is still `running` with its attempt open
    (`claim::claim_returns_poisoned_rows_without_touching_them`).
  - With a 90 ms lease and a trigger that delays every dead-letter update by
    250 ms, a healthy task claimed beside a `{"x":1e500}` row still reaches
    `done` (`worker::slow_dead_letter_does_not_delay_a_healthy_claim`).
  - Six poisoned rows with `claim_batch_size = 1` are all dead-lettered, and no
    more than one of them is ever `running` at once
    (`claim_loop::poisoned_backlog_is_dead_lettered_one_batch_at_a_time`).
  - `store::dead_letter` leaves a poisoned row `dead`, with the same
    `last_error` and closed attempt as before
    (`claim::claim_poisons_a_row_with_an_invalid_task_key_and_returns_the_rest`,
    `claim::claim_poisons_a_row_whose_payload_does_not_parse_and_returns_the_rest`).
  - In a running worker the bad row of a batch now becomes `dead` shortly
    after the claim, not within it
    (`worker::healthy_task_in_a_batch_with_a_bad_payload_runs`).
  - Dead-lettering takes one pool connection per scheduler, so size the pool
    at the sum of queue limits + 5 per scheduler; the README's Connections
    note says so. **Changed by entry 49:** before the one-permit semaphore,
    each claim cycle could start another dead-letter task while earlier ones
    still ran, and this said to budget about one more connection per queue,
    possibly more
    ([entry 49](#49-dead-lettering-has-a-fixed-one-connection-budget)).
    **Changed by entry 51:** this said + 3, counting maintenance with claims
    and leaving out the worker registry
    ([entry 51](#51-the-pool-minimum-counts-every-background-connection)).
  - Code calling `store::claim` reads `.ready`, and dead-letters `.poisoned`
    itself or leaves those rows to the reaper.

### 46. The heartbeat never raises the host's timeouts

- **Finding:** The worker's bounded heartbeat (entry 35) set `lock_timeout`
  and `statement_timeout` for its transaction to the time left on the lease,
  replacing the session's values. A host that set short timeouts on its pool
  could have a heartbeat hold a connection far longer: with both at 30 ms and
  a 2 s budget, the review's heartbeat was still waiting on a row lock after
  120 ms, and succeeded when the blocker committed. Review 03 documented the
  override; this reverses that call.
- **Source:** call.
- **Decision:** In the heartbeat's `set_config` statement, each of
  `lock_timeout` and `statement_timeout` keeps the session's current value
  when that is non-zero and smaller than the lease budget, and takes the
  budget otherwise. A session value of `0` means no limit, so the budget
  applies. Both stay local to the transaction, and the budget is computed as
  before (milliseconds rounded up, 1 to `i32::MAX`). The post-lock
  cancellation check and the ownership checks are unchanged. The README's
  Timeouts note says the heartbeat never raises a stricter `lock_timeout` or
  `statement_timeout` the host set.
- **Why:** The host's timeouts are its caps on a pool it owns. The heartbeat
  only needs a bound no later than its lease, and a stricter host bound
  already meets that.
- **Expected behaviour:**
  - With both session timeouts at 30 ms and a 2 s budget, a bounded heartbeat
    blocked on a row lock returns a database error within 500 ms, and the
    session's values are still 30 ms afterwards
    (`transitions::bounded_heartbeat_respects_a_stricter_session_timeout`).
  - With PostgreSQL's default of `0`, the budget applies as before
    (`transitions::bounded_heartbeat_gives_up_when_its_lock_wait_exceeds_the_bound`).
  - A heartbeat that hits a host timeout counts as a failed heartbeat
    (`pg_task_scheduler_heartbeat_failures_total`), and the lease keeper tries
    again at the next interval until the local deadline, as for any other
    heartbeat error.

## Review 04: cross-cutting decisions

### 47. Identifier columns carry the identifier rule as SQL CHECKs

- **Source:** user (add the CHECKs, on every identifier column, and keep
  `StoredTaskKey`); call (one shared function, the explicit White_Space class,
  the constraint names).
- **Decision:**
  - **The function:** `0001` defines `queue_is_identifier(s TEXT)`, the rule of
    `validate_identifier` in `src/ids.rs`: `char_length(s) BETWEEN 1 AND 255`,
    with no leading or trailing Unicode White_Space. NUL needs no test, because
    PostgreSQL text cannot hold it. Every identifier CHECK calls it, so SQL
    keeps the rule in one place, as Rust does.
  - **The columns** (user: every one): a column has the CHECK exactly when the
    crate reads or writes it as an identifier newtype (`TaskKey`, `TaskName`,
    `QueueName`, `WorkerId`, `EffectName`, `Topic`, `ScheduleName`):
    - `queue_tasks`: `task_key`, `task_name`, `queue`, `locked_by`;
    - `queue_task_attempts`: `worker_id`;
    - `queue_outbox`: `task_key`, `effect_name`, `topic`;
    - `scheduler_jobs` (`cron`): `name`, `task_name`, `queue`;
    - `queue_admin_actions`: `task_name`, `queue`;
    - `queue_pauses`: `queue`;
    - `queue_workers`: `worker_id`;
    - `queue_worker_queues`: `worker_id`, `queue`;
    - `queue_worker_task_names`: `worker_id`, `task_name`.

    Plain-text columns have none: `operator`, `reason`, `label`, `last_error`,
    `last_error_filter`, `error` and `cron_expression`. `locked_by` and the two
    audit columns stay nullable: the function returns NULL for NULL, which a
    CHECK accepts.
  - **The names** (call): each CHECK is `<table>_<column>_identifier` (for
    example `queue_tasks_task_key_identifier`), so tests and operators can name
    it. `queue_outbox.command_key` gets `queue_outbox_command_key_length`,
    `CHECK (octet_length(command_key) BETWEEN 1 AND 2048)`, which is
    `CommandKey`'s rule (entry 28). That makes 20 constraints with `cron`, and
    17 without.
  - **The whitespace class** (call): U+0009–U+000D, U+0020, U+0085, U+00A0,
    U+1680, U+2000–U+200A, U+2028, U+2029, U+202F, U+205F and U+3000, which is
    what Rust's `str::trim` strips, written as `\uXXXX` regex escapes so the
    file stays ASCII. It is not `[[:space:]]`, which follows the locale:
    probing PostgreSQL 13 with the project database's locale showed it rejects
    neither U+00A0 nor U+0085. The old `scheduler_jobs` CHECKs on `name` and
    `task_name` used it, so they let through names that the Rust decode
    rejected. They are replaced, and `scheduler_jobs.queue`, which had no
    CHECK, gets one.
  - Ruling: the function is `LANGUAGE sql IMMUTABLE PARALLEL SAFE`, not
    `STRICT` as planned. PostgreSQL does not inline a STRICT SQL function with
    this body, so each CHECK ran through the function executor. Without
    `STRICT` the verdicts are the same (NULL in gives NULL out, which a CHECK
    accepts), and `EXPLAIN VERBOSE` shows the body inlined. On PostgreSQL 13,
    200,000 rows with four identifier CHECKs each took 1152 ms to insert with
    `STRICT` and 324 ms inlined (94 ms with no CHECK), and 1211 ms against
    373 ms (186 ms) to update: about 4× cheaper per write. PostgreSQL checks
    every CHECK on every update of a row, including claim, heartbeat and
    completion. If wrong, it is one word back.
  - Ruling: the migrations require a UTF8 database. `0001` opens with a `DO`
    block that raises `pg_task_scheduler requires a UTF8 database; this one is
    <encoding>` unless `server_encoding` is `UTF8`, before it creates anything.
    The code-point class and `char_length` need UTF8, and so does JSONB's
    non-ASCII text: in another encoding they see bytes (in SQL_ASCII, `voilà`
    ends in byte 0xA0 and fails the CHECK). Enforcing it states a requirement
    the JSONB columns already had. If wrong, it becomes a line in the README.
  - Ruling: the two regex patterns are escape strings (`E'…\\u0009…'`), so a
    session with `standard_conforming_strings = off` logs no warning about
    nonstandard escapes. The verdicts and the inlining are the same with the
    setting on or off.
  - **Defence in depth** (user): `StoredTaskKey` stays, with the admin JSON's
    tagged `task_key`, the task page's key error, the claim's
    `invalid task_key` quarantine and every identifier newtype's decode check,
    for a database whose CHECK was dropped by hand. The tests of those paths
    drop the named constraint first, through `TestDb::drop_constraint`.
  - The migrations were edited in place, as in entries 17 and 33. There is no
    `0004`.
- **Why:** The Rust types enforced the rule only on what the crate itself wrote
  and read. A raw-SQL producer could store a key, name or queue that a later
  read rejected, and the crate had to quarantine it there (entries 1, 4 and
  44). A CHECK rejects the value at the write, where the producer sees the
  error.
- **Expected behaviour:**
  - For every BMP code point except the surrogates and NUL,
    `queue_is_identifier` gives the same verdict as `TaskName::try_from` on
    `chr(cp) || 'x'` and on `'x' || chr(cp)`; Unicode has no White_Space above
    the BMP. 255 `é` or 255 U+1F600 pass on both sides, and 256 fail
    (`identifier_checks::sql_identifier_rule_matches_rust`).
  - Each covered column has its named CHECK with the expected definition, and
    so does `queue_outbox_command_key_length`
    (`identifier_checks::identifier_constraints_cover_every_identifier_column`).
  - Inserting the task name `' x'` by SQL fails with a check violation
    (SQLSTATE 23514) on `queue_tasks_task_name_identifier`
    (`identifier_checks::queue_tasks_rejects_an_invalid_task_name`).
  - A NULL `locked_by`, and a NULL `queue` or `task_name` on an audit row, are
    accepted (`identifier_checks::nullable_identifier_columns_accept_null`).
  - On a SQL_ASCII database, `0001` fails with `pg_task_scheduler requires a
    UTF8 database; this one is SQL_ASCII` and creates no table (checked by
    hand). The README's requirements line says so.
  - A role that writes the queue tables needs EXECUTE on
    `queue_is_identifier(text)`, because every write's CHECKs call it as that
    role, and inlining does not skip the ACL check. PUBLIC has it by default; a
    database that revokes it must grant it (the admin README's role recipe
    does).
  - A `queue_tasks` write costs about 1 µs more for its four CHECKs (measured
    on PostgreSQL 13).
  - A database built before this change lacks the function and the CHECKs and
    must be dropped and recreated, as must the example's
    (`docker compose down -v`). No Rust API changed.
- **Changed by entry 106:** `queue_outbox` has no `task_key` or `effect_name`,
  and `topic` moved to `queue_outbox_topics`, whose identifier CHECK is
  `queue_outbox_topics_topic_identifier` ([entry 106](#106-an-outbox-command-belongs-to-the-task-row-that-emitted-it),
  [entry 119](#119-the-outboxs-topic-and-payload-are-relations-of-their-own)).

## Review 05: findings

### 48. serde_json parses floats exactly

- **Finding:** (review 05 #1) `serde_json`'s default parser can read a finite
  `f64` back one ULP off: `0.10000000000000005` (bits `0x3fb999999999999d`)
  parses as `0x3fb999999999999c`. A typed enqueue then stored and claimed a
  different number than the caller passed, and idempotency treated adjacent
  values as equal.
- **Source:** call (the reviewer's fix).
- **Decision:** enable the `float_roundtrip` feature of `serde_json`, and no
  code change.
- **Why not `serde_json::to_value` in `to_payload`:** claim
  (`src/store/claim.rs:161`) and `check_stored` parse with the same parser.
  Changing only `to_payload` would make `check_stored` reject exactly stored
  values with `PayloadNotPreserved`, and claim would still misread them.
- **Cost:** float parsing is about 2x slower. Cargo features unify, so the
  feature applies to every crate in a dependent's build that uses
  `serde_json`.
- **Expected behaviour:**
  - An `f64` enqueued as `0.10000000000000005` is claimed with the same bits,
    and enqueueing the adjacent value under the same key is an
    `IdempotencyConflict`
    (`enqueue::enqueue_preserves_f64_bits_and_rejects_the_adjacent_value`).

### 49. Dead-lettering has a fixed one-connection budget

- **Finding:** (review 05 #2) Every claim batch with poisoned rows spawned a
  dead-letter task holding a pool connection, and nothing bounded how many ran
  at once. Entry 45's pacing kept the loop from spinning, but each poll could
  still start another task while earlier ones ran, so dead-letter writes
  stalled in the database could fill the pool and starve claims, heartbeats
  and finalization.
- **Source:** call (the reviewer's fix, and entry 45's named fallback).
- **Decision:**
  - **The budget:** `QUARANTINE_CONNECTIONS = 1`, a constant in
    `src/runtime/worker.rs`, not a setting. `run_until_shutdown` makes one
    `Semaphore` with that many permits and passes it to every claim cycle.
  - **The permit:** a cycle with poisoned rows takes it with
    `try_acquire_owned` and spawns `dead_letter` with it. The task holds it
    until it returns, so the wake its end causes finds it free.
  - **Skip and log:** when the permit is taken, the cycle spawns nothing and
    carries on with its other queues. It logs each row at warn level, with
    `task_id` and `reason`: `dead-lettering is busy; the reaper recovers the
    task after its lease`. The row stays `running`.
- **Why:**
  - An unbounded number of tasks gives no allowance to size the pool for.
  - Waiting for the permit instead would hold the batch's leases, and its
    rows in memory, unbounded, while the stall lasts.
  - The reaper is already the recovery path for a failed dead-letter write
    (entry 45). After the lease it requeues a skipped row, and a later claim
    poisons it again.
- **Note:** a skipped row with no attempts left ends `dead` with `worker lease
  expired`, not its poison reason, the same as after a failed write.
- **Expected behaviour:**
  - With the scheduler's pool at 6 connections (queue limit 1 + 5), every
    move to `dead` stalled on an advisory lock, and five poisoned rows due
    before a healthy task: the healthy task reaches `done` while the lock is
    held, exactly one session waits on the lock, and all five rows end `dead`
    once it is released
    (`worker::stalled_background_work_leaves_room_for_healthy_work`).
    **Changed by entry 51:** the test ran on 4 connections (1 + 3), with only
    dead-lettering stalled, as
    `worker::stalled_dead_letters_leave_room_for_healthy_work`; it now stalls
    maintenance and the registry refresh too
    ([entry 51](#51-the-pool-minimum-counts-every-background-connection)).
  - Six poisoned rows with `claim_batch_size = 1` are all dead-lettered, and
    no more than one is ever `running` at once
    (`claim_loop::poisoned_backlog_is_dead_lettered_one_batch_at_a_time`).
  - The README and `docs/Concurrency.md` size the pool at the sum of queue
    limits + 5 per scheduler, 1 of them for dead-lettering. The default queue
    needs 16 + 5 = 21. **Changed by entry 51:** this said + 3: 1 for
    `LISTEN`, 1 for claims and maintenance, and 1 for dead-lettering, so the
    default queue needed 16 + 3 = 19
    ([entry 51](#51-the-pool-minimum-counts-every-background-connection)).

## Review 06: findings

### 50. Typed producers require arguments to decode back equal

- **Finding:** (review 06 #1) `serde_json` writes a non-finite `f64` as
  `null`, so `Some(f64::INFINITY)` with `Args = Option<f64>` was stored, and
  claimed as `None`. The check compared `Value`s after the loss, and
  `Serialize + DeserializeOwned` cannot show that encoding preserved the
  caller's value.
- **Source:** user (require `PartialEq`, rather than documenting the gap or
  using a serializer that rejects non-finite floats).
- **Decision:**
  - `Task::Args` is `Serialize + DeserializeOwned + PartialEq + Send + 'static`.
  - `typed_payload` serializes the arguments, decodes the payload as `T::Args`,
    and returns `PayloadNotPreserved` if the result differs from the caller's
    value. `enqueue::<T>` and `CreateJob::for_task::<T>` use it.
  - `check_stored` decodes the payload and the stored JSONB text as `T::Args`
    and returns `PayloadNotPreserved` if they differ. It no longer compares
    `Value`s or re-serializes.
  - The error reads `task arguments change meaning when stored as JSON`.
- **Why:**
  - A `Serialize + DeserializeOwned` bound cannot show that encoding preserved
    the caller's value, and checking `Value`s starts after the loss.
  - So the user chose `PartialEq`, over documenting the gap or a serializer
    that rejects non-finite floats.
  - Comparing decoded values checks what the handler receives, whatever the
    type. It also accepts a `HashSet` beside a large `f64`, which the `Value`
    comparison rejected.
- **Expected behaviour:**
  - `Some(f64::INFINITY)` and `Some(f64::NAN)` with `Args = Option<f64>` are
    `PayloadNotPreserved`, and nothing is written
    (`enqueue::enqueue_rejects_non_finite_floats_inside_an_option`,
    `jobs::for_task_rejects_non_finite_floats_inside_an_option`).
  - `Mixed { tags: HashSet<String>, x: 1e18 }` is accepted and claimed equal
    (`enqueue::enqueue_accepts_a_set_beside_a_large_float`).
  - Entry 43's typed-check tests still pass
    (`enqueue::enqueue_rejects_args_that_do_not_round_trip`,
    `enqueue::enqueue_rejects_args_whose_meaning_changes_in_jsonb`,
    `jobs::for_task_rejects_args_that_do_not_round_trip`,
    `jobs::for_task_rejects_args_whose_meaning_changes_in_jsonb`).

### 51. The pool minimum counts every background connection

- **Finding:** (review 06 #2) The documented minimum, the sum of queue
  limits + 3 per scheduler, counted maintenance together with claims and left
  out the worker registry. Maintenance and the registry run on tasks of their
  own, each taking its own connection, so they can stall alongside the one
  dead-letter task. The review stalled all three on a pool of 4 with a queue
  limit of 1: `LISTEN` held the fourth connection, the next claim waited for
  the pool, and a healthy task stayed queued.
- **Source:** call: document the real minimum. Admission control for the
  background paths, to keep a smaller minimum, was rejected as more machinery
  than one constant.
- **Decision:**
  - **The minimum:** the sum of queue limits + 5 per scheduler, one connection
    each for `LISTEN`, the claim loop (claims and cron materialization),
    maintenance, the worker registry, and dead-lettering.
  - **On top of it:** a handler that finishes while its heartbeat transaction
    is still in flight briefly holds a second connection, and its finishing
    update waits on that transaction's row lock anyway. Handlers and the host
    add whatever they take.
  - **Where:** the README's Sizing workers and Connections notes, and the
    Connection pool note in `docs/Concurrency.md`. The Deadpool example is
    16 + 5 = 21.
  - **Example app:** the worker pool is 14: 5 handler slots + 5 + 4 for
    `place_order` handlers taking their own connection.
- **Why:** maintenance and the registry run on their own spawned tasks, each
  acquiring its own connection, and they can stall alongside dead-lettering.
  All five users can hold a connection at once, so the minimum counts five.
- **Expected behaviour:**
  - With the scheduler's pool at 6 connections (queue limit 1 + 5), five
    poisoned rows due before a healthy task, and three stalls held outside the
    pool (the move to `dead` on an advisory lock, maintenance on
    `queue_outbox`, the registry refresh on `queue_worker_task_names`): all
    three are seen waiting on their locks before anything else is checked,
    the healthy task reaches `done` while they hold, exactly one session waits
    on the advisory lock, and all five rows end `dead` once the locks are
    released (`worker::stalled_background_work_leaves_room_for_healthy_work`).
- **Changed by entry 72:** with `cron`, the materializer runs on a task and
  connection of its own, not in the claim loop, so the minimum is + 6 per
  scheduler with `cron`, and the example app's worker pool is 15
  ([entry 72](#72-materialization-and-registry-pruning-run-off-the-claim-and-reap-paths)).

### 52. Browse pages start from ±infinity, not year 1 or 9999

- **Finding:** (review 06 #3) With no cursor, the browse pages bound year 1
  (queued and running) or year 9999 (done, dead and cancelled) in place of a
  timestamp. PostgreSQL and chrono admit finite timestamps beyond them, and no
  CHECK rules them out, so a `done` row with
  `completed_at = '10000-01-01 00:00:00+00'` was missing from the first page,
  with no continuation. The stand-ins also called `unwrap` outside tests.
- **Source:** call.
- **Decision:**
  - **Binds:** a page with no cursor binds `NULL` for its timestamp. The SQL
    bound is `COALESCE($n, 'infinity'::timestamptz)` in `DONE`, `FAILED` and
    `FAILED_BY_NAME`, and `COALESCE($n, '-infinity'::timestamptz)` in
    `RUNNING`, `QUEUED_DUE` and `QUEUED_FUTURE`.
  - **Removed:** `earliest()` and `latest()`, with their `unwrap`s.
  - **Kept:** the id and priority stand-ins (`0`, `i64::MAX`, `i32::MAX + 1`)
    are in-domain bounds: `i64::MAX` is the top of `bigint`, `0` is below every
    identity id (they start at 1) and `i32::MAX + 1` is above every `integer`.
  - **CHECKs:** migration 0001 adds `CHECK (isfinite(completed_at))` and
    `CHECK (isfinite(locked_until))`, as `due_at` already has (**Changed by
    entry 55:** the `queue_timestamptz` domain replaces all four). A stored
    infinity would sort onto the first page, where chrono cannot decode it, so
    the CHECKs keep the `±infinity` bounds from ever meeting one. NULL passes
    them, and every writer sets finite values.
  - **Ruling:** one query per page is enough. The `COALESCE` bound is part of
    the index condition in both custom and generic plans, so the fallback of
    two query variants per page was not needed.
- **Why:** the year-1 and year-9999 stand-ins were manufactured values with
  `unwrap`s. Finite timestamps beyond them are valid in PostgreSQL and chrono,
  so those rows dropped out of first pages, and `±infinity` are the type's own
  bounds.
- **Expected behaviour:**
  - A `done` row and a `dead` row completed at `10000-01-01 00:00:00+00` each
    appear on their first page
    (`browse::first_pages_include_timestamps_past_year_9999`).
  - Every page, first (`NULL`) and continued, reads its index with no seq scan
    (`performance::queued_page_uses_claim_and_due_indexes`,
    `performance::running_page_uses_lease_index`,
    `performance::done_page_uses_terminal_index`,
    `performance::failed_page_uses_failed_index`,
    `performance::failed_page_by_name_uses_failed_name_index`), and so do the
    custom and generic plans of `FAILED` and `FAILED_BY_NAME`
    (`performance::failed_page_generic_plan_uses_failed_index`,
    `performance::failed_page_by_name_generic_plan_uses_failed_name_index`).
  - For ordinary data, first pages and continuations return the same rows as
    before (`browse::queued_page_matches_claim_order_across_segments`,
    `browse::running_page_orders_by_lease_expiry`,
    `browse::done_and_failed_pages_newest_first_with_filters`,
    `browse::done_and_failed_pages_break_completed_at_ties_by_id`).
  - A row with an infinite `completed_at` or `locked_until` cannot be stored
    (`schema_checks::infinite_completed_at_is_rejected`,
    `schema_checks::infinite_locked_until_is_rejected`).

## Review 07: findings

### 53. A handler suspended past its lease is never resumed

- **Finding:** (review 07 #1) `dispatch` polled the handler first in a biased
  `select!`. When the handler's awaited event and the lease keeper's timer were
  both ready on one poll, the handler ran one more segment after its local lease
  deadline, and could start an effect outside PostgreSQL on an expired lease.
- **Source:** call (the reviewer's fix).
- **Decision:** the arms are ordered `keep_lease`, `shutdown.expired`, then the
  handler; the arm bodies are unchanged. A handler suspended past the local
  deadline, once the runtime has observed it, is dropped when it would next
  resume. A segment already running at the deadline is not preempted, and a
  result returned in the same poll as the deadline is dropped as a lost lease,
  which the reaper recovers: a retry, or `dead` on its last attempt.
- **Why:** the database fences worker transitions but cannot fence an effect
  started outside PostgreSQL. This matches the rule that no handler starts on an
  expired lease.
- **Expected behaviour:**
  - A handler whose timer is due when the local deadline passes is not resumed
    (`worker::a_handler_suspended_past_its_lease_is_not_resumed`).
  - A DB-contained handler holding its row lock still progresses while a
    heartbeat waits, and a draining handler keeps its lease
    (`worker::db_contained_handler_survives_heartbeat_while_holding_row_lock`,
    `worker::draining_handler_keeps_its_lease`).

### 54. Typed retries match on equal arguments

- **Finding:** (review 07 #2) `enqueue` compared canonical JSONB text, so two
  equal `HashSet`s that serialize in different orders were an
  `IdempotencyConflict`, though the handler decodes them to the same value.
- **Source:** user (compare typed values, rather than keeping canonical JSONB
  text and documenting that a retry must reproduce the same array order).
- **Decision:** `EXISTING` selects `task_name = $2 AS same_name` and
  `payload::text AS stored`, and no longer binds the payload. A retry returns
  the existing task when the name is the same and `decode_stored::<T::Args>`
  (text, then `Value`, then `T::Args`, as the worker decodes it) yields a value
  equal to `args` by `PartialEq`. Anything else, including a stored payload that
  does not decode, is `IdempotencyConflict`. Admission already proved the new
  arguments decode back equal, so comparing with `args` compares what the
  handler would receive. The queue and priority are still not compared. The
  outbox `same_content` check keeps canonical JSONB text.
- **Why:** the handler receives the decoded value, so equal values are the same
  request whatever order a set serializes in. `Value` equality still tells `1`
  from `1.0`, and a stored payload the type cannot decode is not the same
  request.
- **Expected behaviour:**
  - Equal sets in another serialization order return the first task
    (`enqueue::idempotency_matches_equal_sets_in_another_order`).
  - A stored payload that does not decode as `T::Args` is a conflict
    (`enqueue::idempotency_conflicts_when_the_stored_payload_does_not_decode`).
  - With `Args = Value`, `1` then `1.0` conflicts
    (`enqueue::idempotency_with_value_args_keeps_numeric_scale`).
  - Kept: `Count(1)` then `Ratio(1.0)` conflicts, reordered object keys match,
    and different content conflicts
    (`enqueue::idempotency_distinguishes_payloads_that_decode_differently`,
    `enqueue::idempotency_ignores_payload_key_order`,
    `enqueue::conflicting_duplicate_is_rejected`).
- **Changed by entry 106:** the outbox `same_content` check is gone
  ([entry 106](#106-an-outbox-command-belongs-to-the-task-row-that-emitted-it)).

### 55. Every stored timestamp is one chrono can hold

- **Finding:** (review 07 #3) PostgreSQL's finite `TIMESTAMPTZ` range runs to
  294276 AD, but chrono 0.4's `NaiveDate::MAX` is 262142-12-31. A row past it
  (for example from a SQL import) fails Diesel's decode ("Tried to deserialize
  a timestamp that is too large for Chrono"), and one such row failed a whole
  browse page. The four `isfinite` CHECKs covered only four columns.
- **Source:** call.
- **Decision:** migration 0001 creates
  `queue_timestamptz AS TIMESTAMPTZ CHECK (isfinite(VALUE) AND VALUE < '262143-01-01 00:00:00+00')`.
  Every `TIMESTAMPTZ` column in migrations 0001 to 0003 (19 columns) uses it,
  keeping `NOT NULL` and defaults, and the four `isfinite` CHECKs (`due_at`,
  `locked_until`, `completed_at`, `next_run_at`) are removed. `src/schema.rs`
  and every bind stay `Timestamptz`. PostgreSQL's lower bound (4713 BC) is
  already inside chrono's range.
- **Why:** a SQL import can write any timestamp column, and Rust decodes all of
  them. Following entry 47, every column gets the rule, and a domain states it
  once. The browse pages' `±infinity` bounds still lie outside the domain, so
  they never meet a stored value.
- **Expected behaviour:**
  - A timestamp at or past `262143-01-01` is a check violation
    (`schema_checks::timestamp_past_chronos_range_is_rejected`).
  - No `timestamptz` column lacks the domain
    (`schema_checks::every_timestamp_column_uses_queue_timestamptz`).
  - The last instant chrono can hold appears on a first page
    (`browse::the_last_instant_chrono_can_hold_appears_on_a_first_page`).
  - Kept: `schema_checks::infinite_due_at_is_rejected`,
    `schema_checks::infinite_completed_at_is_rejected`,
    `schema_checks::infinite_locked_until_is_rejected`,
    `schema_checks::infinite_next_run_at_is_rejected` and
    `browse::first_pages_include_timestamps_past_year_9999` still pass.

## Review 08: findings

### 56. A dropped DB-contained handler's lock ends within one lease of its last statement

- **Finding:** (review 08 #1) A handler dropped inside `lock_owned`'s
  transaction leaves its pooled connection idle in transaction, holding the row
  lock, until the connection is recycled or the process exits. Peers' reapers
  skip the row meanwhile.
- **Source:** call, a server-side bound in place of the reviewer's
  owned-transaction API.
- **Decision:** `lock_owned` returns `SchedulerError::Config` outside a
  diesel-async transaction. Its locking statement also sets the transaction's
  `idle_in_transaction_session_timeout` to the lease left (whole milliseconds,
  rounded up, within `1..=2147483647`), or keeps the host's setting when that
  is non-zero and smaller. The timer runs from the session's last statement, so
  the server ends an abandoned session at most one remaining lease after it.
  Skipped: setting the bound inside the lock statement, so a handler dropped
  between the row lock and the bound keeps the row unbounded (`ponytail:` in
  `lock_owned`).
- **Why:** deadpool checks a returned connection only at its next checkout, and
  a lock holder must commit within the lease anyway. The server can end the
  abandoned session by itself, which releases the row.
- **Expected behaviour:**
  - `transitions::lock_owned_outside_a_transaction_is_rejected`
  - `transitions::lock_owned_bounds_idle_time_by_the_lease`
  - `transitions::lock_owned_keeps_a_stricter_host_idle_timeout`
  - `worker::a_dropped_db_contained_handler_releases_its_row_within_the_lease`
  - Unchanged: `worker::db_contained_handler_survives_heartbeat_while_holding_row_lock`.
- **Changed by [entry 70](#70-every-transition-bounds-its-transaction-before-it-locks):**
  the bound is now set before the row lock, by every transition, not only
  `lock_owned`, and covers `lock_timeout` and `statement_timeout` as well. The
  skipped gap is gone, and so is the `ponytail:`.

### 57. The reaper closes the attempt it reaps

- **Finding:** (review 08 #2) `REAP` closed the attempt with a plain `UPDATE`
  that read the statement snapshot. Under READ COMMITTED its row lock follows
  the task to its newest version, so when another connection reaped and
  reclaimed the task after the reaper's snapshot, the reaper requeued the
  reclaimed lease and left that lease's attempt, inserted after the snapshot,
  open under a `queued` task.
- **Source:** call (the cancel path's upsert).
- **Decision:** `expired` selects `id, attempts, lock_token, locked_by`, which
  `SELECT … FOR UPDATE` returns from the locked, newest version. `closed` is
  `CANCEL`'s upsert: `INSERT INTO queue_task_attempts` from `expired` joined
  to `reaped` on `id`, with `ON CONFLICT (task_id, lock_token) DO UPDATE SET
  finished_at, outcome, error … WHERE queue_task_attempts.finished_at IS
  NULL`. `ON CONFLICT` finds an attempt the snapshot cannot see. A missing
  attempt is inserted closed; a running task always has its attempt, so this
  only repairs an imported row, as cancel does.
- **Why:** the reclaim commits its attempt with its claim, so any reclaim that
  commits between the reaper's snapshot and its row lock is invisible to a
  plain `UPDATE`. Cancel already meets the same gap with the same upsert.
- **Ruling:** in the regression, the second connection reaps and reclaims in a
  transaction it begins before the gated reaper's statement starts and commits
  while that reaper waits. A reclaim made after the statement starts has a
  `locked_until` later than its `statement_timestamp()` cutoff
  ([entry 63](#63-the-reaper-reads-only-expired-leases-retention-is-schema-wide)),
  so the reaper would skip the row and never reach the upsert. The test
  asserts that the gated reaper reaped the task.
- **Expected behaviour:**
  - A reaper held after its snapshot while another transaction reaps,
    reclaims and commits reaps the reclaimed lease and closes its attempt; no
    task that is not `running` has an open attempt
    (`maintenance::a_reaper_resumed_after_a_reclaim_closes_the_new_attempt`).
  - Unchanged: `maintenance::reaper_requeues_with_crash_retry_delay`,
    `maintenance::reaper_kills_exhausted_task`,
    `maintenance::reaper_ignores_live_leases`,
    `maintenance::concurrent_reapers_reap_each_task_once` and
    `maintenance::reaper_skips_row_locked_by_db_contained_transaction`.

### 58. A bulk replay replays each task at most once

- **Finding:** (review 08 #3) `REPLAY_BATCH` selected every dead or cancelled
  row up to `max_task_id`, batch after batch. A replayed task that failed
  again (or was cancelled by another operator) between batches matched again
  and was replayed a second time, and a call could loop on a failing task.
- **Source:** call (`completed_at`, not `updated_at`, which heartbeats move;
  no membership table).
- **Decision:** `REPLAY_BATCH` adds `AND completed_at < $7`, bound to the
  action's `at`, which `start_action` returns. A replayed row has NULL
  `completed_at` until it finishes again, and that finish is after the action
  began, so each task is replayed at most once per call. `completed_at` is a
  column of `queue_tasks_failed_name_idx`, so the predicate is an index
  condition. `max_task_id` stays as the recorded audit bound.
- **Why:** `updated_at` would not do for bulk cancel, which is unchanged: it
  re-cancels a task only if an operator replays that task mid-sweep, and the
  README says so.
- **Expected behaviour:**
  - A task that fails again after the action began is not replayed again
    (`bulk::a_replay_batch_skips_a_task_that_failed_after_the_action_began`).
  - Unchanged: `bulk::replay_matching_filters_by_last_error` and
    `performance::replay_matching_uses_failed_name_index`.
- **Changed by entry 73:** the timestamp rule is gone. Each batch records the
  tasks it changed in `queue_admin_action_tasks` and skips the ones its action
  already changed, so bulk cancel is at most once per action too, and the test
  above is renamed
  `bulk::a_replayed_task_that_fails_again_is_not_replayed_by_the_same_action`
  ([entry 73](#73-admin-actions-record-the-tasks-they-changed-continue-resumes-an-action)).

### 59. A wakeup commits or fails with its change

- **Finding:** (review 08 #4) `enqueue`, `replay`, `replay_matching` and
  `resume_queue` sent `pg_notify` in a second statement. In autocommit a
  failure of that statement came after the change had committed, so the
  caller got an error for a change that was visible, and a retry found the
  task already enqueued, queued or resumed.
- **Source:** call (in-statement notify, with bulk progress recorded in the
  audit row instead of an error variant).
- **Decision:** `INSERT`, `REPLAY`, `REPLAY_BATCH` and `RESUME` call
  `pg_notify('queue_available', '')` once per changed row, in the same
  statement, and not at all when nothing changed. The four separate
  `SELECT pg_notify` statements are gone. A failing notify therefore rolls
  the change back. PostgreSQL delivers one notification per transaction.
  `replay_matching` batches are still separate statements: after an error,
  earlier batches stay committed and the audit row's `affected` is the
  committed progress.
- **Why:** one statement is atomic in autocommit and inside the caller's
  transaction alike. A new error variant for partial bulk progress would
  duplicate what the audit row already records.
- **Expected behaviour:**
  - A failing wakeup inserts nothing
    (`enqueue::a_failed_wakeup_inserts_nothing`).
  - A failing wakeup replays nothing, single or bulk
    (`bulk::a_failed_wakeup_replays_nothing`).
  - A failing wakeup leaves the queue paused
    (`pause::a_failed_wakeup_leaves_the_queue_paused`).
  - An enqueue that rolls back sends no wakeup and leaves no row
    (`enqueue::a_rolled_back_enqueue_sends_no_wakeup`).
  - Unchanged: `enqueue::enqueue_notifies_queue_available` and
    `worker::notification_wakes_idle_worker`.

### 60. The listener's buffer is drained every cycle

- **Finding:** (review 08 #5) The worker read its listening connection's
  notifications only while idle in the wait. A busy worker that never waited
  let them pile up in diesel-async's unbounded channel.
- **Source:** call (a drain at the top of the loop, not a receiver task).
- **Decision:** `store::drain_notifications` takes every buffered
  notification without waiting, and `None` means the listener failed. The run
  loop calls it at the top of each iteration and resets a failed listener
  as the wait does; `notified` uses it for its post-wake drain.
- **Why:** a notification only means "claim now", and the loop is about to
  claim.
- **Expected behaviour:**
  - A drain takes every buffered notification, then finds none
    (`claim_loop::draining_notifications_empties_the_buffer`).
  - The backlog is bounded by one cycle
    (`claim_loop::one_drain_takes_more_than_the_coop_budget`).
- **Changed by entry 75:** a receiver task reads the listening connection
  continuously, so nothing is left to drain. `drain_notifications`, `notified`
  and both tests are gone ([entry 75](#75-a-receiver-task-owns-the-listening-connection)).

### 61. A queued task always has an attempt left

- **Finding:** (review 08 #6) Nothing stopped a queued row from having no
  attempts left, or `attempts` from exceeding `max_attempts`. The claim's
  predicate (`attempts < max_attempts`) would skip such a row forever: it would
  never run and never be cleaned up. `retry` and `reap_expired` also treated
  any status but `dead` as requeued.
- **Source:** call.
- **Decision:** migration 0001 adds `CHECK (attempts <= max_attempts)` and
  `CHECK (status <> 'queued' OR attempts < max_attempts)`, and
  `CHECK (status <> 'running' OR attempts >= 1)`. A running row is a claimed
  attempt, and the reaper and cancel upserts insert `attempt_no = attempts`
  into `queue_task_attempts` (`attempt_no >= 1`): one imported running row with
  `attempts = 0` would fail that whole statement on every pass and stop the
  reaper for the schema. Every transition already satisfies all three. `retry` and `reap_expired` parse the returned status
  into `TaskStatus`: `Queued` and `Dead` are mapped, anything else is
  `SchedulerError::Invariant`. Skipped: invariants across the task and attempt
  tables (one open attempt per task, open if and only if running), because a
  partial unique index on open attempts would make every attempt close a
  non-HOT update, which migration 0003's closing comment rules out; a typed
  attempt projection; a generated SQL/Rust vocabulary.
- **Why:** a CHECK on the row costs nothing on update, where a cross-table
  constraint would cost HOT updates on the hottest path.
- **Expected behaviour:**
  - A queued row with `attempts = max_attempts` is a check violation
    (`schema_checks::a_queued_task_with_no_attempts_left_is_rejected`).
  - So is `attempts = max_attempts + 1`
    (`schema_checks::attempts_above_max_attempts_are_rejected`).
  - A running row with `attempts = 0` is a check violation
    (`schema_checks::a_running_task_with_no_attempt_is_rejected`).

### 62. Tasks reference their admin action; a pause repeats its audit row by decision

- **Finding:** (review 08 #7) `queue_tasks.admin_action_id` pointed at
  `queue_admin_actions` with no foreign key, on the reasoning that the audit
  outlives task retention. That reasoning applies to the audit's `task_id`, not
  to this direction: the task is the shorter-lived row. Separately, a pause
  repeats its operator, reason and time in both `queue_pauses` and the audit.
- **Source:** user (approve the pause duplication, rather than normalizing
  `queue_pauses` to a reference to its action); call (the FK).
- **Decision:**
  - Migration 0003 adds `queue_tasks_admin_action_fk`, a foreign key from
    `queue_tasks.admin_action_id` to `queue_admin_actions (id)`. Nothing deletes
    an action. `queue_admin_actions.task_id` keeps no foreign key. The comments
    that said "No FK" are corrected.
  - `queue_pauses` keeps its own operator, reason and `paused_at`. The pause
    row is the current state, and the audit row is the append-only record of the
    operation that created it. Both are written in one statement. This is an
    approved exception in [Normal Form](SchedulerDesign.md#normal-form), and
    each exception's reason is labelled **needed for a CHECK** or **access
    cost**.
- **Why:** the FK stops a task naming an action that does not exist, at no cost
  to the hot path. Normalizing the pause would turn every claim's pause check
  into a join for no gain, since the audit never changes.
- **Expected behaviour:**
  - A task naming a missing admin action is a foreign-key violation
    (`schema_checks::a_task_naming_a_missing_admin_action_is_rejected`).
  - Pause and resume are unchanged (`pause::*`).
- **Changed by entry 77:** `queue_pauses` no longer repeats its operator,
  reason and time. It references its pause action by a composite foreign key,
  and `paused_queues` joins the action
  ([entry 77](#77-three-relations-split-the-schedule-cursor-bulk-progress-and-the-pause)).
- **Changed by entry 73:** `queue_tasks.admin_action_id` and its foreign key
  are gone, with that test. The tasks an action changed are rows of
  `queue_admin_action_tasks`, whose composite foreign key references the
  action ([entry 73](#73-admin-actions-record-the-tasks-they-changed-continue-resumes-an-action)).

### 63. The reaper reads only expired leases; retention is schema-wide

- **Finding:** (review 08 #8) `locked_until <= clock_timestamp()` is a volatile
  bound, so it filtered `queue_tasks_expired_lease_idx` instead of bounding
  it: a pass with nothing expired read every live lease. Separately, nothing
  said that maintenance deletes from the whole schema, so two schedulers with
  different `Retention` on one schema shorten each other's idempotency
  horizon.
- **Source:** call.
- **Decision:** `REAP` uses `locked_until <= statement_timestamp()`. A lease
  that expires during the statement waits for the next pass. The `Retention`
  rustdoc and the README say that maintenance covers the whole schema: every
  scheduler deletes from the same tables, so schedulers sharing a schema must
  use the same retention, and the shortest one sets every producer's
  idempotency horizon.
- **Why:** `statement_timestamp()` is stable, so it is an index bound, and it is
  never later than the `clock_timestamp()` an owner's own expiry check reads,
  so a lease the reaper takes is one its owner's check already rejects.
  Retention stays a per-scheduler setting; requiring one value is the smaller
  change.
- **Expected behaviour:**
  - With only live leases, the custom and generic plans of `REAP` read
    `queue_tasks_expired_lease_idx` with `locked_until` in an `Index Cond`
    (`performance::reaper_with_only_live_leases_bounds_the_lease_index`).
  - The `Retention` rustdoc and README state the retention scope above.

### 64. Time inputs are quantized to PostgreSQL's microsecond

- **Finding:** (review 08 #9) chrono carries nanoseconds, PostgreSQL stores
  microseconds. A due time with sub-microsecond digits was truncated on bind, so
  a task could become eligible before the instant given, and a 1.5 µs
  `LeaseDuration` was a different length locally and in the SQL interval.
- **Source:** call (round eligibility up, rather than rejecting sub-microsecond
  input).
- **Decision:** `EnqueueOptions::at` and `ScheduleUpdate::SetNextRunAt` round
  their instant up to the next whole microsecond through one helper,
  `round_up_to_micros`; the returned `due_at` / `next_run_at` is the effective
  instant. `LeaseDuration::try_from` keeps its range checks on the input, then
  truncates to whole microseconds. **Skipped:** leap-second instants.
- **Why:** rounding up keeps the guarantee that a task is never claimed before
  its due time; rejecting would make a harmless input an error. Truncating the
  lease makes the local deadline and the SQL interval the same value.
- **Expected behaviour:**
  - A sub-microsecond due time moves forward only
    (`models::tests::round_up_to_micros_moves_forward_only`).
  - A lease is truncated to whole microseconds, and 1 µs stays valid
    (`models::tests::lease_duration_truncates_to_whole_microseconds`).
  - An enqueue stores and returns the rounded instant
    (`enqueue::a_due_time_rounds_up_to_the_microsecond`).
  - A pinned `next_run_at` is stored rounded
    (`jobs::set_next_run_at_rounds_up_to_the_microsecond`).
  - **Changed by entry 80:** leap-second instants are documented, not skipped
    (see [entry 80](#80-intervals-round-up-and-leap-seconds-are-documented)).

### 65. A task's argument type changes under a new name

- **Finding:** (review 08 #10) nothing said how to change a task's argument type
  while rows of the old shape are queued, running or retained.
- **Source:** call (docs only).
- **Decision:** the README section "Changing a task's arguments" sets the
  protocol: give the new type a new versioned name (`charge.v2`) and register
  both handlers through the rollout; switch producers after every worker has the
  new handler; retire the `charge.v1` handler once no `charge.v1` task is queued
  or running and none that is retained will be replayed. **Skipped:** a task
  descriptor type and a versioned envelope.
- **Why:** the stored row carries only the name, so one name must keep one
  codec, and a Serde default would run old rows with a new meaning.
- **Expected behaviour:** no code changes. The README section states the deploy
  sequence, and its code, if any, is a doctest.

### 66. Handlers classify every error; `?` does not convert

- **Finding:** (review 08 #11) `impl<E: Error> From<E> for TaskError` made `?`
  silently mark a task `dead`, so a transient database or I/O error was
  permanent unless the author remembered to map it. `run_until_shutdown`
  returned a `Result` but had no error path.
- **Source:** user (remove the blanket `From`, rather than making `?` retry or
  keeping it permanent), plus a call on `run_until_shutdown`.
- **Decision:** the blanket `From` is deleted. `TaskError::retry` and
  `TaskError::permanent` take `impl Into<Box<dyn Error + Send + Sync>>` (a
  `String`, a `&str` or any error) and keep a typed cause. `TaskError`
  implements `std::error::Error`; its `source()` is the cause's own `source()`.
  The registry's decode failure is an explicit `TaskError::permanent(e)`.
  `Scheduler::run_until_shutdown` returns `()`; startup and claim failures
  surface through `Scheduler::health()` (`Degraded`, with `last_error`) while
  the runtime keeps retrying. **Skipped:** a preflight check, a readiness enum
  and private `TaskLease` fields.
- **Why:** the user chose explicit classification over any default. A
  preflight or readiness enum would add API for a case health already reports;
  PostgreSQL checks lease ownership, and a forged `attempt_no` only changes a
  backoff.
- **Expected behaviour:**
  - A typed cause is kept: `retry(io_error)` is retryable and displays the cause
    (`error::tests::task_error_keeps_a_typed_cause`).
  - `?` on a `serde_json::Error` in a handler does not compile (the
    `compile_fail` doctest on `TaskError`).
  - A payload that does not decode is dead after one attempt
    (`worker::undecodable_arguments_are_dead_after_one_attempt`).
- **Changed by entry 81:** `TaskError::cause()` returns the cause itself, to
  downcast; `source()` still forwards the cause's own source
  ([entry 81](#81-causes-and-no-ops-stay-visible)).

### 67. Admin configuration rejects unusable states

- **Finding:** (review 08 #12) `with_basic_auth` accepted an empty user list and
  a duplicate name; the standalone config accepted `users` under
  `trusted_header`, a `header` under `basic`, and `pool_size = 0`; a sub-millisecond
  `statement_timeout` became `"0"`, which PostgreSQL reads as no timeout.
- **Source:** call (one checked boundary).
- **Decision:** `with_basic_auth` returns `AuthConfigError::NoUsers` and
  `DuplicateUser { user }`; the standalone parser keeps its own checks. The
  standalone config rejects `users` under `trusted_header` and any `header` under
  `basic` (`header` is an `Option<String>`), and `pool_size` is `NonZeroUsize`.
  `db::read` binds `timeout_ms`: whole milliseconds rounded up, capped at
  `i32::MAX`, `"0"` only for `Duration::ZERO`, documented as no timeout.
  **Skipped:** a full tagged-sum refactor of the parser.
- **Why:** each state was unusable or silently different from what was written;
  rejecting at the boundary is the smaller change.
- **Expected behaviour:**
  - An empty list is an error
    (`auth::tests::with_basic_auth_rejects_no_users`).
  - A duplicate name is an error
    (`auth::tests::with_basic_auth_rejects_a_duplicate_name`).
  - `users` under `trusted_header` is a parse error
    (`config::tests::rejects_users_in_trusted_header_mode`).
  - `header` under `basic` is a parse error
    (`config::tests::rejects_header_in_basic_mode`).
  - `pool_size = 0` is a parse error (`config::tests::rejects_zero_pool_size`).
  - Timeouts round up and zero stays zero
    (`db::tests::timeout_ms_rounds_up_and_keeps_zero`).

### 68. The example parses its form and relay inputs

- **Finding:** (review 08 #13) the example's receipt form treated any variant
  other than `changed` as `same`, `back` swallowed an encoding failure with
  `unwrap_or_default`, and the outbox relay read the payload by untyped index and
  marked every pending row published, whatever its topic or shape.
- **Source:** call.
- **Decision:** `ReceiptForm.variant` parses into `ReceiptVariant { Same, Changed }`
  and anything else is the red banner "Variant must be same or changed.". `back`
  returns a `Result`, so an encoding failure is a 500. `place_order` builds its
  payload from `OrderPlaced`; the relay selects `topic = 'orders'`, decodes each
  payload as `OrderPlaced`, and marks only the decoded rows published. A row that
  does not decode is logged at `warn` and left pending. The README says the
  "simulated crash" is a demo label for a transaction error after the insert.
  **Skipped:** a `Flash` sum type.
- **Why:** an example is copied; it should not show a typo becoming a default or a
  relay acknowledging messages it never read.
- **Expected behaviour:**
  - Only `same` and `changed` parse
    (`web::tests::receipt_variant_accepts_only_same_and_changed`).
  - A payload without `order_id` does not decode
    (`tasks::tests::order_placed_needs_an_order_id`).
  - The live order flow is unchanged: `OrderPlaced` serializes to the same JSON.
- **Changed by entry 79:** a row that does not decode is recorded in
  `outbox_rejected` and shown as *rejected*, no longer left pending.

### 69. Releases tag first and check a fresh consumer

- **Finding:** (review 08 #14) the release steps published before tagging, so the
  README's `v0.1.0` links 404ed on release day; nothing built the packaged crate
  as an outside user would; `compose.yml` mounted `postgres-data` at a path the
  postgres:13 image does not use, so the volume held nothing; and the README had
  no single install path.
- **Source:** call.
- **Decision:**
  - `docs/Publishing.md` tags and pushes `v0.1.0` before `cargo publish`, and
    adds a consumer step before publishing: unpack the packaged `.crate`, depend
    on it by path with a freshly resolved lockfile (`cargo +1.88
    generate-lockfile`), build on Rust 1.88, then against PostgreSQL 13 apply the
    packaged migrations and enqueue, claim and complete one task.
  - `compose.yml` mounts `postgres-data` at `/var/lib/postgresql/data`. This
    resets the local `:55432` database once.
  - The README opens with one "Install" path: the direct dependencies, the
    migrations applied to the schema the pool's `search_path` uses, READ
    COMMITTED, and the connection budget.
  - **Skipped:** a CI job for the consumer check, because release is a manual
    checklist.
- **Why:** a tag that exists first makes the links work when the crate appears,
  and a fresh lockfile on the MSRV is the build a new user gets.
- **Expected behaviour:** the database now survives a container recreate. Tests
  create their own schemas, so the reset loses nothing (`just build::check`
  passes on the fresh database). The consumer check is run by hand at release.
- **Changed by entry 74:** the consumer check compiles the README's Install,
  Enqueue and Worker samples verbatim as the consumer binary, then runs its task.
- **Changed by entry 96:** the check moved into CI's `consumer` job, which
  runs it against PostgreSQL 14
  ([entry 96](#96-postgresql-14-is-the-minimum-local-development-runs-18)).

## Review 09: findings

### 70. Every transition bounds its transaction before it locks

- **Finding:** (review 09 #1) `finish` and the shutdown `release` ran their
  transactions inside the dispatch future, which `in_flight.shutdown()` aborts
  once `RELEASE_TIMEOUT` passes. The aborted statement kept running on the
  server, and its connection went back to deadpool with the transaction open,
  holding the row lock past the lease. Only `lock_owned` set an idle bound, and
  only after it had taken the row lock (entry 56's `ponytail:`).
- **Source:** call.
- **Decision:**
  - Every worker-owned transition (`heartbeat`, `heartbeat_bounded`,
    `complete`, `complete_with_outbox`, `release`, `retry`,
    `fail_permanently`/`fail_owned` and `lock_owned`) first runs `BOUND`, before
    its row lock. `BOUND` reads `locked_until - clock_timestamp()` from the row
    matching `id` and `lock_token`, without a lock, and sets `lock_timeout`,
    `statement_timeout` and `idle_in_transaction_session_timeout` to it with
    `set_config(…, true)`: whole milliseconds, rounded up, within
    `1..=2147483647`. A non-zero host value that is smaller is kept (the
    `SET_TIMEOUTS` pattern). The bounds last for the rest of the transaction,
    the caller's when the transition runs inside one.
  - `heartbeat_bounded` runs `BOUND` before `SET_TIMEOUTS`, so its lock and
    statement timeouts are the smaller of the lease left and `lock_wait`, and
    its idle bound is the lease left.
  - `lock_owned` runs `BOUND`, then the lock statement, then the guard;
    `LOCK_OWNED` no longer sets anything.
  - The worker's `finish` and `release` take the connection in the dispatch, as
    `keep_lease` does, and spawn only the store call. The spawned task hands
    the connection back with the result, so the `ended_elsewhere` check reuses
    it. Dropping its `JoinHandle` does not cancel it; a panic is logged.
  - Each public transition's rustdoc says not to cancel it mid-flight but to
    spawn it, and states the bound: each statement and each idle gap is
    limited by the lease left at the call, so a dropped call's session ends
    within two to three times that (final review: in a completion, the row
    lock's wait, the attempt-row lock's wait and the idle gap after it can each
    take the full lease left; this said about twice).
  - Ruling: `BOUND` matches only a live lease (`locked_until >
    clock_timestamp()`), and no row is `LostOwnership` at once, before any
    lock, where the spec set 1 ms bounds on an expired lease. A 1 ms idle bound
    ended the session before the lock statement arrived in about 1 run in 20
    under parallel load, so `every_transition_fails_after_hard_lease_expiry`
    got "connection closed". No row already meant the guard would fail. If
    wrong, drop the expiry from `BOUND`'s `WHERE` and the zero-row check.
  - Ruling: a transition whose lock wait reaches the end of the lease now
    fails with the bound's statement or lock timeout, a database error, instead
    of waiting for the holder and then returning `LostOwnership` (entry 21).
    The three `*_waiting_on_a_lock_past_expiry_loses_ownership` tests became
    `*_waiting_on_a_lock_gives_up_at_expiry`.
  - The bounds also cap each later statement in a DB-contained handler's
    transaction at the lease left when it called `lock_owned`.
    `maintenance::reaper_skips_row_locked_by_db_contained_transaction` now
    holds the row past expiry with two 0.6 s sleeps instead of one 1.2 s sleep.
  - Skipped: `transaction_timeout`, which would bound the whole transaction,
    needs PostgreSQL 17; the documented minimum is 13.
- **Why:** with the bound set before the lock, no statement, lock wait or idle
  gap of a dropped transition outlasts the lease left, so the server ends the
  abandoned session and releases the row without the client. A lock holder
  must commit within the lease anyway (README "PostgreSQL-contained work"). The
  runtime spawns its finalizers so its own aborts never abandon a transaction.
- **Expected behaviour:**
  - The reviewer's case: a `complete` blocked on another transaction's
    attempt-row lock is dropped, and that transaction commits; the task row is
    free within twice the lease plus a margin
    (`transitions::a_dropped_complete_releases_the_row_within_twice_the_lease`).
  - A `lock_owned` dropped while it waits for the row lock ends within the
    lease plus a margin once the blocker commits
    (`transitions::a_lock_owned_dropped_while_waiting_ends_within_the_lease`).
  - A host's stricter `lock_timeout` is kept, and the idle bound is the lease
    left (`transitions::bound_keeps_stricter_host_timeouts`).
  - Shutdown aborts a dispatch whose completion is blocked on a row lock; once
    the lock is free the completion still commits, and the task is `done`
    (`worker::an_aborted_finalizer_still_commits`).
  - A lock wait past expiry ends at expiry and changes nothing
    (`transitions::complete_waiting_on_a_lock_gives_up_at_expiry`,
    `transitions::heartbeat_waiting_on_a_lock_gives_up_at_expiry`,
    `transitions::lock_owned_waiting_on_a_lock_gives_up_at_expiry`).
  - Unchanged: `transitions::bounded_heartbeat_gives_up_when_its_lock_wait_exceeds_the_bound`
    and `transitions::every_transition_fails_after_hard_lease_expiry`.

### 71. A stored timestamp is when its statement ran

- **Finding:** (review 09 #2) a stored `now()` is the time its transaction
  started. A transition run in a caller's transaction that had been open for a
  while stored a `due_at` that counted its retry delay from the start of that
  transaction, and a `completed_at` and `finished_at` that could precede the
  attempt's `started_at`.
- **Source:** call.
- **Decision:** every `now()` whose value is stored becomes
  `statement_timestamp()`: the `SET` and `VALUES` of each write statement, the
  `DEFAULT` of each timestamp column in migrations 0001-0003, and the times the
  materializer and `jobs` read to compute a cursor. Each guarded transition
  UPDATE returns its `statement_timestamp() AS at`, and `close_attempt` binds it
  to `finished_at`, so one operation records one time. Where one statement
  writes a time and closes the attempt (the reaper's and the cancels' upserts),
  both use `statement_timestamp()`. Lease expiries stay `clock_timestamp()`, and
  statements that only read (retention cutoffs, overview windows, `next_due_in`,
  the browse pages) keep `now()`.
- **Why:** the statement runs after `LOCK_ROW`, which runs after the claim
  committed, so its time is never before `started_at`, and a delay counts from
  the call. It becomes visible when its transaction commits, which in a
  caller's transaction can be later.
- **Expected behaviour:**
  - A retry's `due_at` is at least its delay after a clock read just before the
    call, in a transaction opened earlier
    (`transitions::retry_due_at_counts_from_the_call_not_the_transaction`).
  - `completed_at` equals the attempt's `finished_at`, and neither precedes
    `started_at`, in a transaction opened before the claim
    (`transitions::a_transition_in_an_older_transaction_records_one_time_after_the_claim`).

### 72. Materialization and registry pruning run off the claim and reap paths

- **Finding:** (review 09 #3) the claim loop awaited `materialize` before it
  listened or claimed, and the materializer set no lock or statement timeout, so
  a lock held on `scheduler_jobs` (a migration, say) stopped every ordinary
  claim of a `cron` worker. `maintenance_pass` ran `prune_workers` before its
  first reap, so a lock held on `queue_workers` stopped lease recovery.
- **Source:** call.
- **Decision:**
  - **Materializer loop:** with `cron`, `run_until_shutdown` spawns
    `materialize_loop` as it spawns `maintain`, on the same child token, so
    shutdown and a dropped run future stop it too. It runs `materialize` at once
    and then every `max_poll_interval` (missed ticks delayed), racing `cancel`.
    The claim loop no longer materializes, and its `next_materialize` wait goes.
  - **Bounds:** each job's transaction in `materialize_due_jobs` sets
    transaction-local `lock_timeout` and `statement_timeout` to 30 s, next to the
    30 s idle guard. A stricter non-zero host value is kept (the `SET_TIMEOUTS`
    pattern). Inside a caller's transaction none of the three is set, as before.
  - **Health:** the loop publishes each run's error on a
    `watch::channel<Option<String>>` (`None` on success). The claim loop's wait
    also wakes on `changed()` and reports at once, combining the last claim
    cycle's error (first) with the materializer's last error, so `Degraded`
    appears without waiting for a claim cycle, even while no queue has a free
    permit. A materializer failure counts once per failed run: a report counts
    it only when the watch changed since the last report.
  - Ruling: after that report the wait goes on, to the same deadline; a run is
    no reason to claim, and one that inserts tasks notifies. Waking into a claim
    cycle instead claimed a poisoned row while the previous one was still being
    dead-lettered, which left it `running` for the reaper, and
    `claim_loop::poisoned_backlog_is_dead_lettered_one_batch_at_a_time` failed.
  - **Pool budget:** one more connection with `cron`. The minimum is the sum of
    queue limits + 5 per scheduler, or + 6 with `cron` (README Sizing workers
    and Connections, `docs/Concurrency.md`). The example app, which enables
    `cron`, sizes its worker pool at 15.
  - **Pruning:** `keep_registered` runs `prune_workers` after each periodic
    upsert, on the same connection; a failure is logged and counted through
    `registry_failed`. `maintenance_pass` no longer prunes.
  - Ruling: the local nextest profile runs at most 16 tests at a time
    (`.config/nextest.toml`). With the materializer's connection, one test per
    CPU on a 22-CPU host passed the dev database's 100 connections ("sorry, too
    many clients already"); 16 takes the same wall time. CI's `cargo test` runs
    4 at a time and is unchanged.
- **Why:** an ordinary task must not wait on the schedule tables, and lease
  recovery must not wait on a display-only table. With the bounds, a stalled
  relation lock becomes a failed run, reported through health, within 30 s.
- **Expected behaviour:**
  - A `cron` worker completes an ordinary task within 5 s while another session
    holds `ACCESS EXCLUSIVE` on `scheduler_jobs`
    (`worker::an_ordinary_task_runs_while_the_schedule_table_is_locked`).
  - On a pool whose sessions set `statement_timeout = 200` (a stricter host
    value), the same lock makes `health()` report `Degraded` within 5 s, with a
    `last_error` naming the statement timeout, while `max_poll_interval` is 10 s
    and no claim cycle is due; the ordinary task still completes
    (`worker::a_stalled_materializer_degrades_health_while_claims_run`).
  - With `ACCESS EXCLUSIVE` held on `queue_workers` and `reaper_interval`
    100 ms, a task whose lease expired is reaped to `queued` within 5 s
    (`registry::a_locked_registry_does_not_delay_reaping`).

### 73. Admin actions record the tasks they changed; Continue resumes an action

- **Finding:** (review 09 #4) a bulk replay inferred which tasks it had
  replayed from a timestamp (entry 58's `completed_at < at`). With
  transaction-start times, a cancel and a bulk replay in one caller transaction
  read the same time, so the replay skipped the task the cancel had just
  changed. A bulk cancel had no such rule at all. Separately, the result page's
  Continue button posted the original filters, so it started a new action with
  a new id bound, operator and reason instead of continuing the one it named.
  And the replay filter could not say which errors it meant: `Option<String>`
  was "exact text or any", the admin read an empty `error` as any, and the
  overview grouped a NULL `last_error` with `''`, so the no-error group's link
  replayed every failure of its name.
- **Source:** call.
- **Decision:**
  - Migration 0003 adds `queue_admin_action_tasks (action_id, action,
    task_id)`, primary key `(action_id, task_id)`, one row per task a replay
    or cancel changed. Its `action` is CHECKed to `replay` or `cancel`, and the
    composite foreign key `(action_id, action)` references
    `queue_admin_actions (id, action)`, which gains `UNIQUE (id, action)`.
    There is no foreign key to the task: the audit outlives task retention.
    `queue_admin_action_tasks_task_idx (task_id, action_id)` serves the task
    page. The table grows by one row per task changed (a bulk cancel of
    100,000 tasks writes 100,000), and nothing prunes it: task retention and
    cleanup leave it, as they leave the action rows.
  - `queue_admin_actions.task_id`, `queue_admin_actions.affected`,
    `queue_admin_actions_task_idx`, `queue_tasks.admin_action_id` and
    `queue_tasks_admin_action_fk` go. The audit row never changes after its
    insert. A single action is `max_task_id IS NULL` with a task name and
    queue, and its task is its one membership row, which its one statement
    writes; the shape CHECK cannot see that. A bulk action keeps
    `max_task_id`.
  - `CANCEL`, `queue::REPLAY`, `CANCEL_BATCH` and `REPLAY_BATCH` insert their
    membership rows in a CTE over the rows they changed, in the statement that
    changes them. `REPLAY_BATCH` drops `completed_at < $7`. Both batches add
    `NOT EXISTS (SELECT 1 FROM queue_admin_action_tasks m WHERE m.action_id =
    $n AND m.task_id = queue_tasks.id)`, so an action changes each task at most
    once, with no clock, for cancel too. The primary key turns a race past the
    anti-join into an error, never a second change.
  - `AdminAction.affected` is a `store::Count`: the action's membership rows,
    read up to a `count_cap` and capped at it, the admin UI's convention.
    `admin_actions` and `task_actions` take a `count_cap`; `task_actions` takes
    the task id and lists every action with a membership row for it, single or
    bulk. `store::admin_action` reads one action by id. `TaskView` loses
    `admin_action_id`. `BulkOutcome.affected` stays this call's exact count.
  - `store::resume_bulk(conn, action_id, budget)` reads the bulk action's kind,
    filter and `max_task_id`, then runs more batches of it through the same
    loop as `cancel_matching` and `replay_matching`. `None` means no bulk
    replay or cancel has that id. A continuation belongs to the original
    action, its operator and its reason.
  - Admin: the result page shows Continue only when the budget was spent, and
    its form posts only `action_id`. Run again still posts the filters, typed
    name and reason, which is a new action; after a Continue it carries the
    original action's fields. The overview's recent actions and the task page
    show `affected` as a capped count, and the task page's `Admin action` row
    goes.
  - **The error filter.** `store::ErrorFilter` is `Any`, `Missing`
    (`last_error IS NULL`) or `Exact(String)`, where `Exact("")` matches only
    `''`. `BulkAction::Replay { error: ErrorFilter }`, `replay_matching`,
    `count_replayable` and `FailedFilter.error` take it. `REPLAY_BATCH`,
    `COUNT_REPLAYABLE`, `FAILED` and `FAILED_BY_NAME` bind its mode text and
    the nullable text: `($m = 'any' OR ($m = 'missing' AND last_error IS NULL)
    OR ($m = 'exact' AND last_error = $v))`. The audit row stores it as
    `error_filter TEXT CHECK (error_filter IN ('any', 'missing', 'exact'))`,
    with `last_error_filter` exactly when it is `exact`; the shape CHECK
    requires `error_filter` on a bulk replay and forbids both columns
    elsewhere, so `resume_bulk` reads back the filter the action ran with.
    `DEAD_GROUPS` and `OVERVIEW_FAILED_ATTEMPTS` group by the raw value, so
    `FailureGroup.error` is `Option<String>`, and NULL and `''` are two
    groups. Admin URLs and forms carry `error_filter=any|missing|exact`, plus
    `error` for `exact` only; an absent `error_filter` is `any`. A group links
    with `missing` for no error and `exact` otherwise, even for `''`, to the
    failed list and to the bulk confirm, whose forms carry the mode on. The
    overview shows the no-error group's error as `—`.
  - **Ruling** (final review): `error` with any mode but `exact`, or with
    none, is 400 `error is only for error_filter=exact.`, on the bulk form and
    the failed list alike. A link from before `error_filter` (`error=x` alone,
    which meant exactly `x`) would otherwise widen to `any`.
  - **Ruling:** the mode predicate stays a filter on the same index scans, so
    the SQL shape stands. Checked: `REPLAY_BATCH` in a custom plan with `any`
    (`performance::replay_matching_uses_failed_name_index`);
    `COUNT_REPLAYABLE` in custom and generic plans with `any` and `exact`
    (`performance::count_replayable_uses_failed_name_index`); `FAILED` in a
    custom plan with `exact`, and in custom and generic plans with `any` and
    `missing`; `FAILED_BY_NAME` in a custom plan with `any`, and in custom and
    generic plans with `any` and `exact` (the four `performance::failed_page_*`
    tests). No generic plan of `REPLAY_BATCH` is checked.
- **Why:** membership is a fact about each task, so it is recorded per task in
  the statement that makes it true, and nothing has to be inferred from clocks.
  The task page can then list every action that changed a task. A Continue
  button that starts a new action widens the selection to tasks enqueued since,
  and records them under a new id. A missing error and an empty one are
  different facts, and a filter that cannot tell them apart replays the wrong
  tasks.
- **Expected behaviour:**
  - In one transaction, `store::cancel` of a queued task and then
    `replay_matching` of its name replay it: `affected` 1, the task `queued`
    (`bulk::a_cancel_then_replay_in_one_transaction_replays_the_task`).
  - A replayed task that fails again before the next batch is not replayed
    again by the same action
    (`bulk::a_replayed_task_that_fails_again_is_not_replayed_by_the_same_action`).
  - A task the action replayed and another action then cancelled is left
    `cancelled` by the action's next batch
    (`bulk::a_task_cancelled_by_another_action_is_not_replayed_again`).
  - A task a bulk cancel cancelled and another action then replayed is left
    `queued` by the cancel's next batch, which cancels 0
    (`bulk::a_task_replayed_by_another_action_is_not_cancelled_again`). Without
    the anti-join that batch fails on the membership primary key.
  - With 1,100 dead tasks, `replay_matching` on a zero budget stops after 500
    with `BudgetSpent`; `resume_bulk` replays the other 600 under the same
    action id; the audit has one row, with `affected` 1,100, not capped
    under a cap of 10,000 (`bulk::resume_bulk_continues_the_same_action`).
  - An action that changed nothing reads `affected` 0
    (`bulk::an_empty_replay_reads_zero_affected`).
  - A membership row naming a pause action is rejected, by the `action` CHECK
    or the composite foreign key
    (`schema_checks::a_membership_row_for_a_pause_action_is_rejected`).
  - A task cancelled in bulk and then replayed singly lists both actions,
    newest first; a cap of 1 reads the bulk count as capped
    (`admin_audit::the_task_page_lists_single_and_bulk_actions`).
  - The admin's Continue posts `action_id`, cancels the rest under the same
    action, and the audit keeps one row
    (`actions::continue_resumes_the_same_action`,
    `actions::tests::budget_spent_result_offers_continue`).
  - Unchanged with the anti-join: `performance::replay_matching_uses_failed_name_index`
    and `performance::bulk_cancel_batch_reads_only_live_rows`.
  - Each of `Exact("")`, `Missing` and `Exact("x")` runs on its own task name
    with three dead tasks, whose `last_error` is `''`, NULL and `'x'`. Every
    count, all taken before any replay, is 1; each replay requeues only its
    own task; and each audit row reads back its filter
    (`bulk::error_filters_select_only_their_own_group`).
  - The failed list filtered `Missing` lists only the NULL one, `Exact("")`
    only the `''` one, with or without a task name
    (`browse::failed_page_filters_missing_and_empty_apart`).
  - A NULL and an empty error are separate overview groups, for dead tasks and
    failed attempts (`overview::null_and_empty_errors_are_separate_groups`).
  - The group link for no error carries `error_filter=missing`; for `''` it
    carries `error_filter=exact&error=`
    (`pages::tests::group_links_name_exactly_their_error`). The failed list
    reads the same fields
    (`lists::tests::failed_filter_reads_the_error_filter_into_its_meaning`).
  - `error` without `error_filter`, or with `any` or `missing`, is 400
    `error is only for error_filter=exact.`
    (`pages::tests::error_is_only_for_an_exact_filter`); the bulk form and the
    failed list reject `error=x` alone
    (`actions::tests::parse_rejects_a_cancel_with_an_error_filter`,
    `lists::tests::failed_filter_reads_the_error_filter_into_its_meaning`).
  - A bulk replay row with no `error_filter`, or with `last_error_filter` but
    no `exact`, violates `queue_admin_actions_shape`
    (`schema_checks::admin_action_shape_is_checked`).
  - The mode predicate keeps the indexes in both plans:
    `performance::count_replayable_uses_failed_name_index`,
    `performance::failed_page_generic_plan_uses_failed_index` and
    `performance::failed_page_by_name_generic_plan_uses_failed_name_index`.
- **Changed by entry 86:** `cancel_matching` and `replay_matching` are replaced
  by `start_bulk` plus `resume_bulk`, and bulk calls require autocommit, so the
  caller-transaction expectation above no longer applies
  ([entry 86](#86-bulk-actions-start-then-run)).
- **Changed by entry 90:** a single replay or cancel again stores `task_id` on
  its audit row and writes no membership row. Membership is bulk-only and its
  composite foreign key proves that shape
  ([entry 90](#90-a-single-action-names-its-task-membership-proves-bulk)).

### 74. The README samples build in a fresh consumer

- **Finding:** (review 09 #5) the README's Enqueue sample uses `uuid::Uuid` in a
  Serde-derived type, but Install did not list `uuid`, so a consumer that copied
  the Install block failed with `E0433`. The Worker sample hid a
  `serde_json::Value` task, a crate Install also did not list.
- **Source:** call.
- **Decision:**
  - Install adds `uuid = { version = "1", features = ["serde"] }`.
  - The Worker sample registers `SendEmail` with `SendEmailArgs`, as in Enqueue,
    not `serde_json::Value`, so both samples need only the Install dependencies.
  - `docs/Publishing.md`'s consumer step compiles the Install, Enqueue and
    Worker samples verbatim as the consumer binary on Rust 1.88 from a fresh
    lockfile, then runs its task against PostgreSQL 13.
- **Why:** the README is the first code a new user copies; the release check
  built a consumer from the packaged crate but not from the README's text.
- **Expected behaviour:** a crate with exactly the Install dependencies builds
  both samples on Rust 1.88, and the enqueued task reaches `done` under the
  Worker sample's scheduler. The README doctests (`just build::check`) compile
  each sample alone; they are not the fresh-lockfile Rust 1.88 consumer. The
  samples' hidden wrappers are `pub async fn example`, so
  `docs/Publishing.md`'s harness can include them as modules unchanged.
- **Changed by entry 96:** the consumer check moved from `docs/Publishing.md`
  into CI's `consumer` job, against PostgreSQL 14 instead of 13
  ([entry 96](#96-postgresql-14-is-the-minimum-local-development-runs-18)).

### 75. A receiver task owns the listening connection

- **Finding:** (review 09 #6) the scheduler's `LISTEN` session is borrowed from
  the host's pool, but its cleanup ran `UNLISTEN *`, which also removed the
  host's own subscriptions on that session. `notified` woke on a notification
  from any channel, and the drain at the top of each cycle did not run while a
  claim was blocked.
- **Source:** call (replaces entry 60's once-per-cycle drain).
- **Decision:**
  - `listen` is a task that owns the pooled connection. It runs
    `LISTEN queue_available` and then reads the notification stream
    continuously. A `queue_available` notification calls `notify_one()` on a
    shared `tokio::sync::Notify`, which stores at most one permit, so a burst
    while the loop is busy is one wakeup. Other channels are ignored.
  - On a stream error or end, or when `cancel` fires, it runs
    `UNLISTEN queue_available`, never `*`, and drops the connection. It is
    spawned on the `background` token (entry 72), so an aborted or dropped run
    future stops it too, and it runs `UNLISTEN` on its own task, so a stalled
    connection cannot delay shutdown.
  - The run loop's wait selects `wake.notified()`. At the top of each
    iteration, a finished receiver (never started, no connection, a failed
    `LISTEN` or a failed connection) is spawned again, and the receiver logs
    why it ended, with the warnings the loop logged before.
  - Ruling: the claim waits for a new receiver's `LISTEN` to take effect (a
    `oneshot` it sends once listening, or drops when it ends), so a task
    enqueued after the claim's snapshot is notified, as when the loop ran
    `LISTEN` itself before claiming.
  - `store::drain_notifications`, `notified`, the `Listener` drop guard and the
    comment about Tokio's cooperative budget go, with entry 60's two tests.
    Skipped: a unit test of the coalescing, which is `Notify`'s own contract.
  - README "Connections" and `docs/Concurrency.md` "Wakeups and Polling": the
    scheduler holds one pool connection for `LISTEN` while it runs. Sessions it
    borrows must not carry the host's own `LISTEN`s, whose notifications it
    would consume while it holds the session; a host that listens on pooled
    sessions gives the scheduler a pool of its own.
- **Why:** the host owns its sessions' other subscriptions, so the scheduler
  removes only the one it added. A receiver that reads all the time keeps the
  connection's buffer empty whatever the loop is doing, a blocked claim
  included.
- **Expected behaviour:**
  - On a pool of 8 whose every session `LISTEN`s on `host_channel`, a scheduler
    that runs a task and stops leaves every session listening on
    `host_channel` and none on `queue_available`
    (`worker::a_borrowed_session_keeps_the_hosts_own_listen`).
  - A run future aborted, or dropped outside the runtime, leaves no pooled
    session listening on `queue_available`
    (`worker::aborted_run_stops_maintenance_and_unlistens`,
    `worker::run_dropped_outside_runtime_still_unlistens`).
  - An idle worker wakes on a notification
    (`worker::notification_wakes_idle_worker`).

### 76. An attempt closes once, and only failures carry a diagnostic

- **Finding:** (review 09 #7) `CLOSE_ATTEMPT` matched on `(task_id, lock_token)`
  alone, so a second close of the same attempt overwrote its `finished_at`,
  `outcome` and `error`. Nothing stopped an open, `done` or `released` attempt
  from carrying an `error`, and `Attempt.error` was readable beside an
  `AttemptState` that said it was open.
- **Source:** call.
- **Decision:**
  - `CLOSE_ATTEMPT` adds `AND finished_at IS NULL`. Closing a closed attempt
    matches no row, so the transition rolls back with `Invariant`, as a missing
    attempt does.
  - `queue_task_attempts_error_on_failure` allows an `error` only when the
    outcome is `retry`, `dead`, `lease_expired` or `cancelled`. The test is
    `coalesce(outcome IN (...), false)`, because an open attempt's NULL outcome
    would make a bare `IN` unknown, which a CHECK passes.
  - `close_attempt` takes an `AttemptOutcome` and binds `as_str()`.
  - `AttemptState::Closed` carries `error: Option<String>`; `Attempt.error` and
    the separate error column read go. `AttemptState::from_columns` returns
    `Invariant` for an open attempt that has an error. The browse page's
    current attempt reads the error too.
  - **Skips kept:** entries 61 and 66 still hold. There is no active-attempt
    relation or deferred cross-table constraint, which would add a write and an
    index to the claim and close path. `TaskLease` fields stay public.
    PostgreSQL decides ownership, and `attempt_no` only shapes a backoff.
    The docs say that a task import must write a running task's open attempt,
    and that reap and cancel repair a missing one.
- **Why:** an attempt is a record of one claim, so it closes once. A diagnostic
  belongs to a failed close, and the type that says "open" cannot also hold one.
- **Expected behaviour:**
  - `complete` on a lease whose attempt is already closed fails with
    `Invariant` and leaves the task running and the attempt unchanged
    (`transitions::closing_a_closed_attempt_is_an_invariant`).
  - An open attempt, and a `done` one, with an `error` is a check violation
    (`schema_checks::an_open_attempt_with_an_error_is_rejected`,
    `schema_checks::a_done_attempt_with_an_error_is_rejected`).
  - The `outcome` CHECK accepts every `AttemptOutcome` value and rejects any
    other (`schema_checks::the_outcome_check_accepts_exactly_attempt_outcomes`).
- **Changed by entry 91:** `AttemptState::Closed` and `close_attempt` now share
  `AttemptClose`, every failure carries its diagnostic in Rust, and the CHECK
  requires rather than merely permits that diagnostic
  ([entry 91](#91-one-attempt-close-type-at-both-boundaries)).

### 77. Three relations split: the schedule cursor, bulk progress and the pause

- **Finding:** (review 09 #8) The reviewer proposed splitting three groups that
  entries 42, 62 and the review 02 exception for the cursor had kept together:
  the schedule's `next_run_at` beside its definition, the running `affected`
  count on the audit row, and the pause's operator, reason and time repeated in
  `queue_pauses` and the audit.
- **Source:** user (all three splits). This reverses the user's review 08
  approval of the pause duplication (entry 62) and the exceptions of entry 42
  and review 02. The policy stays 5NF.
- **Decision:**
  - **Schedule cursor** (Task 8): `scheduler_job_cursors (job_id, next_run_at)`
    holds the cursor, and `scheduler_jobs.next_run_at` goes. The materializer
    finds due jobs through the cursor's index and locks the job row. Every
    cursor write happens under its job's row lock, so the lock order is job →
    cursor → pause. Advancing the cursor leaves `scheduler_jobs.updated_at`,
    which now means "definition changed".
  - **Bulk progress** (entry 73): `affected` is a capped count of
    `queue_admin_action_tasks` rows, so the audit row never changes after its
    insert and a role running bulk actions needs no `UPDATE` on
    `queue_admin_actions`.
  - **Pause** (Task 11): `queue_pauses` is `(queue, action_id, action)` with a
    composite foreign key to `queue_admin_actions (id, action, queue)`, which
    gains `UNIQUE (id, action, queue)` beside `UNIQUE (id, action)`. The
    operator, reason and time are the action's, read by a join in
    `paused_queues`. `pause_queue` inserts the action and then the pause row in
    one transaction, and rolls back when the queue is already paused, so a
    pause that did not happen leaves no audit row. The claim's predicate and
    the registry's flag still read `queue_pauses` by queue alone.
  - **Remaining exceptions, renewed with their reasons** in
    [Normal Form](SchedulerDesign.md#normal-form): `queue_tasks`' wide row and
    the attempt-close columns (needed for a CHECK); the audit's nullable target
    columns (needed for its shape CHECK); `queue_outbox.published_at` (access
    cost, the user's decision); the worker registry's observed values (needed
    for a CHECK on `in_use`, access cost for the rest).
- **Why:** each split removes a fact stored twice or a column that changes on
  its own, at the cost of a join on an admin read or a second row written under
  a lock the writer already holds. The claim path is unchanged.
- **Expected behaviour:**
  - A job's cursor advances without changing `scheduler_jobs.updated_at`
    (`materialize::advancing_the_cursor_leaves_the_definition_unchanged`), and a
    cursor moved during the due scan is kept
    (`materialize::a_cursor_moved_during_the_due_scan_is_kept`).
  - Deleting a job deletes its cursor
    (`jobs::deleting_a_job_deletes_its_cursor`), and the due-schedule scan reads
    the cursor index (`performance::due_schedule_scan_reads_the_cursor_index`).
  - A pause row naming a resume action, or a pause action for another queue, is
    a foreign-key violation
    (`schema_checks::a_pause_naming_a_resume_action_is_rejected`,
    `schema_checks::a_pause_naming_another_queues_action_is_rejected`).
  - A concurrent second pause returns `false` and leaves exactly one pause
    action (`pause::a_concurrent_second_pause_writes_no_audit_row`), as does
    pausing a paused queue (`pause::pausing_a_paused_queue_writes_no_audit_row`).
- **Changed by entry 89:** the policy is now 6NF, and the claim's access path is
  an explicit user exception rather than a reason to leave independent facts in
  `queue_tasks`
  ([entry 89](#89-the-schema-is-in-6nf-the-remaining-groups-are-explicit-exceptions)).

### 78. Each terminal status has its own cleanup budget

- **Finding:** (review 09 #9) `cleanup` let `done`, `dead` and `cancelled` share
  one `batch_size` budget, `done` first. A large `done` backlog starved `dead`
  and `cancelled` rows, although `Retention::batch_size` says it bounds each
  delete statement.
- **Source:** call.
- **Decision:**
  - Each status statement binds `batch_size`, and the `left` arithmetic is gone.
  - `CleanupSummary` reports `done`, `dead`, `cancelled` and `outbox`. `tasks()`
    is the sum of the three task counts, and `any_full(batch)` is true when any
    count reached `batch`.
  - `maintenance_pass` keeps cleaning while `any_full` holds, and its
    `kind = "task"` metric increments by `tasks()`. The reap still runs between
    rounds.
  - **Skipped:** index changes. Measure first.
- **Why:** a retention backlog in one status must not delay deletion in the
  others, and the documented bound is per statement.
- **Expected behaviour:**
  - With more than `batch_size` expired `done` rows and some expired `dead` and
    `cancelled` rows, the first `cleanup` call deletes `batch_size` `done` rows
    and all the others
    (`maintenance::cleanup_serves_every_terminal_status_each_call`).

### 79. The example relay rejects undecodable messages visibly

- **Finding:** (review 09 #10) the relay left a message that did not decode
  pending, so it was selected, warned about and skipped on every tick, and the
  outbox view showed it as pending for ever.
- **Source:** call.
- **Decision:**
  - `demo.sql` adds `outbox_rejected (outbox_id BIGINT PRIMARY KEY REFERENCES
    queue_outbox (id) ON DELETE CASCADE, error TEXT NOT NULL, rejected_at
    timestamptz NOT NULL DEFAULT now())`.
  - The relay selects `payload::text` and skips ids already rejected. `split`
    decodes each row with `serde_json::from_str::<OrderPlaced>`. In one
    transaction the relay inserts each failure with its error text, logs it at
    `warn`, and marks only the decoded rows published. `published_at` stays
    reserved for delivered rows.
  - The outbox view shows a rejected row as *rejected*.
- **Why:** an example is copied; a poison message should leave the queue of work
  and stay inspectable, not loop silently.
- **Expected behaviour:**
  - A bad row does not hide a good one beside it
    (`outbox::tests::a_bad_row_does_not_hide_a_good_one`).
  - An out-of-range number rejects only its own row
    (`outbox::tests::an_out_of_range_number_is_rejected_per_row`).
  - A rejected row is not selected again; the SQL was checked by hand against a
    scratch schema.

### 80. Intervals round up, and leap seconds are documented

- **Finding:** (review 09 #11) `pg_interval` truncated to whole microseconds, so
  a positive sub-microsecond delay became zero and a retry was immediate. The
  docs said leap-second instants were not handled.
- **Source:** call.
- **Decision:**
  - `pg_interval` rounds up to the next whole microsecond
    (`as_nanos().div_ceil(1000)`); `Duration::ZERO` stays zero. Every caller is
    safe: `LeaseDuration` is already truncated, and retention, crash and retry
    delays only move later.
  - `round_up_to_micros`, `EnqueueOptions::at` and `ScheduleUpdate::SetNextRunAt`
    say that a leap-second instant (`:60.f`) is stored as the same fraction of
    the following second, later and never earlier.
  - **Skipped:** a checked-instant type. A pre-4713 BC instant is already a
    database error, not a silent change.
- **Why:** a positive delay must never be immediate, and a stored due time must
  never be earlier than the one given.
- **Expected behaviour:**
  - 0 ns is 0 µs, 1 ns and 1000 ns are 1 µs, 1001 ns is 2 µs
    (`models::task_enum_tests::pg_interval_rounds_up_to_the_microsecond`).
  - A 500 ns retry delay gives a `due_at` 1 µs after the attempt's `finished_at`
    (`transitions::a_sub_microsecond_retry_delay_is_not_immediate`).
  - Enqueuing at `2016-12-31T23:59:60.250Z` returns `2017-01-01T00:00:00.250Z`
    (`enqueue::a_leap_second_due_time_is_stored_as_the_next_second`).

### 81. Causes and no-ops stay visible

- **Finding:** (review 09 #12) `TaskError` gave no way to reach its typed
  cause, `SchedulerError::Pool` held only the error's text, and `pause` on a
  paused job or `resume` on an active one reported `Changed`.
- **Source:** call.
- **Decision:**
  - `TaskError::cause()` returns the boxed cause for downcasting. `source()`
    keeps forwarding the cause's own source, as `#[error(transparent)]` does, so
    a chain does not print the message twice; the rustdoc says so.
  - `SchedulerError::Pool(PoolError)` keeps the boxed error as its `#[source]`;
    the display text is unchanged. The worker and the admin crate pass the
    error, not `to_string()`.
  - `Applied` gains `Unchanged`. The pause insert's row count, or the delete's,
    decides it. The admin API maps `Unchanged` to 204, like `Changed`, because
    the postcondition holds.
  - **Skipped:** an `Interrupted` variant with no cause.
- **Why:** callers can classify a cause or a pool failure by type, and a caller
  can tell a no-op from a change.
- **Expected behaviour:**
  - `cause()` downcasts to the original error
    (`error::tests::task_error_keeps_a_typed_cause`).
  - A pool error's `source()` downcasts to the pool's error
    (`error::tests::pool_error_keeps_its_source`).
  - `pause` twice is `Changed` then `Unchanged`
    (`jobs::pausing_twice_is_changed_then_unchanged`); `resume` twice likewise
    (`jobs::resuming_twice_is_changed_then_unchanged`).

### 82. Admin inputs are parsed into their meaning

- **Finding:** (review 09 #13) the admin carried form strings past the edge:
  the bulk form became a `replay: bool` and an optional error text, so a cancel
  could carry an error filter that nothing read, and an empty `error` meant
  "any". Configuration and audit text were also accepted unchecked: a user name
  with `:` could never log in, a `base_path` like `admin/` built broken links,
  a bad `auth.header` failed only after startup, and an audit row could have a
  blank operator or reason.
- **Source:** call.
- **Decision:**
  - **The bulk form.** `actions::parse` reads `BulkParams` into the core
    `store::BulkAction` (no admin enum) and a `BulkFilter`, or a 400 message.
    `error_filter` and `error` read through `pages::error_filter` into an
    `ErrorFilter` (entry 73). `action=cancel` with an error filter other than
    `any` (or none) is 400 `Cancel takes no error filter.`; `exact` without an
    `error` field is 400 `An exact error filter needs an error.`; an `error`
    field with any other mode, or none, is 400 `error is only for
    error_filter=exact.` (entry 73's final-review ruling); an unknown mode is
    400 `Unknown error filter.`. The confirm, count, mutation and
    result pages then match on the `BulkAction`, and the hidden fields echo
    `error_filter` and `error` only when the request had them. The failed
    list reads the same fields with the same function.
  - **Configuration.** `with_basic_auth` rejects a user name containing `:`
    (`AuthConfigError::InvalidUser`), since a Basic credential splits at the
    first one, and (final review) a blank one (`name.trim().is_empty()`),
    whose every action would fail the audit text CHECK; the standalone config
    applies the same rules. `base_path` is empty,
    or starts with `/` and does not end with `/`. `auth.header` is parsed into
    a `HeaderName` when the config loads, so a bad one is a `ConfigError`.
  - **Audit text.** `queue_admin_actions` has a CHECK,
    `queue_admin_actions_text_present`, that `operator` and `reason` contain a
    non-space character. The shape CHECK is named
    `queue_admin_actions_shape` (final review: both were unnamed, so errors
    read `queue_admin_actions_check` and `_check1`).
- **Why:** a form whose fields are parsed into the action they ask for cannot
  run an action that ignores part of what was asked.
- **Expected behaviour:**
  - `error_filter=exact&error=` is `Replay { error: Exact("") }`,
    `error_filter=missing` is `Missing`, and no `error_filter` is `Any`
    (`actions::tests::parse_reads_the_error_filter_into_its_meaning`).
  - `action=cancel&error_filter=exact&error=x` is a 400, `Cancel takes no error
    filter.`; `error=x` alone, `error_filter=missing&error=x` and a cancel's
    `error=` are 400 `error is only for error_filter=exact.`
    (`actions::tests::parse_rejects_a_cancel_with_an_error_filter`).
  - A replay from a group link counts and replays only that error, and Run
    again carries `error_filter` (`actions::bulk_cancel_runs_and_offers_rerun`).
  - A `:` in a user name is `InvalidUser`
    (`auth::tests::with_basic_auth_rejects_a_colon_in_a_name`,
    `config::tests::rejects_a_colon_in_a_user_name`), and so is an empty or
    whitespace-only one (`auth::tests::with_basic_auth_rejects_a_blank_name`,
    `config::tests::rejects_a_blank_user_name`).
  - `base_path = "admin"` and `"/admin/"` are config errors; `""` and `"/admin"`
    load (`config::tests::rejects_a_relative_base_path`,
    `rejects_a_trailing_slash_base_path`,
    `accepts_empty_and_absolute_base_paths`).
  - `header = "bad header"` is a config error
    (`config::tests::rejects_an_invalid_header_name`).
  - An empty or whitespace-only operator or reason violates
    `queue_admin_actions_text_present`
    (`schema_checks::a_blank_operator_or_reason_is_rejected`,
    `pause::a_blank_reason_is_a_check_violation`).

## Review 10: findings

### 83. Lease-owned work is bounded from its first statement

- **Finding:** the review's finding 1 says `BOUND` installs the timeouts in the
  same statement that first reads `queue_tasks`, so with an `ACCESS EXCLUSIVE`
  lock on the table and zero session timeouts, a finalizer can wait there
  forever, and a spawned finalizer outlives the worker and its lease.
- **Source:** the whole-repository review 10, finding 1
  (docs/reviews/whole-repo-review-10.md).
- **Decision:**
  - Every worker-owned transition takes an optional budget. With one, it runs
    `set_timeouts(budget)` (entry 88) before `BOUND`, so the read `BOUND`
    makes is bounded too, and `BOUND` then tightens the bounds to the
    database's lease left. Each public transition is the `…_within(…, None)`
    call of a `#[doc(hidden)]` variant: `complete_within`,
    `complete_with_outbox_within`, `release_within`, `retry_within`,
    `fail_permanently_within` and `dead_letter_within`. `fail_permanently_within`
    is not in the plan's list; the worker's permanent-failure path needs it.
    `heartbeat_bounded` keeps its signature and runs its own
    `set_timeouts(lock_wait)` before `BOUND`.
  - The runtime passes the lease left. `dispatch` keeps a local deadline that
    `keep_lease` advances, and hands it to `finish` and to the forced-shutdown
    `release`. Each acquires its connection under `timeout_at(deadline)` and
    then takes `budget_left(deadline)`; with nothing left it sends no SQL,
    logs "lease ended before finalization; the reaper recovers the task" and
    returns.
  - Dead-lettering spawns each row's transition, as `finish` does, and
    recomputes the budget before each row; its deadline is the claim's send
    time plus the lease.
  - Both `ended_elsewhere` call sites run `lease_status` inside
    `bounded(conn, stall_timeout, …)`, so the lease check cannot wait past
    `stall_timeout`; the lease keeper's lost arm no longer wraps it in a
    `heartbeat_interval` timeout.
  - A direct caller of a public transition has no budget. `bounded_doc!` says
    its first statement waits under the session's own `lock_timeout` and
    `statement_timeout`, and that with zero (the default) session timeouts the
    initial lease read can wait indefinitely; callers set both, or rely on the
    worker runtime.
- **Why:** a bound that starts after the first read does not cover the wait the
  review observed. The runtime knows the lease left; the database's own
  timestamp tightens it afterwards.
- **Expected behaviour:**
  - `complete_within`, `heartbeat_bounded` and `dead_letter_within` with the
    task table locked fail within their budget
    (`transitions::complete_within_waits_at_most_its_budget`,
    `transitions::heartbeat_bounded_waits_at_most_lock_wait_for_a_locked_table`,
    `transitions::dead_letter_within_waits_at_most_its_budget`).
  - A finalizer blocked by a table lock taken while the handler runs ends with
    its lease, not with the lock; the reaper then recovers the task
    (`worker::a_finalizer_blocked_by_a_table_lock_ends_within_its_lease`).
  - A finalizer that gets no connection before its lease ends sends no SQL,
    even when the database's lease would still accept it
    (`worker::a_finish_after_its_deadline_issues_no_sql`).

### 84. Reaping has its own loop; retention cannot hold it

- **Finding:** the review's finding 2 says `maintenance_pass` awaits the
  retention deletes on the same task and connection as the reap, so an
  `ACCESS EXCLUSIVE` lock on `queue_outbox` suspends lease recovery.
- **Source:** the whole-repository review 10, finding 2
  (docs/reviews/whole-repo-review-10.md).
- **Decision:**
  - `maintain` and `maintenance_pass` become two spawned loops, each on its
    own connection and each racing `cancel`. `reap_loop` reaps every
    `reaper_interval` until a batch runs short. `retention_loop` runs `cleanup`
    batches every `reaper_interval` until no status or outbox batch is full.
    Each reap batch and each `cleanup` call runs in
    `bounded(conn, stall_timeout, …)` (entry 88).
  - `reap_loop` publishes each pass's result on a `watch::channel<Option<String>>`.
    A failed pass sets the error, and only a successful pass sends `None`. The
    run loop merges it with the others: the error given to `report` is claim,
    else materializer, else reap, and each failed reap pass counts once. While
    it is set, health is `Degraded` and `last_error` carries it, whatever the
    claims do. A reap pass reports as soon as it ends, as a materializer run
    does.
  - A cleanup failure (the pass's acquire included) is logged and counted in
    `pg_task_scheduler_cleanup_failures_total`. It does not change health:
    retention lag does not threaten recovery.
  - `keep_registered`'s periodic refresh runs `upsert_worker` and
    `prune_workers` each inside `bounded(conn, stall_timeout, …)`. The
    shutdown `stopping` write and `remove_worker` keep their
    `REGISTRY_SHUTDOWN_TIMEOUT` cut-off.
  - One more background connection: sizing becomes "+6, or +7 with `cron`", and
    the example 16 + 6 = 22 (23 with `cron`). `.config/nextest.toml` drops
    from 16 to 14 test threads, so 14 × 7 stays under the dev database's 100
    connections.
- **Why:** a reap that shares a task with a delete waits for whatever the
  delete waits for, so the loop that recovers leases must not run behind a
  loop that touches other tables. The old design ran the reap first in each
  round, which only helped between rounds. A reap failure now degrades health
  because a worker that cannot recover leases is not healthy, whatever its
  claims do.
- **Expected behaviour:**
  - While another connection holds `ACCESS EXCLUSIVE` on `queue_outbox`, an
    expired lease is still reaped within the reaper interval plus a margin
    (`worker::an_expired_lease_is_reaped_while_the_outbox_is_locked`).
  - A failing reap keeps health `Degraded`, naming the failure, while claims
    succeed; the next successful reap returns health to `Healthy`
    (`worker::a_failing_reap_keeps_health_degraded_until_a_reap_succeeds`).
  - A retention backlog does not starve the reaper
    (`worker::cleanup_backlog_does_not_starve_reaper`, now with its own loop).
- **Changed by entry 150:** the tests run 8 at a time.

### 85. A bulk action is a rolling sweep below the highest visible id

- **Finding:** the review's finding 3 says `max_task_id` is an allocation bound,
  not a snapshot: a producer can allocate a lower id without committing, another
  can commit a higher id, and the first task can then enter a later batch even
  though it was invisible when the action started. The old rustdoc promised that
  only tasks that existed at the start were touched.
- **Source:** the whole-repository review 10, finding 3
  (docs/reviews/whole-repo-review-10.md); rolling sweep chosen by the user.
- **Decision:** `start_bulk` records `max_task_id`: the highest task id visible
  to its statement. Each batch, on the first run or a Continue, re-evaluates
  visibility and eligibility. It changes tasks with `id <= max_task_id` that it
  can see and that match the filter when it runs, each at most once per action.
  So a task with an earlier id whose producer commits after the start can enter
  a later batch. So can a task that starts matching after the start, such as one
  that dies during a bulk replay. A bulk action authorizes "matching tasks up to
  this id, as the sweep reaches them", not "the tasks eligible when I confirmed".
  That would need the target ids stored at confirmation, which this crate does
  not do. The start and resume rustdoc, README and Admin UI guide carry this
  contract; the old snapshot wording goes.
- **Why:** the highest visible id bounds allocation, while each batch has a new
  statement snapshot. Storing every eligible id at confirmation would make the
  start an unbudgeted insert of the whole candidate set, which the batches exist
  to avoid.
- **Expected behaviour:**
  - Producer A allocates task id 1 in an open transaction, B commits id 2, and
    the action records `max_task_id = 2`; after A commits, the same action
    cancels both tasks (`bulk::a_bulk_sweep_changes_a_task_committed_after_it_started`).
  - Tasks allocated after the start have ids above its bound and are not changed
    (`bulk::cancel_matching_ignores_tasks_enqueued_after_it_started`).
  - Each action still changes a task at most once
    (`bulk::a_replayed_task_that_fails_again_is_not_replayed_by_the_same_action`).

### 86. Bulk actions start, then run

- **Finding:** the review's finding 4 says a batch error discarded the action id,
  so the admin showed a generic error and retrying the original form started a
  new action. Earlier committed batches could then be repeated under a new audit
  identity, and an outer caller transaction made the effect boundary
  caller-dependent.
- **Source:** the whole-repository review 10, finding 4
  (docs/reviews/whole-repo-review-10.md).
- **Decision:**
  - `store::start_bulk(conn, action, filter, operator, reason)` writes the audit
    row with `max_task_id` and returns its id without running a batch.
    `store::resume_bulk(conn, action_id, budget)` runs the batches and returns
    `None` when no bulk action has that id. `cancel_matching` and
    `replay_matching` go. `BulkOutcome` keeps only this call's exact `affected`
    count and `stopped`; the caller already has the id.
  - Both calls require autocommit and return `SchedulerError::Config` when
    `AnsiTransactionManager::transaction_depth()` reports an open transaction.
    The check sees only diesel-async-opened transactions (`conn.transaction`,
    `begin_test_transaction`); a raw `BEGIN` is undetected and forbidden by the
    rustdoc. Every successful batch commits independently, leaving the id valid
    after a later error.
  - The admin starts, then resumes with `BULK_BUDGET`. A start error keeps the
    existing `db_fail` response. A run error renders `bulk_result.html` with the
    same status mapping, the failure text, the new action id and "Batches before
    the failure stay applied. Continue resumes this action." above Continue.
    The plan specified a CSRF token field on this Continue form. The implementation
    instead relies on the existing header-based CSRF guard in `admin/src/csrf.rs`
    and `admin/src/lib.rs`: it checks `Sec-Fetch-Site`, falling back to `Origin`.
    This is the same mechanism and hidden `action_id`-plus-button form shape as
    the successful-result Continue form. Keeping that one guard avoids a second
    CSRF mechanism, and adding an unvalidated token field would add no protection.
- **Why:** the durable handle exists before any batch can fail. Separate start
  and run calls preserve it without a failed-outcome type, and independent batch
  commits make Continue resume one audited action instead of manufacturing a new
  one.
- **Expected behaviour:**
  - With a strict session `lock_timeout` and `queue_admin_action_tasks` locked,
    resume fails; after the lock goes, the same id finishes and the audit still
    has one row (`bulk::a_failed_resume_keeps_the_action_resumable`).
  - When 501 tasks make a 500-row first batch commit before the second batch is
    rejected, the first batch stays applied and the second batch is unchanged.
    Removing the failure and resuming the same id changes only the remaining
    task, leaving one action and 501 distinct membership rows
    (`bulk::batches_before_a_failure_stay_applied_and_resume_does_not_repeat_them`).
  - Both calls inside `conn.transaction` return `Config`
    (`bulk::bulk_calls_refuse_a_caller_transaction`).
  - A failed admin run shows the failure and a Continue form with the same
    hidden `action_id`-plus-button shape as the successful-result Continue form;
    that form passes the existing Origin CSRF guard and finishes the same single
    action (`actions::a_failed_bulk_run_offers_continue`).
  - Continue still uses one audit row
    (`bulk::resume_bulk_continues_the_same_action`,
    `actions::continue_resumes_the_same_action`).
  - The replay batch still uses the failed-name index through the ported
    start/resume flow (`performance::replay_matching_uses_failed_name_index`).

### 87. Every job has exactly one cursor

- **Finding:** the review's finding 5 says the cursor foreign key permits a job
  with no cursor, making projections omit it and `reschedule` silently update
  zero rows.
- **Source:** the whole-repository review 10, finding 5
  (docs/reviews/whole-repo-review-10.md).
- **Decision:**
  - Migration 0002 adds the `NOT DEFERRABLE` reverse foreign key
    `scheduler_jobs_cursor_fk` from `scheduler_jobs.id` to
    `scheduler_job_cursors.job_id`. Writers insert the job and cursor in one
    statement, so the checks run after both rows exist. Deleting a job still
    cascades to its cursor.
  - `reschedule` returns `SchedulerError::Invariant` with "reschedule did not
    update exactly one cursor" unless its cursor update changes exactly one row.
- **Why:** total participation makes the inner joins and cursor writes agree
  with the schedule model: every job has one cursor, and every cursor has one
  job. Immediate keys reject an invalid state at the statement that would create
  it.
- **Expected behaviour:**
  - Inserting a job without its cursor is a foreign-key violation
    (`jobs::a_job_without_a_cursor_is_rejected`).
  - Deleting a cursor while leaving its job is a foreign-key violation
    (`jobs::deleting_a_cursor_alone_is_rejected`).
  - Deleting a job still deletes its cursor
    (`jobs::deleting_a_job_deletes_its_cursor`).

### 88. Every runtime wait is bounded; a stall is a failure

- **Finding:** the review's finding 6 says a stalled claim keeps advertising its
  last success, because health changes only when a claim cycle returns and
  `SchedulerPool::acquire`, the claim and the listener's readiness wait are all
  unbounded. This entry is started by the pool and helper part; later tasks add
  the claim, lease-owned work, reap and retention.
- **Source:** the whole-repository review 10, finding 6
  (docs/reviews/whole-repo-review-10.md).
- **Decision:**
  - A new builder setting, `stall_timeout` (default 30 s, at least 1 µs, at
    most 5 years), is the longest one background database wait may take before
    it counts as failed: a pool acquire, or a lock wait, statement or idle gap
    in one of the runtime's transactions.
  - Every runtime pool acquire goes through one `acquire(pool, stall_timeout)`
    that returns `SchedulerError::Pool` ("timed out waiting for a connection")
    on expiry. A cancelled acquire holds nothing.
  - One crate-internal module, `store::bounds`, holds `SET_TIMEOUTS` (now also
    `idle_in_transaction_session_timeout`, each kept at a stricter non-zero
    current value), `timeout_budget`, `set_timeouts` and `bounded`, which opens
    a transaction and runs `set_timeouts` first. The materializer's hard-coded
    30 s bounds become `stall_timeout` through it, and the public
    `materialize_due_jobs` is `materialize_due_jobs_within` with 30 s.
  - The claim cycle runs `store::claim` and `store::next_due_in` each inside
    `bounded(conn, stall_timeout, …)`; dispatching stays outside it. The run
    loop's wait for the listener is `await_listening(subscribed,
    max_poll_interval)`, so a receiver stuck on a stalled connection delays
    the first claim by at most one poll interval. The loop's races against
    `cancel` are unchanged. `bounded` takes an async closure; its `Send`
    bound is a local copy of diesel-async's unexported `AsyncFunc` helper,
    `SendAsyncFn`.
- **Round-trip cost:** code-derived, not measured: three additional round
  trips per successfully bounded statement (`BEGIN`, the timeout-setting
  statement, `COMMIT`); the claim cycle pays this again when it runs
  `next_due_in`. The claim plan and its SQL are unchanged
  (`claim_loop` and `performance` run as before).
- **Why:** a bound on every wait turns a stall into a failure that health can
  report. No operation has a whole-operation deadline: a bound applies to each
  wait.
- **A dropped transaction is not reused.** Shutdown drops transaction futures,
  so the contract assumes a connection whose transaction future was dropped
  never returns to its pool inside that transaction. For deadpool the test
  below found the pool handed out a different backend, so it discarded the
  connection, and the same test covers bb8. An earlier version of this entry
  assumed, untested, that mobc's recycling did the same. It does not, and its
  adapter is gone. **Changed by entry 134.**
- **Expected behaviour:**
  - `stall_timeout` of zero is rejected by `build()`, and one over 5 years is
    too (`runtime::builder::tests::build_rejects_zero_stall_timeout` and
    `runtime::builder::tests::build_rejects_durations_over_5_years`, unit tests
    in `src/runtime/builder.rs`).
  - With every pool connection held elsewhere, health reaches `Degraded` within
    `stall_timeout` plus a margin, with "timed out waiting for a connection"
    (`worker::an_exhausted_pool_reports_degraded_within_stall_timeout`).
  - A claim blocked by a table lock fails at `stall_timeout`, so health reaches
    `Degraded` naming the lock or statement timeout and recovers once the lock
    goes (`worker::a_locked_task_table_degrades_health_and_claims_nothing`).
  - A host's stricter session `lock_timeout` still applies to the claim
    (`worker::a_claim_keeps_a_stricter_host_lock_timeout`).
  - The listener wait ends at its cap
    (`runtime::worker::tests::readiness_wait_ends_at_its_cap`, a unit test in
    `src/runtime/worker.rs`; it needs tokio's `test-util` as a dev feature).
  - A connection whose transaction future was dropped is not reused inside that
    transaction (`transitions::a_dropped_transaction_is_not_reused`, and
    `transitions::a_dropped_transaction_is_not_reused_by_bb8`).
  - The materializer still sets its bounds inside its transaction
    (`materialize::materializer_transaction_ends_itself_when_left_idle`).

### 89. The schema is in 6NF; the remaining groups are explicit exceptions

- **Finding:** the review's finding 7 says physical groupings retain independent
  facts for access cost beyond the requested 6NF exceptions. In particular, a
  task's immutable payload and independently changing last error do not belong
  with its mutable state, and outbox publication is independent of the command.
- **Source:** the whole-repository review 10, finding 7
  (docs/reviews/whole-repo-review-10.md); the stricter 6NF rule and the claim
  access-path exception are user decisions.
- **Decision:**
  - A relation holds a key and one fact. Only a CHECK whose writers establish
    all its columns in one statement, a guard read under one row lock, or a
    candidate key justifies grouping facts without a recorded exception. Every
    other grouping is listed with its reason in
    [Normal Form](SchedulerDesign.md#normal-form).
  - **Task payload (this entry's first part):** `queue_task_payloads
    (task_id, payload)` holds exactly one immutable payload per task.
    `queue_tasks_payload_fk` is a `NOT DEFERRABLE` reverse foreign key, so a
    bare task insert or a payload-only delete is invalid. Enqueue and the
    materializer insert both rows in one statement; an idempotent conflict
    inserts neither. Retention cascades from the task to its payload.
  - Enqueue's read-back, the claim and task inspection join the payload by its
    primary key. The materializer still copies `job_args` in SQL, including
    JSONB that serde cannot decode. Each task insert writes a second row and
    primary-key entry, and each claimed task costs one primary-key probe;
    claims, heartbeats and transitions write narrower task tuples.
  - **Task error:** the optional `queue_task_errors (task_id, last_error)` row
    exists exactly when the task has a last error. Retry, permanent fail and reap
    upsert it in their transition statement, and single and bulk replay delete
    it. Inspection and browse rows left-join it. Replay and browse filters use
    `NOT EXISTS` for `Missing` and an `EXISTS` primary-key probe with the text
    comparison for `Exact`; `Any` has no probe. Dead groups left-join and group
    by the raw error, so no row and `''` remain distinct. Each retry, fail and
    reap writes or replaces the row and its primary-key entry; retention
    cascades to it as to the payload.
  - **Outbox:** `queue_outbox` is now only the immutable command and its
    `created_at`; `published_at` and both partial indexes go. The optional
    `queue_outbox_pending (outbox_id)` row exists exactly while a relay owes the
    command delivery. Completion inserts it from the same `outbox_insert` CTE.
    The relay polls the pending primary key joined to the command and publishes
    by deleting pending ids. A rejected example command has its rejection and
    pending deletion committed together; the panel's published state is neither
    pending nor rejected. Retention uses `queue_outbox_created_idx (created_at,
    id)` and deletes only old rows without a pending row, so published rows are
    kept this long after creation and pending rows survive indefinitely. Stats
    count and age only the pending join.
  - The claim's index and predicate columns stay in `queue_tasks` as the user's
    explicit access-path exception.
  - **Worker registry:** `queue_workers` keeps only `worker_id`, `started_at`,
    `last_seen_at` and `lost_after`, with the writer-established
    `last_seen_at < lost_after` CHECK. `queue_worker_statuses` holds exactly one
    status per worker; its `NOT DEFERRABLE` reverse key rejects a worker without
    one. Optional labels, errors and per-queue finishes live in
    `queue_worker_labels`, `queue_worker_errors` and
    `queue_worker_queue_finishes`. `upsert_worker` remains one transaction whose
    first statement writes worker and status through a CTE, then synchronizes
    every optional row, deleting any whose value is no longer reported.
    `workers()` remains one statement and joins those relations. Pruning and
    removal cascade to every registry relation.
- **Why:** independent facts change and are read independently. Making the
  payload relation mandatory preserves the task model while narrowing every
  mutable task-row update; the added writes and primary-key probes are explicit
  costs. Separating the error also keeps it out of task updates that leave it
  unchanged. A pending relation records the remaining relay work directly,
  without claiming to know when an external broker accepted a command.
- **Expected behaviour:**
  - Inserting a task without its payload is a foreign-key violation
    (`schema_checks::a_task_without_a_payload_is_rejected`), as is deleting only
    the payload (`schema_checks::deleting_a_payload_alone_is_rejected`).
  - Re-enqueueing a key with different arguments is `IdempotencyConflict` and
    leaves one payload row (`enqueue::a_conflicting_reenqueue_writes_no_payload`).
  - Retention deletes an expired task's payload and error too
    (`maintenance::retention_deletes_a_tasks_payload`).
  - The claim still uses `queue_tasks_claim_idx` and reads the payload through
    `queue_task_payloads_pkey` (`performance::claim_uses_claim_index`).
  - Retry writes and then replaces one error row
    (`transitions::retry_writes_the_error_row`,
    `transitions::a_second_retry_replaces_the_error_row`), and reap records
    `worker lease expired` (`maintenance::reap_writes_the_lease_expired_error_row`).
  - Bulk replay deletes the error (`bulk::replay_deletes_the_error_row`); its
    exact-error probe still uses `queue_task_errors_pkey` beside
    `queue_tasks_failed_name_idx`
    (`performance::replay_matching_uses_failed_name_index`). Missing, empty and
    exact errors stay distinct (`bulk::error_filters_select_only_their_own_group`,
    `browse::failed_page_filters_missing_and_empty_apart`,
    `overview::null_and_empty_errors_are_separate_groups`).
  - Completion marks its new outbox command pending
    (`transitions::completion_marks_its_outbox_row_pending`).
  - With a 1 µs outbox retention, an older pending row survives cleanup while a
    non-pending row is deleted (`maintenance::cleanup_keeps_an_old_pending_outbox_row`).
  - The relay poll reads `queue_outbox_pending_pkey` on a realistic, ANALYZEd
    dataset (`performance::relay_poll_reads_the_pending_key`), and the example
    uses the exact pending poll/delete contract
    (`outbox::tests::relay_uses_the_pending_relation_contract`).
  - JSONB that serde cannot parse is still copied from a schedule to its task
    (`materialize::job_args_that_serde_cannot_parse_are_copied_into_the_task`).
  - Inserting a worker without its status is a foreign-key violation
    (`registry::a_worker_without_a_status_is_rejected`), as is deleting only the
    status (`registry::deleting_a_status_alone_is_rejected`).
  - Pruning a worker removes its status, label, error, queue and finish rows
    (`registry::pruning_a_worker_removes_its_rows`). An upsert that stops
    reporting a label, error or finish deletes that row
    (`registry::upsert_clears_label_and_error_rows`).
  - Every new registry identifier column has its CHECK
    (`identifier_checks::identifier_constraints_cover_every_identifier_column`),
    and the admin pages still render the joined observations
    (`pages::overview_shows_registered_worker_and_healthy_queue`,
    `pages::task_data_is_escaped`).
- **Changed by entry 119:** the Normal Form table's "`queue_outbox` command
  columns" row is removed. `queue_outbox` holds `task_id`, `command_key` and
  `created_at`; the topic and payload are relations of their own
  ([entry 119](#119-the-outboxs-topic-and-payload-are-relations-of-their-own)).

### 90. A single action names its task; membership proves bulk

- **Finding:** the review's finding 8 says a schema-valid single-task action
  could have zero or multiple membership rows, making recent-action target
  projection fail after a partial direct-SQL import.
- **Source:** the whole-repository review 10, finding 8
  (docs/reviews/whole-repo-review-10.md); the representation is a call.
- **Decision:**
  - `queue_admin_actions` gains nullable `task_id` and stored generated `bulk`,
    defined as `max_task_id IS NOT NULL`. `UNIQUE (id, action, bulk)` replaces
    `UNIQUE (id, action)`. The shape CHECK requires `task_id` on a single replay
    or cancel and forbids it on a bulk replay or cancel and on pause or resume.
    The partial `queue_admin_actions_task_idx` indexes non-NULL task ids.
  - `queue_admin_action_tasks` gains `bulk BOOLEAN NOT NULL DEFAULT true CHECK
    (bulk)`. Its foreign key is `(action_id, action, bulk)` referencing
    `queue_admin_actions (id, action, bulk)`, so membership can name only a bulk
    action. There is still no task foreign key: the audit outlives retention.
  - Single `CANCEL` and `queue::REPLAY` write `task_id` in their audit inserts
    and no longer write membership. Bulk batches keep inserting membership with
    `bulk` defaulted to true. A single target reads `a.task_id` and has
    `affected = 1`; `task_actions` is the `UNION ALL` of direct single actions
    and bulk memberships, newest first.
- **Why:** the database now proves a single action has exactly one target and
  reserves unrestricted membership cardinality for bulk actions. Every valid
  imported action shape can be projected without a scalar membership subquery.
- **Expected behaviour:**
  - A single replay or cancel without `task_id`, or a bulk, pause or resume
    action with one, violates `queue_admin_actions_shape`
    (`schema_checks::a_single_action_requires_its_task`).
  - Membership naming a single replay or cancel is a foreign-key violation
    (`schema_checks::membership_of_a_single_action_is_rejected`).
  - The task page lists one single and one bulk action for the same task, newest
    first, with the single action's `affected = 1`
    (`admin_audit::the_task_page_lists_single_and_bulk_actions`).
  - Recent actions read direct-SQL imports of single replay and cancel, bulk
    replay and cancel, and pause and resume
    (`admin_audit::recent_actions_read_every_valid_imported_shape`).

### 91. One attempt-close type at both boundaries

- **Finding:** the review's finding 9 says `AttemptState::Closed` exposed every
  combination of an `AttemptOutcome` and an optional diagnostic. Rust therefore
  accepted shapes such as `done` with an error that PostgreSQL rejected, and the
  transition writer accepted an outcome and diagnostic independently.
- **Source:** the whole-repository review 10, finding 9
  (docs/reviews/whole-repo-review-10.md); the representation is a call.
- **Decision:**
  - `AttemptState::Closed` carries an `AttemptClose`: fieldless `Done` or
    `Released`, or `Failed` with a `FailureOutcome` (`Retry`, `Dead`,
    `LeaseExpired` or `Cancelled`) and its mandatory error string.
    `AttemptOutcome` remains the crate-private storage vocabulary.
  - `AttemptState::from_columns` decodes the stored columns into that one close
    type and returns `Invariant` for a done or released close with an error and
    for a failure close without one. `close_attempt` accepts `&AttemptClose`,
    and transitions build failures from their NUL-escaped `Diagnostic` text.
  - `queue_task_attempts_error_on_failure` requires an error exactly for the
    four failure outcomes, including `cancelled`:
    `(error IS NOT NULL) = coalesce(outcome IN ('retry', 'dead',
    'lease_expired', 'cancelled'), false)`.
- **Why:** the public read model and private write boundary now make an illegal
  outcome/diagnostic pair unrepresentable, while the database rejects the same
  shapes after a direct-SQL import.
- **Expected behaviour:**
  - Decoding a done close with an error is an `Invariant`
    (`models.rs::a_done_close_with_an_error_is_an_invariant`).
  - Decoding any failure close without an error is an `Invariant`
    (`models.rs::a_failure_close_without_an_error_is_an_invariant`).
  - A retry or cancelled attempt with a NULL error violates
    `queue_task_attempts_error_on_failure`
    (`schema_checks::a_failure_close_needs_an_error`).

### 92. Leases come only from claims; interruption carries no cause

- **Finding:** the review's finding 10 says public `TaskLease` fields let a caller
  pair a real ownership token with an unrelated attempt number, while
  `TaskError::interrupted` invented a cause and could persist that fabricated
  message when a handler returned it outside shutdown.
- **Source:** the whole-repository review 10, finding 10
  (docs/reviews/whole-repo-review-10.md); the representations are a call.
- **Decision:**
  - `TaskLease`'s fields are private, with `task_id()`, `worker_id()`,
    `lock_token()` and `attempt_no()` accessors. Only `claim` builds one in
    production. The hidden `from_parts` constructor is test-only and not API;
    the wrong-worker test uses it, while stale-lease fixtures release and
    reclaim real claims.
  - `TaskError` privately sums `Retry(cause)`, `Permanent(cause)` and
    cause-free `Interrupted`. `cause()` returns an optional cause, and the
    interrupted display is `interrupted`.
  - `finish` distinguishes success, interrupted during shutdown (release),
    interrupted outside shutdown (retry), retry and permanent failure. The
    outside-shutdown retry warns and stores the crate's diagnostic
    "handler returned TaskError::interrupted outside shutdown", not a fabricated
    handler cause.
  - The proposed `Enqueued` sum stays skipped: insertion is documented as
    creating a queued task, and no caller needs the stronger type yet.
- **Why:** a claim is the runtime's evidence of ownership and carries the
  authoritative attempt number. Interruption has no underlying error to expose,
  so its representation and diagnostics must not invent one.
- **Expected behaviour:**
  - Interruption has no cause and displays `interrupted`
    (`error.rs::interrupted_has_no_cause`, `error.rs::task_error_interrupted`).
  - An interrupted handler outside shutdown is requeued as a counted retry with
    the crate's exact diagnostic
    (`worker::an_interrupted_handler_outside_shutdown_is_retried_with_the_crates_message`).
  - A stale lease cannot complete or release after a reclaim, and a wrong worker
    cannot complete (`transitions::stale_token_cannot_complete_after_reclaim`,
    `transitions::release_with_stale_or_expired_lease_is_lost_ownership`,
    `transitions::wrong_worker_cannot_complete`).
  - Completion recovery accepts the current lease and rejects a stale one
    (`transitions::completed_by_detects_own_completion`).
- **Changed by entry 120:** the `Enqueued` sum is adopted
  ([entry 120](#120-enqueued-is-a-sum)).

### 93. Transition results are typed; vocabularies match the CHECKs

- **Finding:** the review's finding 11 says retry and reap decode strings into the
  full task-status enum despite returning only two states, while SQL and Rust
  independently repeat their storage vocabularies. It also questions the hidden
  query constants exposed for plan tests.
- **Source:** the whole-repository review 10, finding 11
  (docs/reviews/whole-repo-review-10.md); the design is a call.
- **Decision:**
  - `RETRY` and `REAP` project `status = 'dead'` as a boolean. Their decoders
    build `RetryOutcome` and `ReapSummary` directly, without invariant branches
    for states the queries cannot return.
  - `text_enum!` emits each type's stored strings as a hidden `STORED` constant;
    `ErrorFilter` has the same constant for its three modes. The integration check
    reaches the attempt-outcome vocabulary through a hidden `OUTCOME_STORED`
    constant on `AttemptClose`; `AttemptOutcome` stays crate-private as entry 91
    requires. Hidden items are explicitly outside the public API and carry no
    semver promise.
  - **Diesel schema generation:** skipped. The integration suite runs every
    Diesel query against the migrated schema.
  - **Moving the plan tests:** skipped. `#[doc(hidden)]` is Rust's marker for
    items outside the public API, and the crate docs now state that policy.
- **Why:** SQL types the two-way transition result at its boundary, and an exact
  set comparison against each migrated CHECK detects a missing or extra value
  in either SQL or Rust without adding a generation step.
- **Expected behaviour:**
  - Retry still returns a database-time due instant while attempts remain and
    `Dead` once exhausted
    (`transitions::retry_requeues_with_db_time_delay_then_dies`).
  - Reaping still distinguishes requeued and exhausted tasks
    (`maintenance::reaper_requeues_with_crash_retry_delay`,
    `maintenance::reaper_kills_exhausted_task`).
  - Every vocabulary CHECK and its Rust `STORED` set agree in both directions
    (`schema_checks::every_vocabulary_check_matches_its_enum`).

### 94. Admin identities and hashes are validated before use

- **Finding:** the review's finding 12 says a parseable argon2id PHC string can
  still have an unsupported version, parameters, salt or digest, so every login
  fails only after router construction. It also says a whitespace-only trusted
  header can authenticate an operator whose audit write then fails its CHECK.
- **Source:** the whole-repository review 10, finding 12
  (docs/reviews/whole-repo-review-10.md); the design is a call.
- **Decision:**
  - `Operator`'s field is private. `Operator::new` returns `None` for an empty
    or Unicode-whitespace-only name, and `as_str` reads a validated name. Basic
    auth, the trusted-header layer and embedding hosts all use the constructor.
  - Migration 0001's `queue_is_nonblank` uses exactly the Unicode `White_Space`
    class spelled out by `queue_is_identifier`. The audit CHECK requires it for
    both operator and reason, replacing the locale-dependent `[:space:]` test.
  - `with_basic_auth` verifies an empty password against every configured hash
    at startup. Success or a password mismatch accepts the hash; any other
    error is `AuthConfigError::InvalidHash`. The original parsed PHC string is
    retained. This costs one Argon2 computation per user at startup.
- **Why:** Invalid identities fail before authentication or an audit write, and
  unsupported hashes fail at configuration load. Rust and PostgreSQL use the
  same nonblank rule, independent of the database locale.
- **Expected behaviour:**
  - A non-breaking-space-only operator is rejected
    (`lib::tests::operator_rejects_unicode_whitespace`), and a whitespace-only
    trusted header answers 401
    (`auth::a_whitespace_trusted_header_is_unauthorized`).
  - An argon2id PHC string tagged `v=99` fails router construction with
    `AuthConfigError::InvalidHash`
    (`auth::an_unsupported_argon2_version_fails_at_load`).
  - An argon2id PHC string whose salt or output is absent fails router
    construction with `AuthConfigError::InvalidHash`
    (`auth::an_incomplete_argon2_hash_fails_at_load`,
    `auth::a_hash_missing_only_its_output_fails_at_load`); a correctly formed
    hash still loads (`auth::a_valid_hash_still_loads`).
  - A non-breaking-space-only audit reason violates
    `queue_admin_actions_text_present`
    (`schema_checks::a_nbsp_only_reason_is_rejected`).

### 95. The example's order amount is positive at every boundary

- **Finding:** the review's finding 13 says `OrderArgs` and `demo_orders` accept
  non-positive amounts even though the web producer generates only positive
  values. It also notes that the quickstart does not surface the password's URL
  alphabet restriction.
- **Source:** the whole-repository review 10, finding 13
  (docs/reviews/whole-repo-review-10.md); the design is a call.
- **Decision:**
  - `AmountCents` rejects zero and negative values through `TryFrom<i32>` and
    serde. `OrderArgs` and `OrderPlaced` use it, and the web producer constructs
    it before enqueueing.
  - `demo_orders.amount_cents` has `CHECK (amount_cents > 0)`.
  - The quickstart and sample environment restrict the password to letters,
    digits, `-`, `.`, `_` and `~`, because it is interpolated into a URL.
- **Why:** the amount invariant holds at the producer, task and event payloads,
  and database boundary. The password restriction is visible before setup.
- **Expected behaviour:**
  - Zero and negative amounts fail task-argument deserialization
    (`example-app/src/tasks.rs::amount_cents_rejects_zero_and_negative`).
  - One cent is accepted and serializes back to the same payload
    (`example-app/src/tasks.rs::amount_cents_accepts_one`).
  - The SQL constraint rejects a non-positive amount even if a client bypasses
    the Rust types.
  - **Compose smoke test:** skipped. Only `docker compose -f
    example-app/compose.yml config -q` was run; no containers were started.

### 96. PostgreSQL 14 is the minimum; local development runs 18

- **Finding:** the review's finding 14 says PostgreSQL 13 is the tested floor
  but unsupported upstream (upstream supports 15 to 19), local development ran
  13 while CI ran 18, and CI did not build a fresh consumer of the packaged
  crate or check the README's installation instructions.
- **Source:** the whole-repository review 10, finding 14
  (docs/reviews/whole-repo-review-10.md).
- **Decision:**
  - The minimum is PostgreSQL 14, in the README, `Publishing.md` and
    `SchedulerDesign.md`, with an end-of-life note that 14 reached end of life
    upstream on 2026-11-12.
  - CI's `test` matrix is `['14', '18']`.
  - Local `compose.yml` uses `postgres:18` on a fresh volume,
    `postgres18-data`, mounted at `/var/lib/postgresql`. The old
    `postgres-data` volume is kept and unused.
  - The user chose minimum 14 and local 18.
  - CI's `consumer` job packages the core crate on Rust 1.88, unpacks it, and
    builds a consumer with no initial lockfile using exactly the README's
    Install dependencies and verbatim Enqueue and Worker samples. It applies
    packaged migrations `0001` and `0003` to a scratch schema on PostgreSQL 14
    and requires the consumer's task to reach `done`.
  - The README's Database Schema section has one copyable Diesel-host recipe.
    It uses `cargo metadata` to locate the packaged source, copies `0001` and
    `0003` (plus `0002` with `cron`) into ordered host migrations, and runs
    `diesel migration run` with the schema selected by `search_path`.
    `Publishing.md` makes this CI job the release smoke check.
- **Why:** 13 is no longer supported upstream. The example app and CI already
  target 18, so local development should match them. A fresh consumer catches
  missing packaged files, README dependency gaps and dependency resolutions
  that exceed the MSRV, which a locked workspace build cannot catch.
- **Expected behaviour:**
  - The local suite passes on PostgreSQL 18 (`docker compose up -d db`, then
    `just build::check`).
  - `docker compose exec db psql -U postgres -d pg_scheduler -Atc 'select
    version()'` prints PostgreSQL 18.
  - `.github/consumer/run.sh` builds the extracted README samples with a fresh
    lockfile and prints `task status: done`; CI runs the same harness on Rust
    1.88 with its PostgreSQL 14 service.
  - The README recipe applies through Diesel CLI under the URL's `search_path`,
    and the same consumer completes against that migrated scratch schema.

## Review 11: findings

### 97. Bulk replay rechecks eligibility after it locks

- **Finding:** the review's must-fix #1 says the bulk replay batch locked its
  candidates in one statement that also read the error filter and the
  membership anti-join from the same snapshot; a lock wait re-evaluates only
  the locked row's columns, not those subqueries, so a failure or a concurrent
  membership row committed while the batch waited did not stop the replay.
- **Source:** the whole-repository review 11
  (docs/reviews/whole-repo-review-11.md), must-fix #1.
- **Decision:** the batch is two statements in one `READ COMMITTED`
  transaction. The lock statement locks up to 500 candidates (`id <=
  max_task_id`, matching the filter, not yet changed by the action, `FOR
  UPDATE SKIP LOCKED`). The apply statement rechecks the status, the error
  filter and the membership under a fresh snapshot, then updates the task,
  inserts its membership row, deletes its error row and sends the notification
  in one statement. The rolling sweep below `max_task_id` is unchanged.
- **Why:** the replay decision must reflect the committed state at lock time,
  and the recheck costs one primary-key probe per batch.
- **Expected behaviour:** a `Missing` sweep does not replay a task whose error
  was committed before its lock, an `Exact` sweep does not replay a task whose
  error changed before its lock, and a task recorded in
  `queue_admin_action_tasks` concurrently is not replayed twice
  (`bulk::bulk_replay_missing_skips_task_that_acquired_error_before_lock`,
  `bulk::bulk_replay_exact_skips_task_whose_error_changed_before_lock`,
  `bulk::bulk_replay_rechecks_membership_after_lock`).

### 98. Replay transactions are bounded against abandoned locks

- **Finding:** the review's must-fix #2 says a single replay and every bulk
  replay batch ran in an unbounded transaction, so a dropped future left its
  row locks held until the connection was recycled.
- **Source:** the whole-repository review 11, must-fix #2; the 30 s default is
  decision D4 of the plan of 2026-11-26.
- **Decision:** `queue::replay`, when called top-level, and each bulk replay
  batch set `lock_timeout`, `statement_timeout` and
  `idle_in_transaction_session_timeout` to `REPLAY_TIMEOUT` (30 s) as the
  transaction's first statement, keeping a stricter non-zero host value. A
  nested `replay` leaves the caller's outer timeouts alone, and each batch
  still commits independently.
- **Why:** a transaction that is dropped must stop holding row locks; the
  server ends its idle session within the bound.
- **Expected behaviour:** dropping `queue::replay` mid-flight releases the
  task's lock within the bound
  (`admin_audit::dropped_replay_releases_task_lock_within_timeout`), dropping a
  `resume_bulk` mid-batch releases that batch's locks while the prior batches
  stay committed
  (`bulk::dropped_bulk_replay_releases_locks_and_keeps_prior_batches`), and
  stricter host timeouts are kept and do not leak after commit
  (`admin_audit::replay_keeps_stricter_host_timeouts_and_restores_session`).
- **Changed by entry 116:** `REPLAY_TIMEOUT` is renamed `ACTION_TIMEOUT`, and
  it also bounds the other top-level admin actions
  ([entry 116](#116-admin-reads-and-writes-are-bounded-keeping-a-stricter-host-value)).

### 99. The example relay polls only its own topic

- **Finding:** the review's must-fix #3 says the example outbox relay's `POLL`
  had lost its `orders` topic filter, so one relay would publish every
  topic's commands.
- **Source:** the whole-repository review 11, must-fix #3.
- **Decision:** `POLL` filters `o.topic = 'orders'`, and the contract test
  pins the filter in the SQL string.
- **Why:** the example publishes `OrderPlaced` commands only; commands of
  other topics must stay pending for a relay that handles them.
- **Expected behaviour:** an `orders` command publishes while a `billing`
  command stays in `queue_outbox_pending` and never reaches
  `outbox_rejected` (`example-app/src/outbox.rs::other_topic_commands_remain_pending`).
- **Changed by entry 119:** the topic is in `queue_outbox_topics`, so `POLL`
  filters `t.topic = 'orders'` on that join
  ([entry 119](#119-the-outboxs-topic-and-payload-are-relations-of-their-own)).

### 100. The documented admin role grants are complete, and a smoke test proves it

- **Finding:** the review's must-fix #4 says the `admin/README.md` recipe for
  the `pg_task_admin` role missed `SELECT` on the split registry and task
  relations and `DELETE` on `queue_task_errors`, so a role created exactly as
  documented could not read every page or replay.
- **Source:** the whole-repository review 11, must-fix #4.
- **Decision:** the recipe grants `SELECT` on every page relation the UI
  reads, including the six split relations the old recipe missed, `EXECUTE` on
  `queue_is_identifier(text)` and `queue_is_nonblank(text)`, `DELETE` on
  `queue_task_errors`, and the `cron` schedule grants. A smoke test creates a
  fresh non-superuser role with exactly the documented grants and drives every
  page and every action through the admin router; a read-only variant confirms
  that reads pass and mutations fail cleanly.
- **Why:** the documented recipe is the deployment contract; executing it
  under the real role is the only check that keeps it in sync with the
  queries.
- **Expected behaviour:** every documented page and action succeeds under the
  documented role
  (`role_grants::documented_admin_role_runs_all_pages_and_actions`), and the
  SELECT-only role reads pages but fails mutations cleanly
  (`role_grants::select_only_role_views_pages_and_cannot_mutate`).
- **Changed by entry 144:** the documented role is `task_admin`; PostgreSQL
  refuses a role name that starts with `pg_`.

### 101. A failed Continue keeps the failure page and the action

- **Finding:** the review's should-fix #5 says a Continue `POST /bulk` that
  failed again rendered the generic error page, dropping the durable
  `action_id` and the Continue button.
- **Source:** the whole-repository review 11, should-fix #5.
- **Decision:** the initial `POST /bulk` and the Continue share one failure
  renderer that answers with the bulk result page: the database status, the
  original `action_id` and the Continue form, never the generic error page.
- **Why:** the audit action is durable; a transient failure must be retriable
  on the same action, not an invitation to start another one.
- **Expected behaviour:** a second failure on Continue keeps the same
  `action_id` and the Continue button, and a retry after the failure clears
  completes the same single audit action
  (`actions::a_failed_continue_still_offers_continue`,
  `actions::a_failed_continue_lookup_still_offers_continue`).

### 102. Outbox cleanup has its own commit boundary and a bounded window

- **Finding:** the review's should-fix #6 says the runtime wrapped task
  retention and outbox cleanup in one transaction, so an outbox timeout rolled
  back the task deletes; and the cleanup statement scanned
  `queue_outbox_created_idx` before filtering out the pending rows, so an old
  pending backlog made it unbounded.
- **Source:** the whole-repository review 11, should-fix #6; the bounded-window
  cursor is decision D3 (Option A) of the plan of 2026-11-26.
- **Decision:** the retention pass runs the task deletes in their own bounded
  transactions until a batch comes back short, then runs the outbox cleanup in
  a separate bounded transaction. A failure there is logged and counted in
  `pg_task_scheduler_cleanup_failures_total` without rolling back the task
  deletes or stopping the pass. The outbox statement first limits a window of
  at most `batch_size` rows in `created_at, id` order, advanced by a cursor
  between passes, and deletes only the expired rows of the window without a
  pending row.
- **Why:** task retention is the path that must never be held back, and no
  cleanup statement may scan more rows than its batch, however long the
  pending backlog is.
- **Expected behaviour:** holding `queue_outbox` locked leaves expired
  `done`, `dead` and `cancelled` tasks deleted and committed
  (`worker::outbox_cleanup_failure_does_not_roll_back_task_deletes`); published
  rows behind an old pending backlog are deleted while the pending rows
  survive (`maintenance::cleanup_deletes_published_outbox_behind_old_pending_backlog`);
  and the plan is a `Limit` over `queue_outbox_created_idx`, never a scan of
  the backlog (`performance::outbox_cleanup_uses_bounded_index_scan`).

### 103. The CSRF guard takes the strict option

- **Finding:** the review's decision D1 says the `Origin` fallback accepted a
  scheme-mismatched `http(s)://{Host}` origin when `public_origin` was unset,
  and a request with neither `Sec-Fetch-Site` nor `Origin` passed.
- **Source:** the whole-repository review 11, decision D1, resolved in the
  plan of 2026-11-26 as Option A.
- **Decision:** the guard requires `Sec-Fetch-Site: same-origin` or `none` when
  the header is present (it takes precedence over `Origin`), else an `Origin`
  that equals `public_origin` exactly, else `403`. `public_origin` is the
  exact browser-facing origin required for `Origin`-only requests, regardless
  of proxy use, and is validated at configuration load. Browsers control both
  headers, so this is browser CSRF protection, not authentication; an
  authenticated non-browser client may send `Sec-Fetch-Site: none` or the
  exact `Origin` by design.
- **Why:** cross-scheme origins and stripped headers were the bypasses, and a
  headerless browser write must fail closed.
- **Expected behaviour:** a scheme-mismatched `Origin`, an unknown origin, and
  a headerless `POST` or `DELETE` are 403; `Sec-Fetch-Site: same-origin` or
  `none` passes even without `public_origin`; GET, HEAD and OPTIONS are never
  checked (`auth::csrf_requires_fetch_metadata_or_exact_public_origin`,
  `actions::cross_site_form_post_is_rejected`).

### 104. The breaking API changes ship at 0.1.0

- **Finding:** the review's decision D2 asked the release to finalize the
  pre-release API: ownership types that cannot be forged, operator names that
  cannot carry a NUL, and an error cause that is honest about interruption.
- **Source:** the whole-repository review 11, decision D2, resolved in the
  plan of 2026-11-26: both crates remain at 0.1.0 (unpublished), so the
  changes ship as the initial release.
- **Decision:** `TaskLease`'s fields are private with accessors, and
  `TaskLease::from_parts` is `pub(crate)`; `Operator::new` returns `None` for
  an empty, Unicode-whitespace-only or NUL-containing name;
  `TaskError::cause()` returns `Option`; `PoisonedClaim`'s fields are private
  with accessors; `TaskLease` and `PoisonedClaim` redact `lock_token` in
  `Debug`.
- **Why:** downstream code must not be able to forge a lease or mint an
  operator, and a `None` cause is the truth for an interrupted handler.
- **Expected behaviour:** `Operator::new` rejects a NUL name
  (`lib::operator_rejects_nul`), basic auth rejects a NUL username
  (`auth::with_basic_auth_rejects_a_nul_name`), and the wrong-worker fencing
  test now lives in the crate that owns `from_parts`
  (`transitions::wrong_worker_cannot_complete`).

### 105. The plan tests share the production SQL

- **Finding:** the review's open item says `tests/performance.rs` copied the
  production `CLAIM` SQL verbatim, and the replay plan test ran with
  `enable_seqscan = off`, so it proved nothing about default planner settings.
- **Source:** the whole-repository review 11, open item 2.
- **Decision:** `src/store/claim.rs` exports the production `CLAIM` as a
  `#[doc(hidden)]` constant, re-exported from `store`, and the plan tests use
  it. `replay_matching_uses_failed_name_index` exercises the production
  replay candidate SQL under normal planner settings, after `ANALYZE` of the
  tables it reads, on a production-shaped row distribution.
- **Why:** copied SQL drifts from production, and a plan pinned by
  `enable_seqscan = off` is not the plan a default database runs.
- **Expected behaviour:** the claim and replay plan tests pass with default
  planner settings on the CI matrix (PostgreSQL 14 and 18)
  (`performance::claim_uses_claim_index`,
  `performance::replay_matching_uses_failed_name_index`).

## Review 2026-11-30: findings

### 106. An outbox command belongs to the task row that emitted it

- **Finding:** the review's must-fix #1 says task retention could delete a
  completed task while its command survived, so a reused `task_key` met the old
  `(task_key, effect_name)` row: different content failed permanently, and equal
  content returned `AlreadyPresent` and emitted nothing. A `command_key` reused
  under another effect name was a raw unique violation, which the example
  retried. `AlreadyPresent` could never come from one task row, because `done`
  is terminal and replay skips it.
- **Source:** user (the task row identifies the effect); dropping
  `effect_name` and the `command_key` conflict target (the design review's R1
  and R2) are calls. The whole-repository review of 2026-11-30
  (docs/reviews/whole-repo-review-20261130-001.md), must-fix #1. It reverses
  entry 6's whole-command comparison and review 04's canonical JSONB compare
  (entry 43).
- **Decision:**
  - `queue_outbox` is `id`, `task_id` (unique, no foreign key: identity values
    never repeat), `command_key` (unique) and `created_at`. `task_key` and
    `effect_name` are gone; the topic and payload are entry 119's relations.
  - `COMPLETE_WITH_OUTBOX` inserts `(task_id, command_key)` from the completed
    row with `ON CONFLICT (command_key) DO NOTHING`, and the topic, payload and
    pending rows from its `RETURNING`. A completion that matched but inserted
    nothing is `SchedulerError::OutboxConflict { command_key }` (`outbox
    conflict: command key … already exists`) and rolls back. A `task_id`
    collision stays a raw unique violation.
  - `complete_with_outbox` returns `Result<(), SchedulerError>`, as `complete`
    does. `OutboxWrite`, `EffectName` and `OutboxCommand.effect_name` are
    removed; `OutboxCommand` is `{ command_key, topic, payload }`.
  - In a host transaction the call runs in a savepoint, so `OutboxConflict`
    rolls back only that savepoint. Its rustdoc, and the README beside both
    samples, say the caller must return the error out of the host transaction.
  - The README derives the key from what receivers deduplicate on: a stable
    queue-installation namespace plus the task id (the sample's `INSTALLATION`),
    or a domain identity (the example's `order-placed:{order_id}`, whose comment
    says a real deployment adds the namespace). The namespace changes whenever
    a restore or recreation can issue ids again.
  - Ruling: a completion whose `command_key` an uncommitted completion holds
    waits for it, then gets `OutboxConflict` once the first commits;
    `docs/Concurrency.md`'s race row adds that if the first rolls back, the
    second inserts.
- **Why:** a row completes once, so its command is unique by `task_id`, and a
  key reused after retention is a new effect. Reserving a key while its command
  lives would make every cleanup pass rescan blocked rows. With `task_id`
  unique, `(task_id, effect_name)` is a superkey, and nothing read the name.
- **Expected behaviour:**
  - A key reused after retention is a new row whose completion emits its own
    command (`transitions::reused_key_after_retention_emits_its_own_command`);
    with the old command key it is `OutboxConflict`, the task stays running and
    the old command stays pending
    (`transitions::reused_key_with_the_old_command_key_conflicts`).
  - A collision between unrelated tasks is `OutboxConflict`, not `Database`
    (`transitions::command_key_collision_across_tasks_fails`), and concurrent
    ones conflict after the first commits
    (`transitions::concurrent_completions_with_one_command_key_conflict_after_commit`).
  - A business write followed by a collision, with the error propagated,
    commits neither the write nor the completion, and the incumbent command is
    unchanged
    (`transitions::outbox_conflict_after_a_business_write_rolls_back_the_host_transaction`).
  - The `AlreadyPresent` and content-comparison tests are deleted.

### 107. The README's database-work sample checks what it changed

- **Finding:** the review's must-fix #2 says the README's shipping snippet
  ignored the rows its `UPDATE orders` changed, so a missing order could still
  complete the task, and the outbox snippet read `AlreadyPresent` as proof of a
  new effect.
- **Source:** call. The whole-repository review of 2026-11-30, must-fix #2; the
  consumer harness change is the design review's R2.
- **Decision:**
  - The shipping sample requires exactly one changed row. Its closure error,
    `ShipError`, holds `SchedulerError` and `MissingOrder`, and `MissingOrder`
    maps to `TaskError::permanent`.
  - The guarantee is "Atomic completion with database writes": the
    lease-guarded `done` transition and the handler's checked writes can share
    one transaction and commit together or not at all, once per task row.
    Replaying a dead or cancelled task, or reusing a key after retention, runs
    the handler again.
  - The outbox sample loses its `OutboxWrite` match (entry 106), and both
    samples return the transition's error out of the transaction.
  - Ruling: the README's Install block gained `serde_json = "1"`, which the
    outbox sample needs in a fresh consumer.
  - Ruling: `.github/consumer/extract.py` builds the "PostgreSQL-contained work"
    and "Transactional outbox" samples into `shipping.rs` and `outbox.rs`, and
    ignores heading-like lines inside code fences when it finds a section's end
    (a hidden `# ` doctest line would otherwise end it).
- **Why:** a sample is copied as written, so it must not mark an absent
  business effect as done, and the build gate must cover every sample the round
  changed (entry 74).
- **Expected behaviour:** the consumer check builds all four samples on Rust
  1.88 and prints `task status: done`.

### 108. Schedule definitions follow a deploy order

- **Finding:** the review's must-fix #3 says `ensure_job` replaces the
  definition on every conflict, so an old process restarting during a rolling
  deploy writes the old task name back.
- **Source:** call. The whole-repository review of 2026-11-30, must-fix #3; the
  rollout order is the design review's R3.
- **Decision:** documentation only, in the README's "Changing a task's
  arguments" and Recurring Schedules sections and the example's `web.rs`
  comment. `ensure_job` is last-writer-wins on the definition and keeps the
  cursor and the pause. A schedule's rollout deploys workers with both
  handlers, rolls out the new definition, applies it again once the last
  process that writes the old one has stopped, and retires the old handler
  only after old queued and replayable tasks are resolved. An occurrence takes
  the definition stored when the materializer locks its schedule. Startup
  reconciliation is safe when every running version registers the same
  definition.
- **Why:** it is a rollout problem; the rollout steps solve it without a
  revision column or new API.
- **Expected behaviour:** unchanged code; the README states the order and the
  cutover rule.

### 109. The timeout contract assumes a server that answers

- **Finding:** the review's must-fix #4 says the timeout promise stops at the
  server: a connection that never answers leaves a claim cycle pending and
  health at its last value.
- **Source:** call. The whole-repository review of 2026-11-30, must-fix #4; the
  stalled-backend limit is the design review's R4.
- **Decision:** documentation only, in the README's Timeout contract and
  Install list and in `docs/Concurrency.md`. Every bound holds while PostgreSQL
  answers. A silent server or network is bounded only by TCP, so the docs show
  a URL with `tcp_user_timeout=30&keepalives=1&keepalives_idle=30`
  (tokio-postgres reads `tcp_user_timeout` in seconds, on Linux only). No bound
  covers a stalled backend whose socket stays alive. Until the OS reports the
  connection dead, a claim cycle stays pending and health keeps its last value;
  a commit with no answer is ambiguous, and ownership and the reaper recover
  it. No client deadline is added (entry 88).
- **Why:** entry 88 chose PostgreSQL-enforced bounds, and cancelling a
  diesel-async future mid-transaction breaks the connection.
- **Expected behaviour:** a URL with those settings connects
  (`harness_smoke::connection_url_accepts_tcp_settings`).

### 110. Audit text is validated before use; isolation is stated where it applies

- **Finding:** the review's must-fix #5 says `operator` and `reason` travelled
  as `&str`, so a blank reason was `Ok(false)` with no matching row and a
  database error with one, and a NUL reason was a 500 in the admin. No rustdoc
  stated the READ COMMITTED requirement.
- **Source:** call. The whole-repository review of 2026-11-30, must-fix #5.
- **Decision:**
  - `OperatorName` and `ActionReason`, outside any feature gate, validate with
    `validate_audit_text`: non-empty, no NUL, and a character outside Unicode
    White_Space (`IdentifierError::Blank`); neither trimmed nor capped.
    `queue::replay`, `store::cancel`, `start_bulk`, `pause_queue`,
    `resume_queue` and the schedule actions (entry 122) take them.
  - The admin's `Operator` holds an `OperatorName` (`Operator::name()`). Forms
    and JSON trim the reason, then parse it: blank is 400 "A reason is
    required." (JSON: "a reason is required"), and NUL is 400 "A reason must
    not contain NUL characters.".
  - The rustdoc of `enqueue`, `replay`, `lock_owned`, `heartbeat`, `complete`,
    `complete_with_outbox`, `retry`, `fail_permanently`, `release`, `cancel`,
    `pause_queue`, `resume_queue`, the schedule actions, `jobs::create` and
    `jobs::ensure_job` says the call requires READ COMMITTED, and that a
    stronger level can give SQLSTATE 40001 instead, to be retried as a whole
    transaction. The README's Enqueue section shows a
    `build_transaction().read_committed()` host transaction. There is no
    runtime check.
  - Ruling: the isolation line is on `fail_permanently` (the plan named a
    `fail` that does not exist), and not on the doc-hidden `heartbeat_bounded`
    or `_within` variants.
  - Ruling: the blank-reason pause test can no longer reach the database with
    a blank, so it asserts the type's rejection and reaches the CHECK through
    raw SQL.
- **Why:** invalid text must fail before a connection is used, the same way
  whatever rows match. A per-call isolation check costs a round trip on every
  enqueue and transition.
- **Expected behaviour:** blank, whitespace-only and NUL text are rejected
  (`ids::identifier_tests::audit_text_needs_a_visible_character_and_no_nul`);
  a form and a JSON replay with a NUL or blank reason are 400, not 500
  (`actions::cancel_form_rejects_nul_and_blank_reasons_with_400`,
  `api::replay_route_reason_boundary`); the type and the CHECK both reject a
  blank reason (`pause::a_blank_reason_is_rejected_by_the_type_and_the_check`).

### 111. Bulk cancel locks, then rechecks

- **Finding:** the review's should-fix #6 says the bulk cancel batch kept the
  stale membership snapshot that entry 97 removed from replay, so a second
  Continue could cancel a task the first had cancelled and a replay had
  requeued, and its unique violation aborted the batch.
- **Source:** call. The whole-repository review of 2026-11-30, should-fix #6;
  the test's form is the design review's R8.
- **Decision:** each cancel batch copies replay's: a `READ COMMITTED`
  transaction bounded by `ACTION_TIMEOUT`, then `CANCEL_BATCH`, which locks up
  to the batch's candidates (`FOR UPDATE SKIP LOCKED`) and returns their ids,
  then `CANCEL_BATCH_APPLY`, which rechecks that each is queued or running and
  not yet in the action's membership, closes a running row's attempt, cancels
  the rows and records the membership. The batch ends short when the lock
  statement came back short. The README says each batch is one transaction.
  Ruling: `docs/SchedulerDesign.md`'s operations row and `docs/AdminUI.md`
  §5.11 also describe each bulk batch, cancel and replay, as one READ COMMITTED
  transaction: a lock statement, then a rechecking apply.
- **Why:** the recheck runs under a later snapshot, so a membership row
  committed while the batch waited stops the cancel.
- **Expected behaviour:** a membership row committed between the lock and the
  apply leaves the apply changing nothing, without a unique violation, and the
  task still queued (`bulk::bulk_cancel_rechecks_membership_after_lock`); the
  lock statement reads only live rows
  (`performance::bulk_cancel_batch_reads_only_live_rows`).

### 112. Only the crate writes the scheduler's tables

- **Finding:** the review's should-fix #7 says the DDL enforces each row's
  shape while the writer protocol keeps the lifecycle across rows, and no doc
  said which direct writes are supported.
- **Source:** call. The whole-repository review of 2026-11-30, should-fix #7.
- **Decision:** documentation only, in the README's Database Schema section and
  `docs/SchedulerDesign.md`. The crate's API is the only supported writer,
  except the documented relay statements (the outbox poll and the delete of
  pending rows). The crate's statements keep one open attempt per running task
  and a command's topic, payload and pending rows. Direct SQL may read, and
  must not insert or transition tasks, attempts or outbox rows. Producers in
  other languages are unsupported in 0.1.0. No import validation is added.
- **Why:** a Rust type cannot enforce a fact across independently writable
  relations, and live-state import is a non-goal.
- **Expected behaviour:** unchanged code; the README states the writer rule.

### 113. A schedule the materializer cannot run is rejected, not paused

- **Finding:** the review's should-fix #8 says a schedule the materializer could
  not run got an ordinary pause row, indistinguishable from an operator's
  pause, and one unparseable cron made `jobs::list` fail for every schedule
  and `reschedule(SetNextRunAt)` roll back.
- **Source:** user (a rejection relation); `StoredCron` and dropping
  `rejected_at` (the design review's R7) are calls. The whole-repository review
  of 2026-11-30, should-fix #8. It reverses entry 1's pause.
- **Decision:**
  - Migration 0002 adds `scheduler_job_rejections (job_id, diagnostic)`,
    cascading from the job, with a non-blank CHECK and no timestamp. It is a
    key and one fact.
  - The materializer's `SELECT_DUE` skips rejected jobs and `RECHECK` returns
    `rejected`. On a defect (a cron that does not parse or never occurs, a bad
    task name, queue or `max_attempts`) it inserts the rejection with the error
    text (`ON CONFLICT DO NOTHING`), logs `unschedulable job; rejecting it`,
    and leaves the cursor alone. The lock order is job, cursor, pause,
    rejection.
  - `Job.cron` is `StoredCron`: `Valid(CronExpression)` or `Invalid { text,
    error }`. `Job.lifecycle` is the operator's pause only, `Job.rejection` is
    the diagnostic, and `Job::materializes()` is `Active`, no rejection and a
    `Valid` cron. `list` and `get` return a job with an unparseable cron, and
    `reschedule(SetNextRunAt)` succeeds on it; `ResetFromNow` stays
    `CorruptJob`.
  - `ensure_job`'s update deletes the rejection and keeps any pause; `resume`
    does not clear a rejection. `/api/jobs` adds `cron_error`, `rejection` and
    `materializes`, and the admin grants add `SELECT ON
    scheduler_job_rejections`.
  - Ruling: the diagnostic is the materializer's error text (`cron parse error:
    …`), while `cron_error` is the bare parser message.
  - Ruling: under REPEATABLE READ a concurrently committed rejection can
    survive `ensure_job`'s repair silently; its rustdoc says so.
  - Ruling: `admin/tests/role_grants.rs` needed no change: its `GET /api/jobs`
    smoke already needs the new grant, because the list joins the relation.
- **Why:** a defect and an operator's pause are independent facts; a restart
  must not lose which is which, and one bad row must not hide the others.
- **Expected behaviour:**
  - A bad cron is rejected with no pause row and the cursor unchanged
    (`materialize::rejects_job_with_unparseable_cron`), and a later job still
    materializes
    (`materialize::unsatisfiable_cron_rejects_its_job_and_later_jobs_still_materialize`,
    `materialize::invalid_stored_queue_rejects_its_job_and_the_pass_continues`).
  - `list` and `get` return it as `Invalid`, and `SetNextRunAt` works
    (`jobs::get_and_list_return_a_job_with_an_unparseable_cron`,
    `jobs::reschedule_set_next_run_at_works_on_an_unparseable_cron`).
  - `ensure_job` clears the rejection and keeps the pause, and the job
    materializes once resumed
    (`jobs::ensure_job_clears_a_rejection_and_keeps_an_operator_pause`,
    `materialize::a_rejected_job_is_skipped_until_ensure_job_rewrites_it`);
    `resume` does not clear it (`jobs::resume_does_not_clear_a_rejection`).
  - `/api/jobs` lists a valid and a rejected job (`api::list_jobs_returns_view`).

### 114. Worker timestamps travel as epoch microseconds

- **Finding:** the review's should-fix #9 says `workers` rendered queue finish
  times through `json_build_object`, so a valid 1 BC timestamp failed chrono's
  serde, and one such row hid the whole registry and the overview.
- **Source:** call. The whole-repository review of 2026-11-30, should-fix #9.
- **Decision:** the `workers` query emits `last_finished_us`,
  `(extract(epoch FROM t) * 1000000)::bigint`, decoded with
  `DateTime::from_timestamp_micros`; `None` is `Invariant("worker finish time
  out of range")`. The single-statement snapshot stays. Ruling: only `workers`
  rendered timestamps through JSON, and `WorkerQueueView` no longer derives
  `Deserialize`; a private `RawQueue` decodes.
- **Why:** JSON is a less expressive transport than the timestamp domain the
  column admits.
- **Expected behaviour:** finish times of 1 BC and 262142-12-31 decode through
  `workers`, and the overview loads
  (`registry::worker_finish_times_across_the_domain_decode`).

### 115. Serving excludes stopping workers; health waits for every input

- **Finding:** the review's should-fix #10 says a stopping worker counted as
  serving, which could suppress the only no-handler alert; health became
  `Healthy` after the first claim, before the first reap; and the
  materializer's watch kept only its latest run.
- **Source:** call. The whole-repository review of 2026-11-30, should-fix #10.
- **Decision:**
  - `WorkerView::serves()` is `!lost && status != Stopping`. The overview's
    no-handler probe and queue set, the admin's served-queue set and its health
    verdict use it; the workers page still lists stopping workers.
  - The admin's stall reason is a typed `QueueReason`, rendered only in the
    template; `pages.rs` compares `QueueReason::NoServingWorker`.
  - Health is `Starting` until the first claim cycle, the first reap pass and,
    with `cron`, the first materializer run have each succeeded, and any
    failure makes it `Degraded` at once. The materializer publishes the
    reaper's cumulative snapshot (failures, latest error, runs), and the run
    loop counts failures as deltas.
  - Ruling: a claim failure and a materializer failure that coincide now add 2
    to `consecutive_failures`, where they added 1.
  - Ruling: the stall text for a queue whose only worker is stopping is still
    "no live worker".
- **Why:** service is one named policy, and a health verdict must not claim an
  input it has not seen.
- **Expected behaviour:**
  - Health waits for every input, and two materializer failures between drains
    count two (`runtime::worker::tests::health_waits_for_every_input`,
    `runtime::worker::tests::two_materializer_failures_between_drains_count_two`).
  - A queue whose only worker is stopping is unserved, and its due names are not
    reported as missing a handler
    (`overview::a_stopping_worker_does_not_serve_its_queue`,
    the admin's `health::tests::a_stopping_worker_does_not_serve`); a starting
    worker serves (`overview::a_starting_worker_serves_its_queue`).
  - Ruling: the overview test's worker handles `a` while `a` and `b` are due;
    the plan's setup, with only the handled name due, passed before the fix.

### 116. Admin reads and writes are bounded, keeping a stricter host value

- **Finding:** the review's should-fix #11 says admin reads replaced a stricter
  host `statement_timeout`, pool checkouts had no deadline, and single cancel,
  queue pause and cron pause could wait on a relation lock indefinitely.
- **Source:** call. The whole-repository review of 2026-11-30, should-fix #11;
  keeping timeouts database errors is the design review's R5.
- **Decision:**
  - `REPLAY_TIMEOUT` is renamed `ACTION_TIMEOUT` (30 s). Top-level only, it
    bounds `replay`, `pause_queue`, `resume_queue`, the schedule actions,
    `start_bulk`'s insert, `resume_bulk`'s action lookup and every bulk batch,
    keeping a stricter non-zero host value. Nested calls set nothing.
  - Each try of `cancel`'s 2 s loop is its own transaction (a savepoint when
    nested, like replay). A lock or statement timeout is a database error;
    `CancelOutcome::Busy` stays the `SKIP LOCKED` retry running out of time.
  - `store::set_timeouts` is a `#[doc(hidden)]` export. The admin's `db::read`
    uses it, and skips it when `statement_timeout` is zero. Every admin pool
    acquire goes through `db::acquire`, bounded by `statement_timeout` (zero is
    no bound); expiry is the pool error. The bulk confirmation counts and
    Continue's lookup run through `db::read`.
  - Ruling: each cancel try's bound is `left.max(CANCEL_RETRY)`, at least 100
    ms: a try that starts with almost nothing left would set a 1 ms
    `idle_in_transaction_session_timeout`, which can end the session between
    the `SET` and the cancel. A cancel call takes at most about 2.1 s.
  - Ruling: the core README's admin-action text lists every 30 s-bounded
    action.
  - Ruling: the spec's "a relation lock makes `pause_queue` fail" test is a
    settings-capture test instead; a 30 s wait is impractical in a test.
- **Why:** one bound for every top-level admin write, composed as a minimum with
  the host's. diesel-async reports lock and statement timeouts without their
  SQLSTATE, so telling them from `Busy` would mean matching message text.
- **Expected behaviour:**
  - Pause, resume and a bulk start install the 30 s bounds
    (`pause::pause_and_resume_queue_bound_their_transactions`,
    `bulk::start_bulk_bounds_its_insert`).
  - A single cancel under a relation lock is a database error, not `Busy`, in
    about 2.1 s
    (`cancel::cancel_under_a_relation_lock_is_a_database_error_not_busy`);
    a locked row is still `Busy` (`cancel::cancel_locked_row_is_busy`).
  - A stricter host timeout survives an admin read, and zero keeps the host's
    settings (`api::read_keeps_a_stricter_host_statement_timeout`,
    `api::read_with_zero_timeout_keeps_host_settings`).
  - An exhausted pool and a Continue lookup under a relation lock fail within
    the bound (`actions::an_exhausted_pool_fails_within_the_bound`,
    `actions::continue_lookup_under_a_relation_lock_fails_within_the_bound`).

### 117. The example awaits its relay and bounds each batch

- **Finding:** the review's should-fix #12 says the example discarded the relay's
  `JoinHandle`, so runtime teardown could drop a batch after its deliveries
  and before its commit, and its batch and pool acquire had no deadline.
- **Source:** call. The whole-repository review of 2026-11-30, should-fix #12;
  the shutdown order, one-statement rejections and cancellation priority are
  the design review's R6.
- **Decision:**
  - `web::run` binds `0.0.0.0:8080` and calls `serve(listener, app, app_pool,
    shutdown)`, which spawns the relay, then cancels and joins it on every
    server exit before returning the server's result.
  - The relay acquires within 5 s and sets `SET LOCAL` statement, lock and
    idle timeouts of 5 s in each batch. A batch writes all its rejections in one
    `unnest` insert, so it is a fixed number of statements. Its `select!` is
    `biased;` with cancellation first, so shutdown waits for at most the batch
    in flight. Compose gives `web` a 30 s `stop_grace_period`.
  - `POLL` reads `p.payload::text`, and `parse` turns each row into one
    `Result<(CommandKey, OrderPlaced), String>`. `JsonPayload`, `decode_jsonb`
    and the id-to-key map are deleted.
  - Ruling: a stored `command_key` always parses: its CHECK (1–2048 bytes) and
    PostgreSQL text (no NUL) match `CommandKey`'s rule. Only a bad payload is
    rejected through the database; the empty key is a unit test of `parse`.
  - Ruling: the cancellation-priority test arms the tick first (polls the relay
    once, lets a later timer fire, then cancels). Tokio rounds a new interval's
    first deadline up, so the plan's already-cancelled version could not fail
    without `biased`.
  - Ruling: the rejections test is named
    `several_rejections_in_one_batch_are_all_recorded`; it asserts outcomes,
    not a commit count.
- **Why:** the example teaches transaction ownership, so its shutdown must
  observe the batch's commit or rollback.
- **Expected behaviour:** `serve` does not return while a batch is blocked, and
  returns once it commits
  (`web::tests::serve_waits_for_an_in_flight_batch_on_shutdown`);
  with cancellation and a tick both ready the relay starts no batch
  (`outbox::tests::cancellation_wins_over_a_ready_tick`); bad payloads are
  rejected while good rows deliver
  (`outbox::tests::several_rejections_in_one_batch_are_all_recorded`,
  `outbox::tests::parse_rejects_a_bad_payload_or_command_key`).

### 118. The example's orders name their task row

- **Finding:** the review's should-fix #13 says the panel joined an order to
  whichever retained task owned its `task_key`, compared all orders with
  retained tasks, and dropped 19-digit order ids through an 18-digit regex.
- **Source:** call. The whole-repository review of 2026-11-30, should-fix #13.
- **Decision:** `demo_orders.task_id` is a `BIGINT` with no foreign key and no
  unique key, written from `ctx.lease.task_id()`. The panel joins `t.id =
  o.task_id`, labels the order rows and the retained `done` tasks among them,
  decodes `OrderPlaced` from `payload::text` in Rust, and shows `Delivery {
  Pending, Published, Rejected }` from one `CASE` column. `OrderPlaced.order_id`
  is a positive `OrderId(i64)`. The example README qualifies exactly-once by
  retention. Ruling: `panel::load` returns `Box<dyn Error + Send + Sync>`, and
  panel rows are newest first.
- **Why:** a task id never repeats, while a key can after retention.
- **Expected behaviour:** `tasks::tests::order_id_accepts_only_positive_i64`,
  `panel::tests::panel_counts_orders_against_retained_tasks` and
  `panel::tests::panel_decodes_order_ids_and_delivery_in_rust`.

### 119. The outbox's topic and payload are relations of their own

- **Finding:** the review's should-fix #14 says several groupings were
  implementation choices under the 6NF rule; only `queue_outbox`'s command
  columns were justified by a comparison, which is not one of entry 89's rules.
- **Source:** user (split them). The whole-repository review of 2026-11-30,
  should-fix #14. It reverses entry 89's "`queue_outbox` command columns" row.
- **Decision:** migration 0001 adds `queue_outbox_topics (outbox_id, topic)`,
  with `queue_outbox_topics_topic_identifier`, and `queue_outbox_payloads
  (outbox_id, payload)`, each cascading from the command and required by a
  `NOT DEFERRABLE` reverse key (`queue_outbox_topic_fk`,
  `queue_outbox_payload_fk`). Completion writes all four rows in one statement
  (entry 106), retention cascades, and `down.sql` drops the reverse keys first.
  The README's relay poll, the example relay (which now filters `t.topic =
  'orders'` on the topics join) and the panel join them. The Normal Form table
  drops the command-columns row, lists `task_id` and `command_key` as keys and
  the two relations as key-and-fact, and says JSONB documents are opaque at the
  scheduler boundary. `scheduler_jobs`' definition and the attempt and worker
  start times stay recorded exceptions.
- **Why:** "written together" and "compared for idempotency" are not among the
  rules that justify a grouping.
- **Expected behaviour:** an outbox row without its topic or payload, and
  deleting either alone, fail; deleting the command removes all four rows
  (`schema_checks::an_outbox_row_needs_its_topic_and_payload`,
  `schema_checks::outbox_topic_or_payload_cannot_be_deleted_alone`,
  `schema_checks::deleting_an_outbox_row_deletes_its_children`); the topic's
  CHECK is covered
  (`identifier_checks::identifier_constraints_cover_every_identifier_column`).

### 120. `Enqueued` is a sum

- **Finding:** the review's should-fix #15 says public products admitted
  combinations the producer never returns, such as `Enqueued { inserted: true,
  status: Dead }`.
- **Source:** call. The whole-repository review of 2026-11-30, should-fix #15.
  It reverses entry 92's skip.
- **Decision:** `Enqueued` is `Inserted { id, due_at }` or `Existing { id,
  status, due_at }`, with `id()` and `due_at()`. The README sample and the
  example's banner match on the variants. Skipped: a running `TaskRow`
  projection (the `attempts >= 1` CHECK holds the count, and a missing attempt
  is direct SQL, entry 112), `QueueSlots` constructors (runtime-internal) and
  carrying permits into dispatch.
- **Why:** an inserted task is queued, so the type should not carry a status
  it cannot have.
- **Expected behaviour:** `enqueue::enqueue_reports_inserted_then_existing`.

### 121. Limits are described as limits on rows returned

- **Finding:** the review's should-fix #16 says a `LIMIT` on an ordered scan
  bounds the rows returned, not the entries read, so sparse matches can cost
  far more than the docs claimed.
- **Source:** call. The whole-repository review of 2026-11-30, should-fix #16.
- **Decision:** documentation only. The browse module doc says each list
  returns at most `limit` rows through an index, and a sparse filter, such as
  an exact error or a missing one, can scan many index entries to fill a page.
  The README and SchedulerDesign say a claim with few registered names among a
  deep backlog of other names scans past them, `next_due_in` pays the same,
  separate queues are the control, and admin reads bound the rows returned, not
  the work. The `EXPLAIN (ANALYZE, BUFFERS)` study is skipped until a report
  needs it. Ruling: the spec's example, "a rare task name", was wrong:
  `queue_tasks_failed_name_idx` leads with `task_name`, so a rare name is an
  exact seek.
- **Why:** a bound must name what it bounds.
- **Expected behaviour:** unchanged code.

### 122. Schedule pause, resume and delete are audited

- **Finding:** the review's should-fix #17 says the admin's cron pause, resume
  and delete routes passed only the job id and took no reason, so a delete
  left no record of the operator.
- **Source:** user (audit them); reusing the `pause` and `resume` vocabulary
  is a call, and the POST delete route is the design review's R9. The
  whole-repository review of 2026-11-30, should-fix #17.
- **Decision:**
  - Migration 0003's `queue_admin_actions` adds `'delete'` and the columns
    `job_id` and `schedule_name` (identifier CHECK), with no foreign key, so a
    delete keeps its record. A new `queue_admin_actions_shape` branch allows
    `pause`, `resume` and `delete` with only those two target columns set.
  - `JobId` and `ScheduleName` leave the `cron` gate. `AdminActionKind::Delete`
    and `AdminActionTarget::Schedule { action, job_id, name }` (with
    `ScheduleAction`) decode the rows.
  - `store::pause_schedule`, `resume_schedule` and `delete_schedule` (with
    `cron`) take `(conn, JobId, &OperatorName, &ActionReason)`. Each is one
    transaction, bounded as in entry 116: lock the job, read its name, apply
    the change as `jobs::*` does, and insert the audit row only on
    `Applied::Changed`. The plain `jobs::*` calls stay public and unaudited.
  - The admin routes are `POST /api/jobs/:id/pause`, `/resume` and `/delete`,
    with a JSON `{ "reason": … }`. A missing or blank reason is 400 "a reason is
    required", malformed JSON 400 and a wrong content type 415. Recent actions
    render the schedule target (`pause schedule nightly`), with 0 affected.
  - Ruling: `DELETE /api/jobs/:id` is 404 (no method is routed at that path),
    and `GET /api/jobs/:id/delete` is 405.
  - Ruling: the audited functions lock the job `FOR UPDATE` (the plain
    `jobs::pause` takes `FOR KEY SHARE`), so the materializer skips a job an
    admin action holds, and an admin action waits, at most 30 s, on the
    materializer.
  - Ruling: the schedule routes share replay's reason parse (`ReasonRequest`),
    not a copy.
- **Why:** the admin's audit contract says every action records its operator
  and reason, and a schedule delete is the most destructive one.
- **Expected behaviour:**
  - A change records one row naming the operator and the schedule, a no-op
    records none, a deleted schedule's row survives, and a failed audit insert
    leaves the schedule in place
    (`admin_audit::schedule_actions_are_audited_only_when_they_change_something`,
    `admin_audit::a_failed_audit_insert_rolls_back_the_schedule_delete`,
    `admin_audit::schedule_actions_bound_their_transactions`).
  - The shape CHECK accepts schedule rows and rejects mixed targets
    (`schema_checks::schedule_action_shape_is_enforced`).
  - The routes reject a missing reason, malformed JSON and a wrong content type
    with distinct bodies, and DELETE is not routed
    (`api::schedule_routes_reason_boundary`, `api::delete_route_is_post_only`);
    the overview lists a schedule action
    (`pages::overview_lists_a_schedule_action`), and the documented role runs
    all three (`role_grants::documented_admin_role_runs_all_pages_and_actions`).

### 123. The development database listens on loopback

- **Finding:** the review's should-fix #18 says the root `compose.yml`
  published the development superuser on every host interface.
- **Source:** call. The whole-repository review of 2026-11-30, should-fix #18.
- **Decision:** `compose.yml` publishes `127.0.0.1:55432:5432`.
- **Why:** the test workflow connects over loopback only.
- **Expected behaviour:** the database is unreachable from other machines.

### 124. Two conversions fail visibly or round correctly

- **Finding:** the review's follow-up #19 says `timeout_budget` rounded from
  microseconds, so 1 ms + 1 ns became 1 ms, and cleanup turned impossible row
  counts into 0 or the remaining budget.
- **Source:** call. The whole-repository review of 2026-11-30, follow-up #19.
- **Decision:** `timeout_budget` rounds up from `as_nanos()`, is at least 1 ms
  and saturates at `i32::MAX` ms, as its rustdoc says. Cleanup's conversions
  return `SchedulerError::Invariant` ("cleanup deleted more rows than usize
  holds", "an outbox window deleted more rows than u32 holds"). Skipped: a
  static validated task descriptor (parsing `Task::NAME` costs nanoseconds),
  and `TaskId` and `LockToken` privacy (leases come only from claims, entry
  92).
- **Why:** a bound must not round below its input, and an impossible count is a
  bug to surface, not to hide.
- **Expected behaviour:** 1 ms + 1 ns is `2ms` and `Duration::MAX` is
  `2147483647ms`
  (`store::bounds::tests::timeout_budget_rounds_up_from_nanoseconds`).

### 125. One integration contract names the role and the transport

- **Finding:** the review's follow-up #20 says the role boundary between
  migrations and runtime was undocumented, and the integration prerequisites
  were scattered.
- **Source:** call. The whole-repository review of 2026-11-30, follow-up #20.
- **Decision:** the README's Install section is the integration contract:
  Diesel 2.3, diesel-async 0.9 and Tokio; migrations applied by the
  schema-owning role; producers and workers run as that role (the supported
  setup in 0.1.0; a restricted runtime role is untested, and the admin crate
  has its own grant recipe); READ COMMITTED; `search_path`; `tcp_user_timeout`
  and keepalives (entry 109); and pool size. Skipped: a core grant recipe and
  a packaged consumer matrix over pools and the Diesel CLI; Publishing.md's
  manual check stays.
- **Why:** one list a host can check before its first deploy.
- **Expected behaviour:** unchanged code; the consumer check still builds the
  README's samples.
- **Changed by entry 144:** README's "Database roles" has tested grants for
  restricted producer, worker and relay roles.

## Review 2026-12-15: findings

### 126. A lease belongs to the installation that issued it

- **Finding:** the review's Finding 1 (High) says a lease matched only
  `(task_id, worker_id, lock_token)`, so two installations whose schemas share
  a worker ID collide on those values and cross: a lease claimed in one schema
  completes, heartbeats, retries, fails permanently, releases or dead-letters
  the same-keyed task in another, and `completed_by` and `lease_status` answer
  for the wrong installation.
- **Source:** call. The whole-repository review of 2026-12-15, Finding 1.
- **Decision:**
  - Migration 0001 adds `queue_installation`: one row keyed by a singleton
    boolean that holds the installation's UUID (`gen_random_uuid()` by
    default). The claim joins it, so a claim with no row claims nothing, and
    every issued lease carries the id.
  - `TaskLease` and `PoisonedClaim` hold the id in a private field, so no
    public signature changes. Every lease-guarded statement — `BOUND`, the row
    lock, `owned!()`, `COMPLETED_BY` and `LEASE_STATUS` — also requires
    `EXISTS (SELECT 1 FROM queue_installation WHERE id = $installation_id)`, so
    a foreign lease is `LostOwnership` for every mutation and `false`/`None`
    for the read-only lookups, even on matching `(task_id, lock_token)`.
  - Ruling: the table joins migration 0001 in place, per the pre-0.1.0 policy
    (entry 17): existing databases are dropped and recreated.
  - Cloning a schema or database copies the row, giving two installations the
    same UUID; the README and the migration's comment say to rotate it after a
    clone: `UPDATE queue_installation SET id = gen_random_uuid();`.
- **Why:** the ownership predicate must name one installation, not one row:
  two installations are two systems of record, and a lease must not cross
  between them.
- **Expected behaviour:** a foreign lease is lost everywhere and leaves the
  other installation's task and attempt untouched, and completing the task
  with its own lease is visible only to that lease
  (`transitions::a_lease_from_another_installation_is_lost_everywhere`); the
  poisoned claim of a foreign installation is not dead-lettered
  (`store::claim::tests::poisoned_claim_from_another_installation_is_not_dead_lettered`);
  the table holds exactly one row and refuses a second
  (`schema_checks::queue_installation_is_a_singleton`); a claim with no
  installation row claims nothing
  (`store::claim::tests::claim_claims_nothing_without_an_installation_row`).
- **Note:** that empty-batch expectation for a missing installation row is
  superseded by [entry 132](#132-a-missing-queue_installation-row-fails-closed-and-degrades-health).

### 127. `ensure_job` enforces READ COMMITTED at its own boundary

- **Finding:** the review's Finding 2 says `jobs::ensure_job` documented the
  REPEATABLE READ stale-snapshot anomaly (a rejection committed concurrently
  survives the repair without an error) but never checked the isolation level,
  while `store::materialize_due_jobs` already enforced READ COMMITTED.
- **Source:** call. The whole-repository review of 2026-12-15, Finding 2.
- **Decision:** `ensure_job` reuses the materializer's boundary check,
  `store::bounds::check_nested_read_committed`: inside a caller's transaction
  it requires READ COMMITTED (READ UNCOMMITTED passes; PostgreSQL runs it as
  READ COMMITTED) and returns `SchedulerError::Config` before checking or
  writing anything otherwise; at top level it opens a READ COMMITTED
  transaction whatever the session default. Its rustdoc states the enforced
  rule instead of warning about the anomaly, and notes that diesel-async
  cannot see a transaction opened with raw SQL.
- **Why:** the rejection recheck needs READ COMMITTED, and a contract the
  caller cannot see is a contract it will break.
- **Expected behaviour:** inside REPEATABLE READ or SERIALIZABLE it is a
  config error with no writes
  (`jobs::ensure_job_inside_repeatable_read_or_serializable_is_a_config_error`);
  inside READ COMMITTED the repair clears a concurrently committed rejection
  (`jobs::ensure_job_inside_read_committed_clears_a_rejection`); a session
  defaulting to REPEATABLE READ still succeeds at top level
  (`jobs::top_level_ensure_job_runs_read_committed_under_a_repeatable_read_session`).

### 128. Health publishes per pass, and a stopped loop degrades it

- **Finding:** the review's Finding 3 says worker health was published only
  from the claim loop's result and the materializer's reports: failed reap
  passes coalesced into one cumulative delta, so `Fail -> Ok -> Fail` on one
  loop counted 2 instead of 1 and a recovery was never a boundary, and a
  reaper or materializer that panicked or exited left `Healthy` silently until
  shutdown.
- **Source:** call. The whole-repository review of 2026-12-15, Finding 3.
- **Decision:**
  - A shared health tracker records every loop's latest outcome as it ends:
    each reaper pass and materializer run publishes at once, including while a
    claim is in flight, instead of waiting for the claim loop's next
    publication. Each failure increments the streak, and a success that leaves
    no failure standing resets it to 0: `Fail -> Ok -> Fail` on one loop
    leaves 1, not 2. Ruling: the immediate per-pass publication is an approved
    behaviour change — health now changes between claims, not only at the
    claim wait.
  - Every background loop runs under a guard that records an unexpected exit
    (a panic or an early return) as `Degraded` with its cause, without waiting
    for shutdown; a normal cancellation disarms the guard.
  - `Stopped` is latched: a late loop exit cannot overwrite it.
- **Why:** health describes the loops as they are, pass by pass; a loop that
  died is a standing failure, and a shutdown is final.
- **Expected behaviour:** the streak resets at each recovery boundary and
  keeps overlapping failures until all recover; an armed guard degrades
  health, a disarmed one changes nothing, and a late drop keeps `Stopped`
  (`runtime::worker::tests::recovery_boundary_resets_the_streak`,
  `runtime::worker::tests::overlapping_failures_keep_the_streak_until_all_recover`,
  `runtime::worker::tests::an_armed_guard_drop_degrades_health`,
  `runtime::worker::tests::a_disarmed_guard_leaves_health_unchanged`,
  `runtime::worker::tests::a_late_guard_drop_keeps_stopped`); every failed
  reap pass counts exactly once while a slow claim runs
  (`worker::every_failed_reap_pass_counts_once`).

### 129. The example's relay is supervised, and its failure is typed

- **Finding:** the review's Finding 4 says the example's `serve` cancelled the
  relay only after Axum returned, so the relay kept polling while HTTP
  requests drained, and a relay panic or exit left Axum serving indefinitely
  with `serve` returning `Ok(())`.
- **Source:** call. The whole-repository review of 2026-12-15, Finding 4.
- **Decision:** one cancellation token stops both accepting connections and
  starting new relay batches, so once shutdown fires no batch starts while
  requests drain, and an in-flight batch still commits. `serve` returns
  `Result<(), ServeError>` (`Http`, `RelayExited`, `RelayPanicked`): an
  unexpected relay exit now starts Axum's graceful shutdown at once, and
  `serve` returns the typed error instead of `Ok(())`; `web::run` boxes it.
- **Why:** the reference app teaches shutdown, and a silently dead relay under
  a healthy-looking server is the defect it must not demonstrate.
- **Expected behaviour:** a relay panic or exit is reported without waiting
  for shutdown
  (`web::tests::serve_reports_relay_panic_without_waiting_for_shutdown`,
  `web::tests::serve_reports_relay_exit_without_waiting_for_shutdown`).

### 130. The admin's slot sums cannot overflow

- **Finding:** the review's Finding 5 says the admin summed serving workers'
  `limit` values into `i64`, so several individually valid limits could
  overflow the sum (panic in debug builds, wrap in release) in the health
  verdict and the overview page.
- **Source:** user (scoped fix); limiting the change to the sum is a call.
  The whole-repository review of 2026-12-15, Finding 5.
- **Decision:** the verdict and the overview page accumulate the slot sum in
  `i128`, compare `i128::from(q.running) >= slots` and format the exact
  total. Skipped, per the approved scope: the `SlotUsage` DTO itself —
  `QueueSlots`, `WorkerRegistration` and `WorkerQueueView` are unchanged.
- **Why:** the sum is the only arithmetic the admin does on limits, and each
  input is a valid `i64`.
- **Expected behaviour:** two workers each with `limit = i64::MAX` sum without
  wrapping and render exactly
  (`health::tests::two_max_limit_workers_do_not_overflow_the_slot_sum`,
  `pages::tests::slots_column_sums_two_i64_max_limits_without_overflow`).

### 131. Dropping the example's `serve` cancels the relay

- **Finding:** the follow-up review's must-fix (Finding 4 follow-up) says all
  three of `web::serve_with_relay`'s `select!` exit paths cancel the shared
  token, but dropping the outer future reaches none of them: the relay's
  `JoinHandle` detaches while it holds the uncancelled token clone and its
  `Pool`, so a caller that aborts the serving task, or drops it when a sibling
  future fails, leaves the relay taking batches with no server.
- **Source:** call. The follow-up review of 2026-12-15
  (docs/reviews/whole-repo-review-20261215-001.md), must-fix item 1.
- **Decision:** a named drop guard — `let _cancel_on_drop = cancel.clone().drop_guard();`
  — binds a `CancellationToken`'s drop guard before the relay is spawned, the
  pattern the worker runtime already uses. Dropping the `serve` future, whether
  by abort or a failed sibling, cancels the shared token and the relay exits
  instead of detaching running. Ordinary signalled shutdown still awaits any
  in-flight relay batch before returning.
- **Why:** the reference app teaches shutdown, and a relay outliving its server
  keeps taking batches no one drains.
- **Expected behaviour:** aborting the serving task while `serve` is running
  cancels the relay promptly
  (`web::tests::dropping_serve_cancels_the_relay`); ordinary shutdown still
  drains an in-flight batch
  (`web::tests::serve_waits_for_an_in_flight_batch_on_shutdown`).

### 132. A missing `queue_installation` row fails closed and degrades health

- **Finding:** the follow-up review's should-fix (Finding 1 follow-up) says
  `queue_installation`'s primary key and `CHECK` enforce at most one row, not
  exactly one, so a partial data restore can leave the table empty. `CLAIM`'s
  `CROSS JOIN queue_installation` then yields zero rows, `store::claim` returns
  `Ok` with an empty batch even with due tasks, the claim loop records success,
  and health stays `Healthy` forever while the queue makes no progress.
- **Source:** call. The follow-up review of 2026-12-15
  (docs/reviews/whole-repo-review-20261215-001.md), should-fix item 2.
- **Decision:** `store::claim` returns `Err(SchedulerError::Invariant)` when the
  installation row is missing — both when due tasks exist and when the queue is
  empty — and leaves due tasks untouched; the worker runtime reports
  `HealthStatus::Degraded` with `last_error` naming `queue_installation` and
  recovers to `Healthy` once the row is restored. This supersedes entry 126's
  empty-batch wording ("a claim with no row claims nothing") and is an
  operator-visible behaviour change: a schema with a missing installation row
  now returns `SchedulerError::Invariant` and degrades health instead of
  returning empty successful batches under `Healthy`.
- **Why:** a missing installation identity is a broken schema, not an idle
  queue; failing closed keeps entry 126's ownership guard while making the
  stall visible.
- **Expected behaviour:** a claim on an empty `queue_installation` returns
  `SchedulerError::Invariant` and leaves a due task `Queued` with zero attempts
  (`store::claim::tests::claim_fails_without_an_installation_row_and_leaves_tasks_untouched`);
  a running scheduler degrades health naming `queue_installation`, leaves due
  tasks untouched, and recovers to `Healthy` and processes the task when the row
  is restored (`missing_installation_row_degrades_health_and_recovers`); the
  claim index plan is unchanged
  (`performance::claim_uses_claim_index`).

### 133. Copies and earlier-point restores rotate the installation UUID

- **Finding:** the follow-up review's should-fix (Finding 1 follow-up) says the
  concurrency guide promises clone separation unconditionally while a copy
  retains the UUID; the README's clone guidance names only the logical
  `pg_dump`/`pg_restore` case and omits the rotation timing and a restore to an
  earlier point, which can reissue task ids and fences under the same UUID.
- **Source:** call. The follow-up review of 2026-12-15
  (docs/reviews/whole-repo-review-20261215-001.md), should-fix item 3.
- **Decision:** docs only, no code change. The README's Database Schema section
  and `docs/Concurrency.md`'s Ownership section now require rotating
  `queue_installation.id` — `UPDATE queue_installation SET id = gen_random_uuid();`
  — before any worker or lease-bearing caller uses a logical or physical copy,
  and after a restore to an earlier point too, because rewinding rows can
  reissue task ids and `lock_token` fences under the same UUID; rotate before a
  pre-restore lease can reach the restored database. The README's outbox restore
  guidance cross-references the rotation. A forward-carrying restore of the
  latest state does not reissue ids, as the outbox namespace guidance already
  distinguishes.
- **Why:** the lease guards key on the UUID, so separation between installations
  holds only when the UUIDs differ; the docs must say when to rotate and by when.
- **Expected behaviour:** docs only; no test changes. Entry 126's
  rotate-after-clone rule stands, now with an explicit timing and the
  restore-to-an-earlier-point case.

**Deferred from this review:** findings 6–9 (the running projection's open
attempt, the typed task declaration, the admin verdict enum and cleanup's
cursor counters) are deferred, with their earlier skips recorded in entries
112, 120 and 124. Finding 10's remaining schema groupings are deferred too:
the user approved keeping the existing 6NF waivers in `docs/SchedulerDesign.md`
(entries 24 and 119). The `SlotUsage` DTO refactor left over from finding 5
stays untouched (entry 130).

## Review 2026-12-16: findings

### 134. Only pools that discard an abandoned transaction are supported

- **Finding:** the worker drops transaction futures at shutdown and on a lost
  lease, so a connection can return to its pool with a transaction open.
  diesel-async 0.9.2's mobc adapter then hands it to the next borrower. Its
  `validate` returns `conn.is_broken()`, but mobc reads `true` as "keep", so the
  check is inverted: it keeps connections with an abandoned transaction and
  discards healthy ones. The next borrower's enqueue joins that transaction and
  is lost with no error. Entry 88 had assumed, untested, that mobc was safe.
- **Source:** call (the plan's proposed default).
- **Decision:** 0.1.0 has no `mobc` feature or adapter. `deadpool` and `bb8`
  stay. `SchedulerPool`'s docs state the requirement for a custom pool: discard
  a returned connection whose `PoolableConnection::is_broken` is true, because a
  ping succeeds inside an open transaction. `mobc` can come back once the same
  test passes for it.
- **Why:** a lost write with no error is worse than one pool fewer.
- **Expected behaviour:** with a one-connection pool, a transaction that has
  written a task and is dropped while it waits for a lock leaves nothing behind.
  The next borrower gets a connection with no open transaction, its enqueue is
  visible from another connection at once, and the abandoned task is absent
  (`transitions::a_dropped_transaction_is_not_reused` for Deadpool,
  `transitions::a_dropped_transaction_is_not_reused_by_bb8`). Against the
  removed mobc adapter the same test failed on the enqueue's visibility.
  `features = ["mobc"]` is an unknown-feature error from Cargo.
- **Changed by entry 160:** the connection must be discarded as it is returned, not at
  its next checkout, and the same tests now check that its session ends by itself.

### 135. A public claim must commit on its own

- **Finding:** `store::claim` ran inside a caller's transaction. Rolling that
  back also rolls back `lock_token + 1`, so the task's next claim issues the
  same token. A caller that kept the first `TaskLease` held one that matched the
  second claim, if the same worker made both, and could complete it.
- **Source:** call (the plan's proposed default).
- **Decision:**
  - `store::claim` returns `SchedulerError::Config` before its statement runs
    when diesel-async reports an open transaction. It shares
    `bounds::require_autocommit` with `start_bulk` and `resume_bulk`.
  - The check cannot see a `BEGIN` sent as raw SQL. The docs call that
    unsupported.
  - The worker calls `claim_in_transaction`, which is `pub(crate)`, inside
    `bounded`, and dispatches only after it commits. The statement and its
    decoder are unchanged and still exist once.
  - Enqueue, completion and the other transitions still join a caller's
    transaction.
- **Ruling:** three tests need a claim held uncommitted to build their
  interleaving. They use fixtures in `tests/common/mod.rs`
  (`claim_in_transaction`, `claim_and_fail_in_transaction`) that run the
  production `CLAIM` text as SQL and return no lease. The crate has no public
  bypass.
- **Why:** nothing outside the transaction can tell that a lease was rolled
  back, so the only safe lease is a committed one.
- **Expected behaviour:**
  - A claim inside a transaction is a `Config` error naming autocommit. The task
    stays `queued` with its token and attempt count unchanged and no attempt
    row, even when the outer transaction commits, and a committed claim then
    works (`claim::claim_inside_a_transaction_is_rejected_and_changes_nothing`).
  - An expired lease cannot complete a later claim by the same worker
    (`claim::an_expired_lease_cannot_complete_the_same_workers_later_claim`).
  - The replay races and the reaper-snapshot interleaving are still covered
    (`bulk::resume_bulk_skips_a_locked_candidate_then_replays_it`,
    `bulk::resume_bulk_runs_batches_read_committed_under_a_repeatable_read_default`,
    `transitions::replay_clears_an_error_committed_while_it_waits_for_the_task`,
    `maintenance::a_reaper_resumed_after_a_reclaim_closes_the_new_attempt`).

### 136. A retry budget bounds attempts, not effects

- **Finding:** the README and the concurrency guide promised "at-least-once"
  external effects. That is not what a bounded retry budget gives. A claim
  spends an attempt before its handler starts, so a lease that expires can leave
  a task `dead` with no handler ever started.
- **Source:** call (the plan's proposed default: keep bounded retries).
- **Decision:** docs, and a stronger test. No retry policy changes, and the
  atomic PostgreSQL write guarantees stand. The README, `docs/Concurrency.md` and
  `docs/SchedulerDesign.md` now say that a remote effect can happen zero, one or
  several times. The guide has a table of each case and whether it spends the
  attempt. All three name what the application must do: deduplicate at the
  receiver, monitor and replay `dead` tasks, and run the relay, which owns
  delivery once a completion commits with its outbox command.
- **Why:** an operator who believes "at least once" will not watch for tasks that
  died without running.
- **Expected behaviour:** a task with `max_attempts` 1 whose only lease expires
  goes `dead`, with exactly one attempt, closed as `lease_expired`, and cannot be
  claimed again (`maintenance::reaper_kills_exhausted_task`). A shutdown release
  gives its attempt back, so releases never exhaust the budget.

### 137. Dependencies are audited on every change

- **Finding:** both lockfiles held `serde_json` 1.0.150 (RUSTSEC-2026-0649,
  -0650 and -0659) and `ctutils` 0.4.2 (RUSTSEC-2026-0385): four vulnerability
  reports. `anyhow` 1.0.102 (RUSTSEC-2026-0190) and `tokio` 1.52.3
  (RUSTSEC-2026-0386) had unsoundness warnings, and `pin-project-lite` 0.2.17
  was yanked, as was `chacha20` 0.10.0 in the example's lockfile. Nothing in CI
  would have said so.
- **Source:** call.
- **Decision:**
  - The core crate requires `serde_json` 1.0.157 or later, because a library's
    lockfile does not reach its users. `float_roundtrip` stays (entry 48).
  - Both lockfiles move to `serde_json` 1.0.157, `ctutils` 0.4.9, `tokio`
    1.54.2, `anyhow` 1.0.105 and `pin-project-lite` 0.2.19, and the example's
    `chacha20` to 0.10.2. Nothing else moves.
  - CI's `audit` job runs `cargo audit` on both. `.cargo/audit.toml` makes an
    unsound or yanked crate an error, not only a vulnerability. The release
    steps audit the packaged lockfile too.
- **Reviewed and left as warnings:**
  - `chrono` (RUSTSEC-2026-0543, unmaintained): the advisory reports no defect.
    Diesel's `Timestamptz` support and this crate's public API both use its
    types, so replacing it is an API change to plan, not a patch.
  - `basic-toml` (RUSTSEC-2026-0374, unmaintained): only `askama`'s derive macro
    uses it, at build time, for an `askama.toml` that this repository does not
    have. It reaches the admin crate and the example, not the published crate.
    Turning off `askama`'s default `config` feature would remove it.
- **Expected behaviour:** `cargo audit` exits 0 on both lockfiles with those two
  warnings, and exits 1 on the previous lockfiles. A new advisory, or a yanked
  crate, fails the next CI run. Rust 1.88 still builds the workspace.

### 138. The bulk forms carry the exact error, encoded

- **Finding:** the confirm and Run again forms put the raw error in a hidden
  field. A browser submits every line break in a form value as CRLF, so after
  previewing the group whose error has a bare LF, the operator replayed the group
  whose error has CRLF.
- **Source:** call.
- **Decision:**
  - Both forms send `error_base64`, the base64 of the error's UTF-8 bytes, next
    to the unchanged `error_filter`. The page still shows the error as text.
  - A post decodes it once, before it selects anything. A value that is not
    padded standard base64, not UTF-8, or that holds a NUL is 400.
  - A posted raw `error` is 400 too, because its line breaks cannot be trusted.
    The confirm link still takes `error`, since percent-encoding in a URL is
    exact, and refuses `error_base64` there.
  - `missing`, `exact` with an empty error, and no filter stay three different
    requests.
- **Why:** a bulk action must change what its preview counted.
- **Expected behaviour:**
  - For errors that differ only in LF, CRLF or CR, and for Unicode, quoted and
    empty ones, the confirmed replay and Run again each change only the previewed
    task, and the audit stores that exact error and that task
    (`actions::a_browser_replays_exactly_the_previewed_error`, which applies the
    browser's line-break rules to the rendered form).
  - Missing and unrestricted filters stay apart
    (`actions::a_browser_keeps_missing_and_unrestricted_filters_apart`).
  - A malformed or raw posted error starts no action
    (`actions::a_malformed_posted_error_starts_nothing`).
- **Checked in a browser:** on 2026-12-16, headless Chrome 159 followed the
  overview's replay links for an LF and a CRLF error, confirmed each, and pressed
  Run again. All four actions replayed the previewed task. The same script
  against `876ce13` replayed the CRLF task from the LF preview.
- **Changed by entry 148:** the same forms now carry the queue and the task name
  encoded too.

### 139. One setting sizes outbox cleanup, and the README says how

- **Finding:** a retention pass deletes expired tasks until none is left, but
  looks at one `batch_size` window of the outbox: by default 1,000 rows per
  20 s, 50 a second for each scheduler. Pending and locked rows use up part of
  it. Tasks that emit commands faster than that grow the outbox without end, and
  nothing said so or showed it.
- **Source:** call.
- **Decision:** document the limit (the sizing guide, `Retention::batch_size`,
  the retention pass) with a formula, and give a query for overdue published
  rows, apart from relay lag. No extra windows per pass: raising `batch_size`
  is enough. The default is unchanged.
- **Why:** measured on PostgreSQL 18.3 with an aged backlog of 200,000 rows of
  1 KB (a tenth of them pending), while one scheduler ran about 190 tasks a
  second, each emitting a command, for 100 s:

  | `batch_size` | published rows deleted | p99 completion | slowest lease recovery |
  | --- | --- | --- | --- |
  | 1,000 (default) | 5,400 | 17 ms | 18.0 s |
  | 10,000 | 45,000 | 17 ms | 17.9 s |

  Lease recovery waits for the next reap, up to `reaper_interval` (20 s), and
  has a loop of its own. One outbox batch of 10,000 took 0.3 to 0.4 s and one of
  50,000 took 1.6 s; task batches of those sizes took 0.2 s and 1 s.
- **Expected behaviour:** an aged backlog of eight windows drains while tasks
  run and emit commands; every pending command survives, old and new; and a
  lease that expires meanwhile is recovered
  (`worker::an_aged_outbox_drains_under_load_and_leases_still_recover`).
- **Changed by entry 149:** the formula no longer divides by the number of
  schedulers, and that test runs two of them.

### 140. A count that was cut short never reads as an exact zero

- **Finding:** a failure group found by one scan got a plain zero for the other
  scan's count, with `capped: false`. With `count_cap` reached, a task whose
  retries lay beyond the attempt scan showed `0` failed attempts, not "unknown,
  at least 0".
- **Source:** call.
- **Decision:** each missing count starts at zero with its own scan's cap flag:
  the dead scan's for `dead`, the attempt scan's for `failed_attempts`.
- **Expected behaviour:**
  - A retry beyond a capped attempt scan shows `0+` on the overview, and a
    complete scan with no retries shows `0`
    (`pages::a_failed_attempt_count_cut_short_at_zero_shows_0_plus`).
  - The flags follow their own scans in both directions: a dead task beyond a
    capped dead scan is also "at least zero" while its retry count is exact
    (`overview::a_missing_count_is_zero_only_when_its_own_scan_was_complete`).

### 141. The task page reads a page of history, not all of it

- **Finding:** the task page loaded every attempt and every admin action of its
  task. Neither has a limit (releases do not count attempts, and a task can be
  replayed any number of times), so one long history made the page slow enough
  to hit the statement timeout, just when an operator needed it.
- **Source:** call.
- **Decision:**
  - `store::attempts_page` and `store::task_actions_page` page newest first by
    lock token and by action id, with the list pages' `Page` and look-ahead.
    The admin page uses them with its `page_size`, and each table has its own
    link.
  - `store::attempts`, `store::task_actions` and `store::task_detail` still
    return the full history, and now say so.
  - `queue_admin_actions_task_idx` is on `(task_id, id)`. Migration `0003` is
    unreleased and was edited in place.
  - `TASK_ACTIONS_PAGE` compares `(task_id, id)` as a row and orders by both.
    With `task_id = $2 ORDER BY id DESC` the planner could walk the primary key
    and filter by task: with the old index it discarded 40,018 rows of other
    tasks' actions to return 35.
- **Why:** lock tokens and action ids never repeat for a task, while
  `attempt_no` restarts at each replay, so it cannot be a cursor. Newest first,
  because the latest attempt is the one an operator acts on.
- **Expected behaviour:**
  - A task with 120 attempts and 120 actions shows the newest 50 of each;
    paging one table leaves the other where it was
    (`pages::a_long_task_history_is_paged`).
  - Following the cursors visits every entry exactly once, in the full
    history's order, for several page sizes, with repeated attempt numbers and
    interleaved bulk and single actions
    (`browse::task_history_pages_visit_every_entry_once`).
  - On a 20,000-entry history in a larger audit log, no node of the custom or
    the generic plan yields more than 102 rows, and none discards rows
    (`performance::task_history_pages_read_one_page_of_a_long_history`).

### 142. Only the operator who started a bulk action continues it

- **Finding:** Continue ran more batches of an action for any signed-in
  operator. The audit has one row per action, so tasks that Bob changed were
  recorded under Alice.
- **Source:** call (the plan's proposed default).
- **Decision:** the admin compares the current operator with the stored one
  before any new batch, exactly, including case and spaces. Anyone else gets 403
  with a page naming who started it. They can start their own action, with its
  own confirmation and audit row. `store::resume_bulk` still takes no operator,
  and its docs say that a direct caller enforces its own policy.
- **Why:** the audit answers "who did this" only if one name covers one person's
  batches.
- **Expected behaviour:** Alice's action that stopped after 500 of 600 tasks is
  refused to Bob, `Alice` and `alice ` with no task or membership change. Alice
  then finishes it under the same id, filter and reason, and Bob's own confirmed
  action is audited under Bob
  (`actions::only_the_operator_who_started_an_action_can_continue_it`). If the
  operator who started an action is not available, someone else starts a new one
  for the tasks that are left.

### 143. A run that was never polled is stopped too

- **Finding:** `run_until_shutdown` was an `async fn`, so the guard that latches
  `Stopped` was made at the first poll. A future dropped before it (a `select!`
  that resolved first, an aborted `JoinHandle`, a runtime shutting down) left
  its health receiver at `Starting` for good.
- **Source:** call.
- **Decision:** `run_until_shutdown` makes the guard, then returns the future
  that owns it. Its signature is now `-> impl Future<Output = ()> + Send +
  'static`; callers await or spawn it as before.
- **Expected behaviour:** the receiver ends at `Stopped` when the future is
  - dropped, or aborted, before its first poll
    (`runtime::builder::tests::a_run_future_dropped_before_its_first_poll_is_stopped`);
  - aborted while running (`worker::aborted_run_stops_maintenance_and_unlistens`)
    or dropped outside the runtime
    (`worker::run_dropped_outside_runtime_still_unlistens`);
  - shut down normally (`worker::worker_completes_task_and_reports_healthy`).

  A late background report changes nothing
  (`runtime::worker::tests::a_late_guard_drop_keeps_stopped`).

### 144. Each process can have a PostgreSQL role that does only its work

- **Finding:** the README supported only running producers and workers as the
  role that owns the schema, so any of them could drop a table, and a producer
  could mark a task done. Nothing said which grants a narrower role needs.
- **Source:** call.
- **Decision:**
  - README's "Database roles" gives a recipe for a migrator (owner), producer,
    worker and outbox relay on a dedicated schema, with the `cron` grants apart.
    Each role's own `search_path` names the schema. Running as the owner still
    works.
  - The producer's `INSERT` on `queue_tasks` lists columns, so a new row cannot
    start finished, running or fenced.
  - `tests/role_grants.rs` runs the README's SQL itself, as entry 100's admin
    test does, with a unique suffix on every name, because roles belong to the
    whole cluster.
  - The documented admin role is now `task_admin`. PostgreSQL reserves role
    names that start with `pg_`, so the old recipe's `CREATE ROLE pg_task_admin`
    always failed. Its test had skipped that line and used a name of its own; it
    now builds its role's name from the documented one.
- **Why:** a recipe that nothing runs goes stale, and one that grants too much
  goes unnoticed. Removing each of the 84 privileges in turn made the tests fail
  every time, so none is missing and none is spare. (That was a one-off check,
  3.5 minutes long; the suite runs the recipe as a whole.)
- **Expected behaviour:**
  - The producer enqueues, the worker heartbeats, completes, retries, reaps,
    cleans up, registers and (with `cron`) materializes, and the relay publishes
    with the README's statements, each as its own role
    (`role_grants::each_role_does_its_own_work`).
  - No runtime role can create, alter, truncate or drop anything, or change the
    installation id (`role_grants::runtime_roles_cannot_alter_the_schema`).
  - A producer cannot claim, heartbeat, complete, retry, release or cancel, even
    with a genuine lease, nor forge a finished row
    (`role_grants::a_producer_cannot_perform_worker_transitions`).
  - The admin role cannot alter the schema, delete a task or change the audit
    (admin `role_grants::the_admin_role_cannot_alter_the_schema_or_the_audit`).
- **Changed by entry 151:** the admin recipe names the schema of every object, so it
  works from a session on any search path.

### 145. The consumer check tests the archive built from its own commit

- **Finding:** `.github/consumer/run.sh` unpacked the first
  `target/package/pg_task_scheduler-*.crate` it found. An older version sorts
  first, and an archive of the same version from another commit looks the same,
  so the check could pass on code that was not being released.
- **Source:** call.
- **Decision:** `archive.py` picks the archive named for the exact version that
  `cargo pkgid` reports, and reads `.cargo_vcs_info.json` inside it before
  anything is extracted. The recorded commit must be `HEAD`, with no uncommitted
  changes. `run.sh` refuses a checkout with uncommitted or untracked files,
  because the README and consumer sources come from it. CI empties
  `target/package` first and runs the job on PostgreSQL 14 and 18. The consumer
  still starts without a lockfile.
- **Why:** a release check has to test the bytes that will be released.
- **Expected behaviour:** an old archive next to the current one is ignored. An
  archive from another commit, from a dirty tree, or with no recorded commit
  stops the check with a message naming the problem
  (`.github/consumer/test_archive.py`, which CI runs). The verified archive
  processes a task to `done` on Rust 1.88.

### 146. `queue_task_attempts_task_idx` is gone; the primary key does its work

- **Finding:** `queue_task_attempts` had an index on `(task_id, attempt_no)`
  beside its primary key on `(task_id, lock_token)`. No query filters or sorts by
  `attempt_no`, yet every claim wrote both.
- **Source:** call.
- **Decision:** remove the index. Migration `0001` is unreleased and was edited
  in place.
- **Why:** measured on PostgreSQL 18.3 with 300,000 finished tasks and 600,000
  attempts, both schemas side by side:

  | | with | without |
  | --- | --- | --- |
  | attempts indexes (heap 57 MB) | 48 MB | 30 MB |
  | claim and complete, median of 5 rounds of 20,000 tasks | 2,253 tasks/s | 2,271 tasks/s |
  | WAL per claimed and completed task, round 0 | 1,717 bytes | 1,631 bytes |
  | retention delete of 10,000 tasks, 3 rounds | 239 to 257 ms | 222 to 234 ms |
  | one task's history; the same, paged | 0.006; 0.007 ms | 0.006; 0.007 ms |
  | delete cascade from one task | 0.009 ms | 0.010 ms |

  Throughput differs by less than its noise (2,001 to 3,265 tasks/s between
  rounds). The gain is storage and WAL, and no read is slower. Without the index
  the cascade's foreign-key lookup uses the primary key; nothing else had used
  the index.
- **Expected behaviour:** a page of a long history reads one page of the primary
  key (`performance::task_history_pages_read_one_page_of_a_long_history`), and
  closing an attempt stays eligible for a HOT update
  (`performance::attempt_close_stays_hot_eligible`).

### 147. Patch releases keep their promise to `"0.1"`

- **Finding:** `docs/Publishing.md` said any 0.x release may break the API, and
  the README said the schema may change between 0.x releases. The README also
  tells users to depend on `"0.1"`, which lets Cargo install any `0.1.x`.
- **Source:** call.
- **Decision:** `0.1.x` releases stay compatible with existing code and the
  existing schema. Breaking changes wait for `0.2.0` or later. Published
  migrations are frozen, and later schema changes are new numbered migrations.
  The README's Upgrading section and
  [Publishing §13](Publishing.md#13-patch-releases-are-compatible-published-migrations-are-frozen)
  give the same list of what needs a minor release.
- **Why:** `cargo update` installs a patch release without asking.
- **Expected behaviour:** docs only. An installation upgrades by applying the
  migrations after its last one, then deploying.

## Beta review 2026-12-16: findings

### 148. The forms carry queue and task names encoded

- **Finding:** queue and task names may contain line breaks, and a browser submits
  every line break in a form field as CRLF. The bulk confirm page, Run again,
  Continue, pause and resume posted queue names as they were. With one matching
  task on each of `alpha\nbeta` and `alpha\r\nbeta`, Chrome previewed the first
  queue and cancelled the task on the second. Entry 138 had fixed this for the
  error field only.
- **Source:** call.
- **Decision:**
  - Every form posts `queue_base64` and `task_name_base64` (standard base64 of the
    UTF-8 bytes), as it already posted `error_base64`.
  - A bulk form also posts `queue_filter=any` or `queue_filter=exact`, so "all
    queues" is said and never inferred. A raw `queue` or `task_name`, a missing or
    unknown choice, or an encoding that does not decode is refused with a 400
    before anything changes.
  - Pages show a line break in a queue name as `\n` or `\r`, and a backslash as
    `\\`. Links keep the names in the URL, where percent-encoding is exact.
    **Changed by entry 158:** every page does this, for task names and errors too, and
    for tabs and characters that cannot be seen.
  - Ruling: a task name with a line break gets no bulk action, on the link as well
    as on the form. The operator types the name to confirm, and a browser's text
    box cannot hold a line break.
  - Ruling: the confirm page shows the task name as it is, since it can hold no
    line break, so a backslash is not doubled there.
- **Why:** a confirmed action must change what the page previewed. Encoding is
  exact for any name, including ones added before this fix.
- **Expected behaviour:**
  - Cancel, replay, Run again and Continue change only the previewed queue, for
    names that differ only in LF, CRLF or CR and for Unicode ones, and so does
    each audit row (`actions::a_browser_bulk_action_changes_only_the_previewed_queue`).
  - Pause and resume change only the queue of their row
    (`actions::a_browser_pauses_and_resumes_only_the_queue_of_its_row`).
  - A form without one clear queue changes nothing
    (`actions::a_form_without_one_clear_queue_changes_nothing`).
- **Checked in a browser:** on 2026-12-16, headless Chrome 159 drove
  `pg-task-admin` through cancel, replay, Run again, pause and resume for six queue
  names, all queues, an exact error, and Continue by the same and by another
  operator. All 115 checks of the changed rows and audit entries passed.

### 149. Outbox cleanup is sized for schedulers whose passes overlap

- **Finding:** the sizing guide divided the outbox batch by the number of
  schedulers. Each scheduler keeps its own cursor and reads the same ordered
  window before it skips locked rows, so schedulers that clean at the same moment
  spend their batches on the same rows.
- **Source:** call.
- **Decision:** `batch_size` starts at 2 × peak commands per second across the
  schema × `reaper_interval` in seconds, the same on every scheduler: 10,000 for
  250 commands a second, even with four instances. The README, `Retention::batch_size`
  and the retention pass say so. The cleanup statements are unchanged. The README
  also says the overdue query's 100,000 means "at least".
- **Why:** with four overlapping schedulers, 200 newly overdue rows a pass and a
  batch of 100, every pass left 100 rows more than the last. A batch of 400 drained
  the backlog.
- **Expected behaviour:**
  - With every scheduler overlapping, the documented batch drains an aged backlog
    under continuing arrivals and deletes no pending row
    (`maintenance::the_documented_outbox_batch_drains_when_every_scheduler_overlaps`).
    Ruling: only the documented batch is asserted. Asserting that the small one
    falls behind would require schedulers to keep duplicating work.
  - Two schedulers drain an aged outbox while tasks go on emitting commands, every
    unacknowledged command survives, and a lease that expires meanwhile is recovered
    (`worker::an_aged_outbox_drains_under_load_and_leases_still_recover`).

### 150. The tests run eight at a time

- **Finding:** the default test run did not repeat. At 14 threads the review saw
  two failures against PostgreSQL's default 100 connections: the listener test was
  refused a connection ("too many clients"), and in
  `worker::healthy_task_in_a_batch_with_a_bad_payload_runs` the healthy task was not
  done within 20 s.
- **Source:** call.
- **Decision:**
  - Cargo and nextest run 8 tests at a time. `claim_loop` stays exclusive in
    nextest.
  - When the second test times out, it prints the task and attempt rows, the
    worker's health, the pool's state and PostgreSQL's waits. Its assertions and
    its deadline are unchanged.
  - Ruling: a worker still does not retry a finalizer whose connection is refused.
    The reaper recovers that task after the lease, as documented; the cost is one
    lease of delay and a second run.
- **Why:** both failures had one cause. In a captured stall, the claim committed and
  4 ms later the server refused two connections: one to finish the healthy task, one
  to dead-letter the bad one. Both tasks then stayed `running` until their 60 s
  lease.
- **Also fixed:** in the first matrix, one run on PostgreSQL 14 failed at
  `bulk::dropped_bulk_replay_releases_locks_and_keeps_prior_batches`. The test asked
  "is this row locked?" by locking it. A replay batch that ran at that moment skipped
  the row (`SKIP LOCKED`) and finished, so the lock it was waiting for was never
  held. The probe now waits until the replay's session is blocked. The code under
  test was right.
- **Expected behaviour:** `cargo test --workspace --all-features` passes three times
  in a row on PostgreSQL 14 and on 18, then `cargo nextest run` once on each. On
  2026-12-16, at `37d436d`, all eight runs passed: 642 tests a run with Cargo and 632
  with nextest, 66 to 73 sessions at most, and no connection refused.

### 151. The admin grants name their schema

- **Finding:** the admin README's recipe granted on unqualified names, and told
  users of a dedicated schema to change `SCHEMA public` and set the role's
  `search_path`. Run from a session on the default path, it stopped at
  `function queue_is_identifier(text) does not exist`. The test set the path for
  both the granting session and the role, so it passed.
- **Source:** call.
- **Decision:** every function and table in the recipe, the `cron` ones included, is
  written `public.name`. A dedicated schema means replacing `public` everywhere, then
  `ALTER ROLE task_admin SET search_path`, which applies from the role's next login.
- **Expected behaviour:** `admin/tests/role_grants.rs` reads the recipe, puts the test's
  schema in place of `public`, runs it from a fresh session on the default path, and
  logs in as the role with nothing else setting its path. Every page and action works,
  with and without `cron`, on PostgreSQL 14 and 18.

### 152. The docs build without the pool features

- **Finding:** `SchedulerPool`'s docs linked to diesel-async's `PoolableConnection`,
  which exists only when one of its pool features is on. Documentation built by someone
  who implements their own pool, without default features, had a broken link.
- **Source:** call.
- **Decision:** name it as code, not a link. The warning about abandoned transactions
  is unchanged. CI builds the core docs with warnings denied, once without default
  features and once with all of them.
- **Expected behaviour:** both builds pass (CI's `docs` job).

### 153. Recovery is shown with real processes

- **Finding:** the tests abort a handler and exhaust a pool inside one process. Nothing
  had shown recovery after a worker process dies, or after PostgreSQL is away for
  longer than a lease, under load and with the outcome reconciled.
- **Source:** call. The beta review's "evidence still needed".
- **Decision:**
  - `example-app/examples/recovery.rs` runs the exercise, through the public API only
    (SQL seeds the outbox, relays it with the README's query, and reads the results).
  - Ruling: it is an example of the demo crate and not a crate of its own. CI already
    lints and builds that crate, so the runner keeps compiling, and nothing runs it by
    accident.
  - Ruling: it has a sixth case beside the five planned, a worker frozen past its lease
    and then resumed. A killed worker can never act as a stale owner; a frozen one can
    try.
  - The README's status is now beta, and says what was and was not tested.
- **Why:** a team that depends on the queue needs to know how long each failure takes to
  show, and that nothing is lost or done twice by it.
- **Expected behaviour:** on 2026-12-16, at `2ddd4c7`, all 34 checks passed. The settings,
  the times for each case, the totals and the limits are in
  [Concurrency: Validation Status](Concurrency.md#staging-observation-2026-12-16). These
  are observations of one run; the automated tests are listed separately there.
- **Found on the way:** a rehearsal's check expected one attempt for each fencing token,
  and failed on the replayed task. A replay takes a token too, as documented, so the
  check now counts audited replays.
- **Changed by entries 155 and 156:** the runner now rejects a run with samples missing,
  and refuses a container that is not the server it is connected to.

## Beta follow-up reviews 2026-12-17: findings

### 154. The README's examples compile with any pool

- **Finding:** the worker, queue and transactional-handler examples named Deadpool's
  type, and the last called its `get()`. With `bb8` alone, or with no pool feature, three
  of the eight examples did not compile. CI built the docs without Deadpool but never
  compiled the examples that way.
- **Source:** call.
- **Decision:** they take `impl pg_task_scheduler::SchedulerPool` and call `acquire()`.
  CI's `docs` job runs the examples with no default features and with `bb8` only.
- **Why:** the README is the crate's front page, and a published one cannot be corrected
  without a new release.
- **Expected behaviour:** all eight examples compile with no features, `bb8`, `cron`, both,
  the defaults and all features. The README consumer, which uses Deadpool, still runs its
  task to `done` on Rust 1.88.

### 155. The recovery runner notices samples it did not get

- **Finding:** the runner kept only successful polls in memory. Ten good samples counted as
  ten in a row even with two minutes of failed polls among them, so an outage could pass
  as a recovery within 120 s.
- **Source:** call.
- **Decision:**
  - Neighbouring samples must be at most 1.5 s apart: the one-second cadence and half a
    second for scheduling delays. A failed poll leaves two seconds, and a stalled sampler
    leaves more, so one rule covers both. A sample now carries the time its poll began;
    with the time it ended, a slow poll could have narrowed the gap.
  - The steady limits, which the review did not mention, had the same hole. They now fail
    if any steady period has such a gap, its edges included.
- **Expected behaviour:** tests in `recovery.rs`, with made-up times and no database, date
  ten samples to the first, start again after an unhealthy sample or a missed one, and
  date the review's timeline to 131.94 s, past the limit. Cargo runs an example's tests
  only if its manifest says so; `example-app/Cargo.toml` does.
- **The run in entry 153 stands:** its saved samples give the same six times under the new
  rule, and its steady samples were at most 1.01 s apart.

### 156. The recovery runner stops only the server it is connected to

- **Finding:** `DATABASE_URL` and `CONTAINER` were read independently, so a stale container
  name could get an unrelated PostgreSQL killed. If the workers then noticed nothing, the
  wait timed out and the container was not started again.
- **Source:** call.
- **Decision:** before it creates anything, the runner compares the server's
  `system_identifier` with the one `pg_controldata` reports inside the container, and
  refuses to go on if they differ. The container is started again whether or not the
  outage was detected.
- **Alternative rejected:** having the runner create the container. It would own the image,
  port and clean-up too, and the commands in its header already do that.
- **Expected behaviour:** a mismatched or unreadable identifier is refused
  (`another_server_s_container_is_refused`), and a failed detection still starts the server
  (`a_failed_detection_still_restarts_the_server`). Neither test touches a container.
- **Limit:** a replica, or a copy of a data directory, shares its original's identifier.

### 157. One Cargo version makes every release archive

- **Finding:** the release steps packaged with Cargo 1.88 but left the dry run and the
  upload to the repository's toolchain. Both hold the same 38 files, but the tar headers
  differ, so the published archive would not have matched the recorded checksum.
- **Source:** call.
- **Decision:** the dry run and the upload use `cargo +1.88` too, and the checksum is taken
  again after the dry run ([Publishing: Release steps](Publishing.md#release-steps)).
- **Expected behaviour:** the checksum after the dry run is the packaged one, which is the
  archive the consumer check tested.

### 158. Names and errors that differ look different

- **Finding:** HTML collapses white space, so queues named with one space, two spaces or a
  tab between the same words looked the same in the overview and on the confirm page, as
  did errors that differ only in their line breaks. The forms changed the right one, but
  the operator could not tell which row that was.
- **Source:** call.
- **Decision:**
  - Every page shows queue names, task names and task keys with Rust's own escapes
    (`str::escape_debug`, with quotes left alone): `\t`, `\n`, `\u{a0}`, `\u{200b}`. So do the
    errors in lists, in failure groups and on the confirm page. The review named the
    overview and the confirm page; the other lists had the same problem.
  - The stylesheet keeps repeated spaces. Writing them as no-break spaces would have done
    it without a style, but a name copied from the page would then be a different name.
  - Ruling: the confirm page still shows the task name as it is, because the operator types
    it there (entry 148). A name typed wrongly is refused.
  - Ruling: a task's own page shows its errors as they were written, line breaks included.
    There is no other task there to confuse them with.
  - The overview offers no "Replay all" for a task name with a line break. The link led only
    to a refusal.
- **Limit:** letters that look alike, such as Latin and Cyrillic `a`, still do.
- **Expected behaviour:** `actions::action_pages_tell_similar_queue_names_apart`,
  `actions::pages_tell_similar_errors_apart`, `actions::lists_tell_similar_names_apart` and
  `actions::a_failure_group_is_replayed_only_if_its_name_can_be_typed`. The tests cannot see
  the stylesheet's part. On 2026-12-17, in headless Chrome 159 at desktop and phone widths,
  ten names that differ only in this way all showed differently, and did not without the
  stylesheet rule.

### 159. Test diagnostics keep to the test database

- **Finding:** when a worker test times out it prints every session that is not idle, with the
  start of its query. On a shared server that includes other databases' SQL.
- **Source:** call.
- **Decision:** only sessions of the test database are listed.
- **Suggestion not taken:** leaving the query text out as well. What remains is the test
  suite's own SQL, and it is what names the statement that was stuck.
- **Expected behaviour:** a query running in another database of the same server is not
  printed; one in the test database is.

### 160. A connection dropped inside a transaction is closed when it is returned

- **Finding:** `role_grants::each_role_does_its_own_work` failed on PostgreSQL 14 because a
  stopped worker's registry row was not deleted. The review called the trigger unknown and
  the effect display-only.
- **Source:** **(user)** approved the wider fix.
- **Cause:** shutdown drops transactions that are still running. bb8 closes such a
  connection when it is returned. Deadpool looks only when it next lends the connection, so
  the transaction stayed open and kept its locks while the process lived and its pool sat
  idle. The registry row was one case. Claims were another: in a stress test on PostgreSQL
  14, 29 of 60 shutdowns left up to 14 queued tasks locked, which other workers skip. The two
  that were timed were freed after 30 s, the default `stall_timeout`. No work was lost.
- **Decision:**
  - The Deadpool adapter's `SchedulerPool::Conn` closes a connection that is dropped inside
    a transaction. It is a type of the crate's own, no longer Deadpool's `Object`.
  - `SchedulerPool`'s docs ask the same of a custom pool.
  - The registry's `stopping` write sets the same timeouts as the periodic one. It had none.
    The delete that follows it had none either, which entry 162 fixes.
- **Suggestion not taken alone:** testing the delete grant directly and no longer expecting
  the worker's row to go. The test now does both, but that by itself would have hidden the
  cause.
- **Limit:** a connection that a handler takes from Deadpool's own `get` is not covered.
  [Entry 56](#56-a-dropped-db-contained-handlers-lock-ends-within-one-lease-of-its-last-statement)'s
  bound still applies to it.
- **Expected behaviour:** `transitions::a_dropped_transaction_is_not_reused` and
  `worker::a_claim_cut_off_by_shutdown_frees_its_tasks`. Both failed before the change. With
  it, the same stress test left no task locked in 60 shutdowns.

### 161. The overview tells a missing error from any exact one

- **Finding:** a failure group with no error and one whose error is `—` both showed `—`,
  although their links replay different tasks.
- **Source:** **(user)** approved the suggested fix.
- **Decision:** a missing error shows as a small "no error" label. An exact one, the empty
  one included, shows in the code style that the confirmation page already uses.
- **Expected behaviour:**
  `actions::the_overview_tells_a_missing_error_from_an_empty_or_dash_one`. On 2026-12-17, in
  headless Chrome, groups with no error, an empty one, `—` and `no error` all looked
  different.

### 162. The final registry delete has the same limits as every registry write

- **Finding:** the delete of a worker's registry row at shutdown had no timeouts on the
  server, although the README promises `stall_timeout` for every registry write. The
  scheduler stopped waiting after 0.5 s, but a delete blocked by a lock went on waiting, on a
  connection that the pool counted as free.
- **Source:** **(user)** approved the review's fix.
- **Decision:** the worker runs the delete in `bounded`, like its other registry writes.
  `store::remove_worker` is unchanged: a direct caller sets its own timeouts.
- **Trade-off:** a delete that misses the 0.5 s cut-off now rolls back. Before, it went
  through once the lock cleared. The stopped worker then stays listed, reads as lost after
  3 × `registry_interval` (45 s by default) and is pruned after 24 h. AdminUI.md §6.8 already
  described that. It affects only the display.
- **Expected behaviour:** `registry::a_blocked_delete_at_shutdown_ends_on_the_server`, which
  failed before the change.

### 163. The README does not promise a rollback once COMMIT is sent

- **Finding:** the README said that a dropped handler whose connection came from
  `SchedulerPool::acquire` rolls back. If `COMMIT` was already sent, PostgreSQL may still
  commit. Entry 160's change had added that sentence.
- **Source:** **(user)** approved corrected wording.
- **Decision:** the README and Concurrency.md say what happens in both cases. The behaviour
  is unchanged and safe: an effect and a completion in one transaction commit together or not
  at all.
- **Suggestion not taken:** telling the reader to check persisted state before retrying the
  effect. The scheduler does that: a done task is not released or run again.
- **Expected behaviour:**
  `worker::a_handler_dropped_during_its_commit_leaves_the_task_done`.

### 164. The recovery exercise writes each journal record in one go

- **Finding:** concurrent producers could join two records of `enqueued.jsonl` on one line.
  The passing run at `288c993` has 28 such lines, counting the blank ones. All 32,509 of its
  records are there, and the exercise counts from memory, so its result stands.
- **Source:** **(user)** approved the fix.
- **Also found:** records longer than 128 bytes were written in pieces, so one could be cut
  in two by another. That happened once in the `health.jsonl` of the run at `aab30b9`.
- **Decision:** each record and its newline go to the file in a single append. At the end,
  the exercise reads its journals back. It fails if a line is not one JSON object, or if the
  enqueues or receipts differ from what it counted.
- **Suggestion not taken:** a lock shared by the writers. One append is already whole on a
  local Linux disk, which is where the exercise runs.
- **Expected behaviour:** in `example-app/examples/recovery.rs`,
  `concurrent_journal_writers_keep_one_record_to_a_line`, which failed before the change, and
  `a_journal_with_a_joined_split_or_empty_line_is_refused`.
