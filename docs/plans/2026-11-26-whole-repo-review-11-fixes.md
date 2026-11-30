# Plan: Whole-Repo Review 11 Fixes and Pre-Release Decisions

- **Date:** 2026-11-26
- **Source:** `docs/reviews/whole-repo-review-11.md` (follow-up to `docs/reviews/whole-repo-review-10.md`, based on `3adb3f6fd4dd9847d0cc033df7ff5625af678791` plus uncommitted review-10 working-tree changes)
- **Status:** Approved (user approval recorded 2026-11-26; all four open decisions resolved below)

---

## 1. Goal, Scope, Non-Goals, and Assumptions

### Goal
Resolve all four release-blocking regressions (#1–#4), both should-fix issues (#5–#6), the three open verification/doc items, and—subject to explicit user approval—the CSRF hardening and breaking API finalization from `docs/reviews/whole-repo-review-11.md`, so `pg_task_scheduler` (and the unpublished `pg_task_scheduler_admin` / `example-app`) are ready for publication.

### Scope
- **Must fix (#1–#4):**
  1. Bulk replay stale error-filter and membership recheck after row locking (preserving rolling `id <= max_task_id` sweep).
  2. Server-side transaction bounds (`lock_timeout`, `statement_timeout`, `idle_in_transaction_session_timeout`) on single and bulk replay transactions (preserving independent bulk batch commits).
  3. Restore `orders` topic filtering in `example-app` outbox relay + DB test proving other-topic commands remain pending.
  4. Update documented `pg_task_admin` PostgreSQL role grants for all split relations and `DELETE` on `queue_task_errors`, verified by an automated smoke test executing under that exact role.
- **Should fix (#5–#6):**
  5. Share bulk error rendering between initial `POST /bulk` and Continue `POST /bulk` so a second failure preserves the durable `action_id` and Continue button.
  6. Decouple outbox cleanup's commit boundary from task retention in the worker runtime, and prevent an old pending outbox backlog from causing unbounded scans/timeouts.
- **Decisions (gated on user approval):**
  - Tighten `admin/src/csrf.rs` fallback to exact configured `public_origin` and reject unknown origins / missing headers on browser-authenticated writes.
  - Finalize breaking API changes: keep private `TaskLease` fields, `Operator::new() -> Option<Operator>`, `TaskError::cause() -> Option<...>`; additionally reject NUL in `Operator::new` and make `TaskLease::from_parts` `pub(crate)`.
- **Open items:**
  - Verify bulk replay `OFFSET 0` query plan on PostgreSQL 14 with normal planner settings (no `enable_seqscan = off`).
  - Share the production `CLAIM` SQL constant with `tests/performance.rs` to eliminate drift.
  - Update `docs/AdminUI.md` wording (§2.4 PHC salt+hash requirement; §1.6 current audit decision paragraph) and align matching `docs/SchedulerDesign.md` audit table wording.

### Non-Goals
- Changing the bulk rolling-sweep contract (`id <= max_task_id`, `ReviewDecisions.md` entry 85) to snapshot membership.
- Adding new admin UI roles, RBAC, or a second CSRF token mechanism (double-submit cookies / synchronizer tokens).
- Solving load-dependent timing sensitivity in unrelated integration tests (noted in review 11 verification as a separate open item).
- Publishing crates to crates.io or modifying historical entries in `docs/ReviewDecisions.md` / `docs/AdminUI.md`.

### Explicit Assumptions
- Both `pg_task_scheduler` and `pg_task_scheduler_admin` are still pre-publication at `0.1.0` (`admin` has `publish = false`), so in-place migration edits (if Option A is chosen for #6) and pre-release API refinements are still permissible unless the user has already shipped `0.1.0` internally.
- CI runs PostgreSQL 14 and 18 (`.github/workflows/ci.yml`), and the test database user (`postgres`) has privileges to `CREATE ROLE` / `DROP ROLE` for the admin-role smoke test.
- Local development runs PostgreSQL 18; PostgreSQL 14 plan verification runs in CI (or a local `postgres:14` container).

---

## 2. Code Evidence and Drift Check

Every file and line citation in `docs/reviews/whole-repo-review-11.md` was verified against the current working tree. **No line-number drift was found in any cited location**, and four additional subtle findings were uncovered:

| Item | Verified File & Lines | Confirmed Current Behaviour / Additional Findings |
| --- | --- | --- |
| #1 Bulk replay stale filter | `src/store/admin.rs:557-585` (`REPLAY_BATCH`), `660-682` (`run_batches`) | Single CTE locks `queue_tasks` `FOR UPDATE SKIP LOCKED` while evaluating `queue_task_errors` and `queue_admin_action_tasks` in the same statement snapshot. EPQ rechecks `queue_tasks` columns after lock wait, not the `EXISTS`/`NOT EXISTS` subqueries. |
| #2 Dropped replay lock | `src/queue.rs:306-329` (`replay`), `src/store/admin.rs:660-682` (`run_batches`) | Both open `conn.transaction(...)` with multiple statements (`UPDATE` then `DELETE FROM queue_task_errors`) and zero timeout bounds. `src/store/bounds.rs` already provides `SET_TIMEOUTS` / `set_timeouts` / `bounded`. |
| #3 Example relay topics | `example-app/src/outbox.rs:22-23`, `73-106`, `155-164`; `example-app/README.md:136-143` | `POLL` has no `WHERE o.topic = 'orders'`. Unit test `relay_uses_the_pending_relation_contract` (line 155) pins the exact `POLL` SQL string and must be updated alongside `POLL`. |
| #4 Admin role grants | `admin/README.md:237-266`; `src/store/workers.rs:299-320`; `src/store/inspect.rs:83-99`; `src/queue.rs:319-325`; `migrations/0001_...` & `0003_...` | Missing `SELECT` on **six** split relations: `queue_task_payloads`, `queue_task_errors`, `queue_worker_statuses`, `queue_worker_labels`, `queue_worker_errors`, `queue_worker_queue_finishes`. Missing `DELETE` on `queue_task_errors`. Also `queue_admin_actions_text_present` calls `queue_is_nonblank(text)` (`0001:30`, `0003:20`), not listed next to `queue_is_identifier(text)`. Line 240 still hardcodes "eight tables". |
| #5 Continue error page | `admin/src/actions.rs:346-371` (`bulk_run`), `375-427` (`resume`) | `bulk_run` renders `ResultPage` with `action_id` and `failure: Some(...)` on `resume_bulk` error; `resume` line 426 calls `db_fail(state, e)`, dropping `action_id`. |
| #6 Outbox cleanup stall | `src/store/maintenance.rs:101-111`, `142-183`; `src/runtime/worker.rs:1157-1166`; `migrations/0001_...:180-204` | **Contract drift found:** `store::cleanup`'s rustdoc (`maintenance.rs:145`) says batches commit separately, but `worker.rs:1162` wraps the whole `store::cleanup` call in one `bounded(...)` transaction—so an outbox timeout rolls back all three task deletes. `CLEANUP_OUTBOX` scans `queue_outbox_created_idx` and filters `NOT EXISTS (queue_outbox_pending)` *before* `LIMIT`. |
| CSRF guard | `admin/src/csrf.rs:27-50`; `admin/src/lib.rs:101,156`; `admin/src/bin/pg-task-admin/config.rs:44,240` | `Origin` fallback strips either `http://` or `https://` against `Host`; missing both `Sec-Fetch-Site` and `Origin` returns `true`. |
| Breaking API | `src/models.rs:473-519` (`TaskLease`), `admin/src/lib.rs:29-44` (`Operator`), `src/error.rs:165-179` (`TaskError`), `tests/transitions.rs:797` | Private `TaskLease` fields, `Operator::new -> Option`, and `TaskError::cause -> Option` are already in the working tree. `Operator::new` does **not** yet reject `'\0'`. `TaskLease::from_parts` is still `#[doc(hidden)] pub fn` and is called externally by `tests/transitions.rs:797` (`wrong_worker_cannot_complete`). |
| Open items | `tests/performance.rs:15-56` (`CLAIM`), `228-297` (`replay_matching_uses_failed_name_index`); `src/store/claim.rs:54-81`; `docs/AdminUI.md:153-189,282-306`; `docs/SchedulerDesign.md:177-190` | `tests/performance.rs` duplicates `CLAIM` verbatim. `replay_matching_uses_failed_name_index` sets `enable_seqscan = off` and never runs `ANALYZE queue_task_errors`. `AdminUI.md` §1.6 Decision paragraph still says single actions write membership rows (only the trailing Review 10 note contradicts it); `SchedulerDesign.md:177` has the same stale sentence. |

---

## 3. Alternatives Considered and Trade-offs

### 3.1 Finding #6: Outbox Cleanup Against Old Pending Backlogs

Commit-boundary decoupling in `worker.rs` is unambiguous: run task cleanup and outbox cleanup (or each of the 4 cleanup statements) in separate `bounded(...)` transactions, and log/count an outbox cleanup error without failing or rolling back task deletes.

For the outbox scan itself, three options were evaluated:

| Option | Design | Pros | Cons / Risks |
| --- | --- | --- | --- |
| **A. Bounded window scan with cursor (Recommended default — zero schema change)** | In `CLEANUP_OUTBOX`, first take a bounded window of at most `batch_size` rows from `queue_outbox_created_idx` (`WHERE created_at < cutoff AND (created_at, id) > ($cursor)` `ORDER BY created_at, id LIMIT $batch`), then delete only those rows in the window with `NOT EXISTS (queue_outbox_pending)` (`FOR UPDATE SKIP LOCKED`), returning `(deleted_count, window_count, last_created_at, last_id)`. `retention_pass` advances the cursor across batches within a pass until `window_count < batch_size` (and bounds per-pass scans or respects `cancel`). | **Zero migration/schema change**; **zero extra write/index cost** on outbox publish; **zero change to relay contract or DB grants**; every SQL statement inspects at most `batch_size` rows and can never time out on a 100k+ pending backlog. | Scanning past `N` old pending rows takes `ceil(N / batch_size)` bounded index probes per retention cycle (fast—a few ms per 1,000 rows—but linear in old pending rows). Stateless direct `store::cleanup` without a cursor only scans the oldest `batch_size` rows unless a cursor-bearing helper (e.g. `store::cleanup_outbox_after` or internal cursor loop) is used. |
| **B. Indexed settled relation (`queue_outbox_published`)** | Add `queue_outbox_published (outbox_id BIGINT PRIMARY KEY REFERENCES queue_outbox ON DELETE CASCADE, published_at queue_timestamptz NOT NULL)` with index `(published_at, outbox_id)`. Populate via `AFTER DELETE` trigger on `queue_outbox_pending` (preserving relay `DELETE` SQL) or explicit relay `INSERT`. Cleanup scans `queue_outbox_published` directly. | Strictly `O(batch_size)` even with 10M old pending rows; stateless `store::cleanup` works without a cursor; stays 6NF; aligns retention clock with publish time (`Retention::outbox_published`). | Schema edit to `0001`; extra table + index write on every publish; **trigger pitfall**: an `AFTER DELETE` trigger on `queue_outbox_pending` also fires on `ON DELETE CASCADE` from `queue_outbox`, so it must guard `IF EXISTS (SELECT 1 FROM queue_outbox WHERE id = OLD.outbox_id)` (or relay must insert explicitly, breaking relay contract); relay DB role needs `INSERT` grant on the new table. |
| **C. Nullable `queue_outbox.published_at` + partial index** | Revert `queue_outbox_pending` split; index `(published_at, id) WHERE published_at IS NOT NULL`. | Simplest query plan. | Reverses review 10's 6NF decision (entry 89) and breaks the `queue_outbox_pending` relay contract. Rejected. |

**Recommendation:** **Option A** (separate commit boundaries + bounded-window cursor scan) as the minimal, zero-schema-risk fix, **unless** the user expects very large (millions) permanently-stuck pending outbox backlogs and prefers **Option B** (indexed settled relation with cascade-safe trigger). Flagged in §8 Open Decisions.

### 3.2 CSRF Guard Hardening (`admin/src/csrf.rs`)

| Option | Rule for Unsafe Methods (`POST`, `PUT`, `PATCH`, `DELETE`) | Pros | Cons / Operational Impact |
| --- | --- | --- | --- |
| **A. Strict `Sec-Fetch-Site` OR exact `public_origin` (Recommended for general embeddings)** | 1. If `Sec-Fetch-Site` is present: allow only `same-origin` or `none`.<br>2. Else if `Origin` is present: allow **only** if `public_origin == Some(origin)` (drop scheme-agnostic `http(s)://{Host}` fallback).<br>3. Else (both absent): **reject (403)** on browser-authenticated writes (all routes, or routes carrying Basic/cookie/trusted-header auth). | Closes both cross-scheme (`http://` → `https://`) and header-stripping bypasses; aligns with OWASP Fetch Metadata + exact-origin guidance; no reliance on spoofable/scheme-less `Host`. | Requires setting `public_origin` for older browsers or proxies that strip `Sec-Fetch-Site`. Breaks headerless `curl`/`scripts` calling `/api/*` unless they pass `Origin: <public_origin>` or `Sec-Fetch-Site: none` (or use Option B below). |
| **B. Strict on HTML forms + browser-authenticated requests; opt-in or headerless exception only for non-browser API** | Same rules 1 & 2 everywhere. On rule 3 (both headers absent): reject `403` on all HTML form routes AND on any `/api/*` request with `Cookie` or `Authorization: Basic` (browser-ambient credentials); allow missing headers only on `/api/*` when neither `Cookie` nor `Authorization: Basic` is present (e.g. non-browser token / custom auth layer). | Protects every browser-authenticated write (both `with_basic_auth` and proxy-cookie `with_trusted_header`) while keeping non-browser API callers with custom bearer auth working. | Note: `with_trusted_header` behind an authenticating proxy may strip the browser's `Cookie` header before forwarding to `pg-task-admin`! If the proxy strips `Cookie`, checking `Cookie` presence would falsely classify a browser request as non-browser. Therefore **Option A (uniform reject when both absent)** is safer for `with_trusted_header`. |
| **C. Keep scheme-agnostic `Host` fallback when `public_origin` is `None`** | Only tighten `public_origin` when set. | No config change for local HTTP dev. | Leaves review 11's cross-scheme and missing-header risks open. Rejected for general embeddings. |

**Recommendation:** **Option A** (uniformly require `Sec-Fetch-Site: same-origin|none`, or exact `Origin == public_origin` when `Sec-Fetch-Site` is absent; reject 403 when both are absent; validate `public_origin` format at config load). Document clearly that CLI scripts calling `/api/*` must send `Origin: <public_origin>` (or `Sec-Fetch-Site: none`). Note: in local development without a proxy, modern browsers always send `Sec-Fetch-Site: same-origin` on `http://localhost` / `http://127.0.0.1` (potentially trustworthy origins), so local dev continues to work without setting `public_origin`!

### 3.3 Breaking API Changes & `TaskLease::from_parts`

- **Keep:** Private `TaskLease` fields with accessors, `Operator::new(String) -> Option<Operator>`, `TaskError::cause() -> Option<...>`.
- **Add:** Reject `'\0'` in `Operator::new` (aligned with `IdentifierError::ContainsNul`, preventing PostgreSQL text errors after auth succeeds).
- **Visibility of `TaskLease::from_parts`:**
  - *Selected:* Change `pub fn from_parts` → `pub(crate) fn from_parts`. Move `tests/transitions.rs::wrong_worker_cannot_complete` into an in-crate `#[cfg(test)]` test in `src/store/transitions.rs` (or rewrite the external integration test to use a second worker's real claimed lease on another task? No — testing wrong `worker_id` with the same `task_id` + `lock_token` specifically tests the `locked_by` predicate in isolation, which requires constructing a mismatched lease and therefore belongs in a `#[cfg(test)]` unit test inside `src/store/transitions.rs` or behind a non-public helper).
  - *Alternative rejected:* Keep `#[doc(hidden)] pub fn from_parts` (allows downstream callers to forge arbitrary leases) or add a Cargo feature `test-util` (unnecessary public feature surface).

### 3.4 Sharing `CLAIM` SQL with Plan Tests (Open Item 2)

- **Option A (Recommended for minimal diff):** Expose `#[doc(hidden)] pub const CLAIM: &str` in `src/store/claim.rs` and re-export in `src/store/mod.rs`, matching `REPLAY_BATCH`, `CANCEL_BATCH`, `CLEANUP_CANCELLED`, and `REAP`, and import `store::CLAIM` in `tests/performance.rs`.
- **Option B (Zero public surface):** Move all SQL plan tests that reference internal query constants into an in-crate `#[cfg(test)]` module (requires duplicating or sharing `TestDb` setup inside `src/`). Better deferred if the team later addresses review 10 #11 across all `#[doc(hidden)]` constants at once.

---

## 4. Ordered, Independently Verifiable Implementation Tasks

### Dependency Graph & Ordering

```text
Task 1 (Bulk replay stale filter + READ COMMITTED recheck)
  └──► Task 2 (Replay transaction timeouts: single + bulk)
         └──► Task 9 (PG14/18 OFFSET 0 plan check on actual replay SQL + share CLAIM SQL)

Task 3 (Example relay `orders` topic filter)               [Independent]
Task 4 (Admin role grants + role smoke test)               [After Task 2 so smoke test covers bounded replay]
Task 5 (Admin Continue POST shared error rendering)        [Independent]
Task 6 (Outbox cleanup split commit + bounded cursor — Option A) [Independent]
Task 7 (CSRF guard tightening — Option A)                  [Independent]
Task 8 (Breaking API finalization: Operator NUL + from_parts; stay 0.1.0) [Independent]
Task 10 (Docs: AdminUI.md, SchedulerDesign.md, ReviewDecisions.md, Changelog) [Last]
```

---

### Task 1: Fix bulk replay stale error filter and membership recheck (Must fix #1)
- **Target files:** `src/store/admin.rs`, `tests/bulk.rs`
- **Changes:**
  1. Split `REPLAY_BATCH` into two statements run inside each batch transaction in `run_batches`:
     - **Statement 1 (`REPLAY_BATCH_LOCK` or `REPLAY_BATCH`):** Lock up to `BULK_BATCH` candidate `queue_tasks` rows (`id <= $5`, `task_name = $1`, optional `queue = $2`, `status IN ('dead', 'cancelled')`, error filter `$3`/`$4` with `OFFSET 0` on `exact`, `NOT EXISTS` in `queue_admin_action_tasks`, `LIMIT $7 FOR UPDATE SKIP LOCKED`), returning candidate `id`s.
     - **Statement 2 (`REPLAY_BATCH_APPLY`):** Given locked candidate `id = ANY($1)`, recheck in a fresh `READ COMMITTED` snapshot: `status IN ('dead', 'cancelled')`, the error filter against `queue_task_errors`, and `NOT EXISTS` in `queue_admin_action_tasks`; then in CTEs `UPDATE queue_tasks`, `INSERT INTO queue_admin_action_tasks`, `DELETE FROM queue_task_errors WHERE task_id IN (SELECT id FROM replayed)` (already post-lock fresh snapshot, saving a third statement!), and `pg_notify('queue_available', '')`.
  2. Explicitly run the batch transaction at `READ COMMITTED` (`conn.build_transaction().read_committed().run(...)`) so Statement 2 always obtains a fresh snapshot even if session `default_transaction_isolation` is `repeatable read`.
  3. Preserve rolling sweep `id <= max_task_id` cutoff.
  4. Stopping condition in `run_batches`: treat `locked_count < BULK_BATCH` as `ShortBatch` (if `locked_count == 0`, skip Statement 2 immediately). If `locked_count == BULK_BATCH` and `replayed == 0`, guard against spinning by checking `started.elapsed() >= budget` (yielding `BudgetSpent` once budget expires; next batch gets a fresh snapshot anyway).
  5. Update `tests/bulk.rs` with a concurrency regression test reproducing a `Missing` (and `Exact`) sweep racing with a concurrent failure/error insert on a locked task row.
- **Acceptance criteria:**
  - A `Missing` bulk replay sweep whose candidate scan precedes a concurrent failure writing `queue_task_errors` does **not** replay that task after locking it; the task stays `dead` with its error intact and no `queue_admin_action_tasks` row is inserted.
  - An `Exact("old")` bulk replay does not replay a task whose error changed to `"new"` before the lock.
  - A task already recorded in `queue_admin_action_tasks` by a concurrent `resume_bulk` of the same action is not replayed twice.
  - Rolling sweep `id <= max_task_id` behaviour and all existing `tests/bulk.rs` tests continue to pass.

### Task 2: Bound single and bulk replay transactions against abandoned locks (Must fix #2)
- **Target files:** `src/queue.rs`, `src/store/admin.rs`, `src/store/bounds.rs` (reuse existing `set_timeouts`), `tests/bulk.rs`, `tests/admin_audit.rs` (or `tests/transitions.rs`)
- **Changes:**
  1. Define a transaction bound constant (e.g. `pub(crate) const REPLAY_TIMEOUT: Duration = Duration::from_secs(30);`, matching `materialize_due_jobs`'s 30 s bound) and call `crate::store::bounds::set_timeouts(conn, REPLAY_TIMEOUT).await?` as the **first** statement inside:
     - each bulk replay batch transaction in `src/store/admin.rs::run_batches` (already guaranteed autocommit via `require_autocommit`), preserving independent per-batch commits;
     - `src/queue.rs::replay` **when top-level** (`AnsiTransactionManager::transaction_manager_status_mut(conn).transaction_depth()?.is_none()`), matching `materialize_due_jobs` so a nested call inside a caller's transaction does not shorten the caller's outer `idle_in_transaction_session_timeout` (document this in `queue::replay` rustdoc).
  2. `set_timeouts` sets transaction-local `lock_timeout`, `statement_timeout`, and `idle_in_transaction_session_timeout` while keeping any stricter non-zero host setting.
  3. Update `admin/README.md` / `docs/Concurrency.md` timeout notes for replay transactions.
- **Acceptance criteria:**
  - Dropping a `queue::replay` future while its `DELETE FROM queue_task_errors` (or row lock) is blocked results in PostgreSQL terminating the idle-in-transaction session within the bound (tested deterministically with a stricter session timeout like `200ms`), releasing the `queue_tasks` row lock so another transaction can lock/update the task immediately thereafter.
  - Dropping a `resume_bulk` (replay) future mid-batch releases the batch's locked rows within the bound, while any previously committed batch remains committed.
  - Strict host timeouts (`lock_timeout`, `statement_timeout`, `idle_in_transaction_session_timeout` < 30s) are preserved, and after a normal replay completes, session timeouts remain unchanged on the connection.

### Task 3: Restore `orders` topic filter in example-app outbox relay (Must fix #3)
- **Target files:** `example-app/src/outbox.rs`
- **Changes:**
  1. Restore `WHERE o.topic = 'orders'` in `POLL` (`SELECT o.id, o.command_key, o.topic, o.payload FROM queue_outbox_pending p JOIN queue_outbox o ON o.id = p.outbox_id WHERE o.topic = 'orders' ORDER BY p.outbox_id LIMIT $1 FOR UPDATE OF p SKIP LOCKED`).
  2. Update `relay_uses_the_pending_relation_contract` unit test to assert the `WHERE o.topic = 'orders'` filter.
  3. Add a database-backed integration test in `example-app/src/outbox.rs` (`other_topic_commands_remain_pending`) inserting an `orders` command and a non-`orders` command (e.g. topic `'billing'` with non-`OrderPlaced` JSON payload), running the relay, and asserting the `orders` command is published while the `'billing'` command remains in `queue_outbox_pending` and is not inserted into `outbox_rejected`.
- **Acceptance criteria:**
  - `cargo test --locked --manifest-path example-app/Cargo.toml` passes, including the new topic-isolation test.
  - Relay behaviour matches `example-app/README.md:139-140` ("it handles only the `orders` topic").

### Task 4: Fix documented admin role grants and add role smoke test (Must fix #4)
- **Target files:** `admin/README.md`, `admin/tests/role_grants.rs` (new integration test file)
- **Changes:**
  1. Update the SQL recipe in `admin/README.md:237-266`:
     - Functions: `GRANT EXECUTE ON FUNCTION queue_is_identifier(text), queue_is_nonblank(text) TO pg_task_admin;`
     - Page `SELECT` grants: add `queue_task_payloads`, `queue_task_errors`, `queue_worker_statuses`, `queue_worker_labels`, `queue_worker_errors`, `queue_worker_queue_finishes` alongside the existing 8 tables (14 tables total; remove hardcoded "eight tables" wording or update to match).
     - Action write grants: add `GRANT DELETE ON queue_task_errors TO pg_task_admin;` for single and bulk replay.
     - Keep `cron` grants (`scheduler_jobs`, `scheduler_job_cursors`, `scheduler_job_pauses`).
  2. Create `admin/tests/role_grants.rs` that:
     - Creates a scratch schema, applies migrations `0001`–`0003`, seeds tasks (queued, running, done, dead with `queue_task_errors`, cancelled), worker registry rows (with status, label, error, queues, queue finishes, task names), a paused queue, and (under `#[cfg(feature = "cron")]`) a schedule job.
     - Creates a fresh non-superuser role `pgts_admin_<uuid>` (with `LOGIN` and no other memberships), grants **only** the exact grants from `admin/README.md` (extracting or mirroring them verbatim, with a comment/check keeping them in sync), connects a pool **as that role**, and runs an end-to-end HTTP smoke test through the admin router covering:
       - `GET /overview`, `/workers`, `/queued`, `/running`, `/completed`, `/failed`, `/cancelled`, `/tasks/:id`, `/api/tasks/:id`, `/bulk?action=replay...`, `/bulk?action=cancel...`
       - `POST /tasks/:id/cancel`, `POST /tasks/:id/replay` (task with error row), `POST /api/tasks/:id/replay`, `POST /bulk` (bulk cancel + bulk replay with `Exact` and `Missing` filters + Continue), `POST /queues/pause`, `POST /queues/resume`
       - Under `#[cfg(feature = "cron")]`: `GET /api/jobs`, `POST /api/jobs/:id/pause`, `POST /api/jobs/:id/resume`, `DELETE /api/jobs/:id`
     - Also tests a read-only role (SELECT grants only) confirming pages return 200 and a write fails cleanly with permission error (500/error page, no panic).
     - Cleans up schema and `DROP ROLE` reliably (even via drop guard or explicit cleanup).
- **Acceptance criteria:**
  - Every page read and every action succeeds (200/204/303) under the documented non-superuser `pg_task_admin` role with default features and `--all-features`.
  - Removing any newly added grant causes the smoke test to fail.

### Task 5: Share bulk failure rendering on Continue POST (Should fix #5)
- **Target files:** `admin/src/actions.rs`, `admin/tests/actions.rs`
- **Changes:**
  1. Extract a helper `fn bulk_failure(state: &AppState<impl SchedulerPool>, p: &BulkParams, action: &BulkAction, action_id: i64, e: SchedulerError) -> Response` in `admin/src/actions.rs` rendering `ResultPage` with `db_status(&e)`, `action_id`, `affected: None`, `budget_spent: false`, `failure: Some(e.to_string())`.
  2. Use `bulk_failure` in both `bulk_run` (`actions.rs:356-371`) and `resume` (`actions.rs:426`).
  3. Verify `admin/templates/bulk_result.html` renders the Continue form with hidden `action_id` cleanly on repeated failures.
  4. Add integration test `a_failed_continue_still_offers_continue` in `admin/tests/actions.rs`: trigger a failure on initial `POST /bulk`, post Continue while the failure condition is still active, assert the error status + `bulk_result` page preserves the same `action_id` and Continue button, then clear the failure and post Continue again to complete the single audit action.
- **Acceptance criteria:**
  - A second (and Nth) failure on Continue renders the bulk result error page with the original `action_id` and Continue form, never the generic error page.
  - Retrying Continue after the transient failure clears completes the exact same audit action (`queue_admin_actions` still has 1 row).

### Task 6: Decouple outbox cleanup commit boundary and bound scan against old pending backlog (Should fix #6 — Approved Option A)
- **Target files:** `src/store/maintenance.rs`, `src/runtime/worker.rs`, `tests/maintenance.rs`, `tests/performance.rs`, `tests/worker.rs`
- **Changes (Approved Option A — bounded-window cursor + separate commit boundaries, no schema change):**
  1. **Commit boundary in `worker.rs::retention_pass`:**
     - Split `retention_pass` so task retention deletes (`done`, `dead`, `cancelled`) and outbox cleanup run in separate `bounded(&mut conn, config.stall_timeout, ...)` transactions (or run each of the 4 statements in its own `bounded` transaction via internal helpers `cleanup_tasks_batch` + `cleanup_outbox_batch`).
     - If outbox cleanup fails (e.g., timeout or `ACCESS EXCLUSIVE` lock on `queue_outbox`), log and increment `pg_task_scheduler_cleanup_failures_total` without rolling back task deletes or aborting the task-retention drain loop!
  2. **Bounded scan in `src/store/maintenance.rs`:**
     - Replace `CLEANUP_OUTBOX` with a two-step CTE that bounds the `queue_outbox_created_idx` scan **first**:
       ```sql
       WITH scanned AS (
           SELECT o.id, o.created_at
           FROM queue_outbox AS o
           WHERE o.created_at < now() - $1::interval
             AND ($3::timestamptz IS NULL OR (o.created_at, o.id) > ($3, $4))
           ORDER BY o.created_at ASC, o.id ASC
           LIMIT $2
       ), doomed AS (
           SELECT s.id
           FROM scanned AS s
           WHERE NOT EXISTS (SELECT 1 FROM queue_outbox_pending p WHERE p.outbox_id = s.id)
       ), locked AS (
           SELECT o.id
           FROM queue_outbox AS o
           JOIN doomed AS d ON d.id = o.id
           FOR UPDATE OF o SKIP LOCKED
       ), deleted AS (
           DELETE FROM queue_outbox AS o
           USING locked AS l
           WHERE o.id = l.id
           RETURNING o.id
       )
       SELECT
           (SELECT count(*) FROM deleted) AS deleted,
           (SELECT count(*) FROM scanned) AS scanned,
           (SELECT max(created_at) FROM scanned) AS last_created_at,
           (SELECT id FROM scanned ORDER BY created_at DESC, id DESC LIMIT 1) AS last_id
       ```
       *(Note: Verify `EXPLAIN` confirms `scanned` uses `queue_outbox_created_idx` with `Limit` directly over the `Index Scan`, and `locked` probes `queue_outbox_pkey` without a `Seq Scan`. Also verify `queue_outbox_pending` recheck: because `queue_outbox_pending` rows are only inserted at outbox creation and deleted on publish, a row without a pending row never becomes pending again, so `NOT EXISTS` cannot go stale in the unsafe direction!)*
     - In `retention_pass`, carry `outbox_cursor: Option<(DateTime<Utc>, i64)>` across loop iterations within a pass while `scanned == batch_size`, resetting to `None` on the next `reaper_interval` tick (or wrap around).
     - Keep public `store::cleanup(conn, &retention)` signature unchanged; have it advance the bounded window cursor internally until either `batch_size` rows are deleted, `scanned < batch_size`, or a bounded step limit is reached (or advance one bounded window per call — document clearly!). *Note:* Advancing in bounded windows inside `store::cleanup` when called directly? Better: `store::cleanup` runs one bounded step or loops with a cursor; wait—if a direct caller has 100k pending rows and calls `store::cleanup` in a single statement/call, looping inside `store::cleanup` would still do 100 queries on one call; running one bounded window per call would return `outbox = 0` on the first call. Therefore, exposing a small cursor or documenting that `retention_pass` drives the cursor while `store::cleanup` runs one bounded batch (or choosing **Option B** if stateless `O(batch)` for direct callers is required) should be confirmed in Open Decisions §8!
  3. **Tests:**
     - `tests/worker.rs`: `outbox_cleanup_timeout_or_lock_does_not_roll_back_task_deletes` — hold `ACCESS EXCLUSIVE` on `queue_outbox` (or inject timeout), run `retention_loop`, assert expired `done`/`dead`/`cancelled` tasks are still deleted and committed.
     - `tests/maintenance.rs` & `tests/performance.rs`: seed e.g. 5,000 old pending outbox rows + 50 old published outbox rows behind them; assert `EXPLAIN` shows `Limit` directly over `queue_outbox_created_idx` (never scanning all 5,000 rows in one batch) and assert `retention_pass` deletes all 50 published rows while leaving all 5,000 pending rows untouched.
- **Acceptance criteria:**
  - Task deletes commit independently of outbox cleanup; a failing/timed-out outbox delete never rolls back task deletes.
  - A single outbox cleanup statement never scans more than `batch_size` rows regardless of pending backlog size.
  - Published outbox rows behind an old pending backlog are still deleted cleanly.

### Task 7: Tighten CSRF guard (Approved Decision D1 — Option A)
- **Target files:** `admin/src/csrf.rs`, `admin/src/lib.rs`, `admin/src/bin/pg-task-admin/config.rs`, `admin/README.md`, `admin/tests/auth.rs`, `admin/tests/actions.rs`, `admin/tests/api.rs`
- **Changes (Approved Option A):**
  1. Update `csrf::allowed(h, public_origin)`:
     - If `Sec-Fetch-Site` is present: return `site == "same-origin" || site == "none"`.
     - Else if `Origin` is present: return `public_origin.is_some() && public_origin == Some(origin)` (remove scheme-agnostic `Host` fallback).
     - Else (both absent): return `false`.
  2. Validate `public_origin` in `AdminConfig` / standalone `config.rs` (when `Some`, must start with `http://` or `https://`, contain no trailing `/`, path, query, or fragment).
  3. Update existing integration tests in `admin/tests/{auth,actions,api}.rs` that send POST/DELETE without `Sec-Fetch-Site`/`Origin` to explicitly send `Sec-Fetch-Site: same-origin` or `Origin: <public_origin>` (testing real browser behaviour), and add negative tests for:
     - `Origin: http://host` against `public_origin = https://host` → `403`
     - `Origin: https://host` with `public_origin = None` (and no `Sec-Fetch-Site`) → `403`
     - Both `Sec-Fetch-Site` and `Origin` absent on `POST` and `DELETE` → `403`
     - `Origin: https://admin.example.com` matching `public_origin` → passes
     - `Sec-Fetch-Site: same-origin` / `none` → passes even when `public_origin` is `None`
     - Safe methods (`GET`, `HEAD`, `OPTIONS`) with neither header → pass
  4. Document the stricter requirement in `admin/README.md` and `docs/AdminUI.md` §2.8 (including `curl`/script guidance).
- **Acceptance criteria:**
  - All positive and negative CSRF unit/integration tests pass.
  - Unknown origins, scheme mismatches, and headerless unsafe writes are rejected with `403 cross-site request rejected`.

### Task 8: Finalize breaking API changes (Approved Decision D2 — remain at 0.1.0)
- **Target files:** `admin/src/lib.rs`, `admin/src/auth.rs`, `src/models.rs`, `src/store/transitions.rs`, `tests/transitions.rs`
- **Changes:**
  1. `admin/src/lib.rs`: Update `Operator::new(name: String) -> Option<Operator>` to reject NUL: `(!name.contains('\0') && !name.trim().is_empty()).then_some(Operator(name))`. Update rustdoc and add unit tests in `admin/src/lib.rs` and `admin/tests/auth.rs` verifying NUL is rejected in `Operator::new`, `with_basic_auth`, and `with_trusted_header`.
  2. `src/models.rs`: Change `TaskLease::from_parts` from `#[doc(hidden)] pub fn from_parts` to `pub(crate) fn from_parts`.
  3. `tests/transitions.rs`: Move `wrong_worker_cannot_complete` (line 793, the sole external caller of `TaskLease::from_parts`) into a `#[cfg(test)]` test inside `src/store/transitions.rs` (or a `pub(crate)` test helper — note: running it inside `src/store/transitions.rs` as a `#[tokio::test]` requires `DATABASE_URL` and a minimal scratch schema helper, OR verify whether `wrong_worker_cannot_complete` can be tested externally without `from_parts`: actually, you cannot construct a lease with task A's `id`/`lock_token` and worker B's `worker_id` without `from_parts`, so moving that single test into `src/store/transitions.rs` under `#[cfg(test)]` is clean and keeps the invariant tested!).
  4. Verify `TaskLease` fields stay private with accessors and `TaskError::cause()` returns `Option<&(dyn Error + Send + Sync + 'static)>`.
- **Acceptance criteria:**
  - `Operator::new("ops\0x".into())` returns `None`; `with_basic_auth` rejects usernames containing `'\0'`; `with_trusted_header` returns 401 for NUL-containing headers.
  - Downstream crates / integration tests cannot call `TaskLease::from_parts` (verified by compilation check; `src/` unit test still proves wrong-worker fencing returns `LostOwnership`).

### Task 9: Open items — PG14 `OFFSET 0` plan check & share production `CLAIM` SQL
- **Target files:** `src/store/claim.rs`, `src/store/mod.rs`, `src/store/admin.rs`, `tests/performance.rs`
- **Changes:**
  1. Export `#[doc(hidden)] pub const CLAIM: &str` from `src/store/claim.rs` (re-exported in `src/store/mod.rs`), delete the duplicated `const CLAIM` in `tests/performance.rs:24-50`, and use `store::CLAIM` directly.
  2. Update `tests/performance.rs::replay_matching_uses_failed_name_index` to:
     - Exercise the actual production replay candidate lock SQL (`store::REPLAY_BATCH_LOCK` / `REPLAY_BATCH`) under **normal planner settings** (remove `SET enable_seqscan = off`), with `ANALYZE queue_tasks; ANALYZE queue_task_errors; ANALYZE queue_admin_action_tasks;` and realistic row distribution (e.g., 20,000 `done` rows + 5,000 `dead` rows across 50 task names).
     - Assert `queue_tasks_failed_name_idx` and `queue_task_errors_pkey` are used with no `Seq Scan on queue_tasks` or `Seq Scan on queue_task_errors`.
     - Check custom and generic plans (`force_custom_plan`, `force_generic_plan`) on **both PostgreSQL 14 and PostgreSQL 18** (via CI matrix or local PG14 container) before deciding whether `OFFSET 0` stays permanently.
- **Acceptance criteria:**
  - `tests/performance.rs` contains zero duplicated copy of `CLAIM`.
  - `replay_matching_uses_failed_name_index` passes with normal planner settings (no `enable_seqscan = off`) on both PostgreSQL 14 and PostgreSQL 18.

### Task 10: Documentation updates (Open item 3 + review 11 decisions)
- **Target files:** `docs/AdminUI.md`, `docs/SchedulerDesign.md`, `docs/Concurrency.md`, `docs/ReviewDecisions.md`, `admin/README.md`, `README.md` (and `CHANGELOG.md` if present/created)
- **Changes:**
  1. `docs/AdminUI.md` §2.4: explicitly state that an argon2id PHC string must include **both salt and hash output** (a PHC string missing either is rejected at load as `AuthConfigError::InvalidHash`).
  2. `docs/AdminUI.md` §1.6: update the current **Decision** paragraph itself so it states that single actions carry `task_id` (`affected = 1`, no membership row) and `queue_admin_action_tasks` membership rows are bulk-only (keep the historical Review 09/10 change pointers intact).
  3. `docs/SchedulerDesign.md:177-190`: update the `queue_admin_actions` / `queue_admin_action_tasks` table description to match (single action carries `task_id`; membership rows are bulk-only).
  4. `docs/Concurrency.md` & `docs/AdminUI.md`: document replay transaction timeouts, outbox cleanup separate commit boundary, and the decided CSRF rules.
  5. `docs/ReviewDecisions.md`: add Review 11 entries recording each decision, rationale, and test name (keeping historical PG13 / old bulk API entries with their existing change pointers).
- **Acceptance criteria:**
  - No contradiction between current-behaviour paragraphs in `AdminUI.md`, `SchedulerDesign.md`, `Concurrency.md`, `admin/README.md`, and code.

---

## 5. Test Strategy and Verification Commands

### Named Automated Tests to Add / Update

| Area | File & Test Name | Kind | What It Proves |
| --- | --- | --- | --- |
| #1 Bulk replay race | `tests/bulk.rs::bulk_replay_missing_skips_task_that_acquired_error_before_lock` | Concurrency / negative | Lock task row in Tx1, start `Missing` bulk replay in Tx2 (blocks on lock or races with error insert); Tx1 inserts `queue_task_errors` and commits; Tx2 must NOT replay that task. |
| #1 Bulk replay race | `tests/bulk.rs::bulk_replay_exact_skips_task_whose_error_changed_before_lock` | Concurrency / negative | Same pattern for `Exact("old")` changed to `"new"` before lock. |
| #1 Bulk replay race | `tests/bulk.rs::bulk_replay_rechecks_membership_after_lock` | Concurrency / edge | Task recorded in `queue_admin_action_tasks` concurrently before lock is skipped without PK violation or double replay. |
| #2 Dropped replay | `tests/admin_audit.rs::dropped_replay_releases_task_lock_within_timeout` | Failure / timeout | Hold lock on `queue_task_errors` (or `queue_tasks` / trigger delay), set strict session `idle_in_transaction_session_timeout` + `statement_timeout` (e.g. 200ms), drop `queue::replay` future mid-flight, release blocker, assert task lock is free within timeout + margin. |
| #2 Dropped bulk replay | `tests/bulk.rs::dropped_bulk_replay_releases_locks_and_keeps_prior_batches` | Failure / timeout | 501 tasks: commit batch 1 (500), block batch 2, drop `resume_bulk` future, assert batch 2 locks clear within timeout while batch 1 stays committed and resumable. |
| #2 Host timeout preservation | `tests/admin_audit.rs::replay_keeps_stricter_host_timeouts_and_restores_session` | Edge | Verify stricter host settings are respected and transaction-local bounds do not leak after commit. |
| #3 Example relay | `example-app/src/outbox.rs::tests::other_topic_commands_remain_pending` | Positive / negative | `orders` valid row published, `orders` invalid row rejected, `billing` row remains in `queue_outbox_pending` and absent from `outbox_rejected`. |
| #4 Admin role | `admin/tests/role_grants.rs::documented_admin_role_runs_all_pages_and_actions` | Integration smoke | Non-superuser role with exact `admin/README.md` grants succeeds on every GET page/API and every POST/DELETE action (default + `cron`). |
| #4 Read-only role | `admin/tests/role_grants.rs::select_only_role_views_pages_and_cannot_mutate` | Negative | SELECT-only subset reads overview/workers/task detail and fails mutation cleanly. |
| #5 Continue retry | `admin/tests/actions.rs::a_failed_continue_still_offers_continue` | Failure / recovery | Initial bulk POST fails → Continue POST fails → response keeps same `action_id` and Continue button → next Continue succeeds with 1 audit row. |
| #6 Outbox cleanup | `tests/worker.rs::outbox_cleanup_failure_does_not_roll_back_task_deletes` | Failure / isolation | Lock `queue_outbox` (`ACCESS EXCLUSIVE`) so outbox cleanup times out; assert expired `done`/`dead`/`cancelled` tasks are still deleted and committed. |
| #6 Outbox backlog | `tests/maintenance.rs::cleanup_deletes_published_outbox_behind_old_pending_backlog` | Scale / edge | Old pending rows exceed `batch_size`; published rows behind them are still cleaned up while pending rows survive. |
| #6 Outbox plan | `tests/performance.rs::outbox_cleanup_uses_bounded_index_scan` | Plan check | `EXPLAIN` confirms `Limit` over `queue_outbox_created_idx` (or settled index under Option B), no `Seq Scan`. |
| CSRF (if D1 approved) | `admin/tests/auth.rs::csrf_requires_fetch_metadata_or_exact_public_origin` | Security (pos/neg) | Tests `Sec-Fetch-Site`, exact `public_origin`, cross-scheme rejection (`http://` vs `https://`), missing-both-headers rejection on POST & DELETE, GET pass. |
| Breaking API (if D2 approved) | `admin/src/lib.rs` + `admin/tests/auth.rs` (NUL operator tests); `src/store/transitions.rs::tests::wrong_worker_cannot_complete` | Negative / API | Rejects NUL in `Operator::new`, Basic auth, trusted header; `wrong_worker_cannot_complete` passes in-crate while `from_parts` is `pub(crate)`. |
| Open items | `tests/performance.rs::claim_uses_claim_index` (shared `store::CLAIM`), `replay_matching_uses_failed_name_index` (normal planner settings) | Plan check | Verifies no SQL drift and index usage without `enable_seqscan = off`. |

### PostgreSQL Version Coverage & Verification Commands
Run all checks against **PostgreSQL 18** locally and against **PostgreSQL 14 & 18** in CI (`.github/workflows/ci.yml` matrix `postgres: ['14', '18']`, plus `consumer` job on PG14 and `msrv` job on Rust 1.88):

```sh
# Formatting & lints (both default and all features, matching ReviewDecisions entry 20)
cargo +nightly fmt -- --check
cargo +nightly fmt --manifest-path example-app/Cargo.toml -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --workspace --all-features --all-targets -- -D warnings
cargo clippy --locked --manifest-path example-app/Cargo.toml --all-targets -- -D warnings
cargo check --no-default-features --lib
cargo +1.88 check --workspace --all-features --locked

# Full test suites (default features, all features, example app)
cargo test --workspace
cargo test --workspace --all-features
cargo test --locked --manifest-path example-app/Cargo.toml

# Targeted verification of new/changed suites
cargo test --test bulk --test performance --test maintenance --test worker --test admin_audit
cargo test -p pg_task_scheduler_admin --all-features --test role_grants --test actions --test auth

# Packaged consumer smoke check (Rust 1.88 + PostgreSQL 14)
cargo +1.88 package -p pg_task_scheduler --locked
bash .github/consumer/run.sh
```

**Expected outcomes:** Zero warnings, zero clippy errors, all tests green on PG14 and PG18, packaged consumer reaches `done`, and `replay_matching_uses_failed_name_index` passes under default planner settings on both PG14 and PG18.

---

## 6. Migration, Compatibility, Rollback, Security, and Performance Notes

- **Database grants (Task 4):**
  - Existing deployments using the old `admin/README.md` role recipe must apply the additive `GRANT SELECT` statements on the 6 split tables, `GRANT DELETE ON queue_task_errors`, and (if PUBLIC execute was revoked) `GRANT EXECUTE ON FUNCTION queue_is_nonblank(text)`.
  - **Rollback:** Additive `GRANT`s are safe and non-destructive; revoking them only restores the broken pre-fix state.
- **Schema / migrations (Task 6):**
  - Under **Option A (recommended)**: **No migration changes** (`0001`–`0003` untouched). Full backward compatibility with existing schemas.
  - Under **Option B (settled table)**: Requires adding `queue_outbox_published` + trigger to `0001_create_queue_tables/up.sql` (and `down.sql`) before 0.1.0 publication (or as `0004` if schemas already exist in production), plus granting `INSERT` on `queue_outbox_published` to any dedicated relay role.
- **API & behavioural compatibility (Tasks 7–8):**
  - `TaskLease` private fields, `TaskLease::from_parts` becoming `pub(crate)`, `Operator::new -> Option<Operator>` (now rejecting NUL), and `TaskError::cause -> Option<...>` are **breaking Rust API changes** relative to commit `3adb3f6`.
  - **Versioning & changelog:** Because `0.1.0` has not yet been published to crates.io (`docs/ReviewDecisions.md`), these can ship as the initial `0.1.0` release if documented in `docs/ReviewDecisions.md` and release notes. If any downstream consumers already pin `0.1.0` from Git, bump both workspace crates to `0.2.0` and add a `CHANGELOG.md` breaking-changes section.
  - **CSRF (Task 7):** Rejecting scheme-agnostic `Host` fallback and missing-both-headers writes is a **behavioural breaking change** for headerless `curl`/script callers and proxy setups that didn't set `public_origin`. Call out clearly in `admin/README.md` and release notes; rollback is a localized change in `admin/src/csrf.rs`.
- **Security & performance risks:**
  - *Security:* Tightening CSRF eliminates cross-scheme and header-stripping CSRF bypasses on browser-authenticated Basic/proxy-cookie writes. Rejecting NUL in `Operator::new` prevents post-auth DB errors on audit writes. Making `TaskLease::from_parts` `pub(crate)` prevents downstream forgery of `attempt_no` or mismatched worker identities.
  - *Performance:* Task 1 adds one primary-key/ID-list statement per bulk replay batch (500 rows) — negligible compared to bulk frequency, and eliminates stale replays. Task 2 adds one lightweight `set_config` statement per replay transaction. Task 6 Option A guarantees every outbox cleanup statement is `O(batch_size)` rather than unbounded; verify with `EXPLAIN` that `scanned` stops at `LIMIT`.

---

## 7. Resolved Decisions and Approval Record

User approval recorded on **2026-11-26**. All four decisions are resolved; no open questions remain:

1. **Decision D1 — CSRF guard strictness (Task 7): Resolved — Option A approved.**
   - Uniformly require `Sec-Fetch-Site: same-origin|none`, or exact `Origin == public_origin` when `Sec-Fetch-Site` is absent; reject with `403` when both headers are absent on unsafe methods (`POST`, `PUT`, `PATCH`, `DELETE`).
2. **Decision D2 — Breaking API & versioning (Task 8): Resolved — Approved; remain at `0.1.0`.**
   - Accept all breaking API changes (`TaskLease` private fields + `pub(crate) from_parts`, `Operator::new -> Option` rejecting NUL, `TaskError::cause -> Option`). Keep both crates at `0.1.0` (no version bump) and record the changes in `docs/ReviewDecisions.md` (and changelog notes if one exists).
3. **Decision D3 — Outbox cleanup strategy (Task 6): Resolved — Option A approved.**
   - Use separate commit boundaries plus the bounded-window scan with cursor in `retention_pass`, with no schema or migration changes.
4. **Decision D4 — Replay transaction timeout default (Task 2): Resolved — `30s` default approved.**
   - Use a 30-second default transaction timeout (`lock_timeout`, `statement_timeout`, `idle_in_transaction_session_timeout`) for top-level `queue::replay` and bulk replay batches, always preserving stricter non-zero host settings.

All remaining tasks (#1, #3, #4, #5, #9, #10) and test/verification requirements are approved as written.
