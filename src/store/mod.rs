//! Statements on the queue tables: worker transitions (claim, heartbeat, complete,
//! retry, fail), maintenance, inspection, and the admin operations (cancel, replay,
//! pause, bulk actions). [`Scheduler`](crate::Scheduler) calls most of these for you;
//! call them directly for transactional completion, operations tooling or tests.

// The rustdoc paragraph every worker-owned transition but `lock_owned` shares, `dead_letter`
// included. Defined before the modules so `claim` and `transitions` both see it.
macro_rules! bounded_doc {
    () => {
        "It runs in a transaction, so don't cancel it mid-flight (`select!`, `timeout`): spawn it, \
         as the worker does. Before it locks the row, it bounds `lock_timeout`, `statement_timeout` \
         and `idle_in_transaction_session_timeout` by the lease left until its transaction ends \
         (the caller's, when called inside one), keeping a stricter non-zero host setting. Each \
         statement and each idle gap is therefore limited by the lease left at the call, so a \
         dropped call's session ends within two to three times that. An expired lease is \
         `LostOwnership` before any lock. That first statement, the read of the lease, waits \
         under the session's own `lock_timeout` and `statement_timeout`: with zero (the \
         default) session timeouts it can wait indefinitely on a locked table. Set both on the \
         session, or rely on the worker runtime, which bounds it by the lease left."
    };
}

mod admin;
pub(crate) mod bounds;
mod browse;
mod claim;
mod inspect;
mod maintenance;
#[cfg(feature = "cron")]
mod materialize;
mod overview;
mod transitions;
mod workers;

pub use admin::AdminAction;
pub use admin::AdminActionKind;
pub use admin::AdminActionTarget;
pub use admin::BULK_BATCH;
pub use admin::BULK_BUDGET;
pub use admin::BulkAction;
pub use admin::BulkFilter;
pub use admin::BulkOutcome;
pub use admin::BulkStop;
#[doc(hidden)]
pub use admin::CANCEL_BATCH;
#[doc(hidden)]
pub use admin::CANCEL_BATCH_APPLY;
#[doc(hidden)]
pub use admin::COUNT_CANCELLABLE;
#[doc(hidden)]
pub use admin::COUNT_REPLAYABLE;
pub use admin::CancelOutcome;
pub use admin::ErrorFilter;
pub use admin::QueueAction;
pub use admin::QueuePause;
#[doc(hidden)]
pub use admin::REPLAY_BATCH;
#[doc(hidden)]
pub use admin::REPLAY_BATCH_APPLY;
pub use admin::ScheduleAction;
#[doc(hidden)]
pub use admin::TASK_ACTIONS_PAGE;
pub use admin::TaskAction;
pub use admin::admin_action;
pub use admin::admin_actions;
pub use admin::cancel;
pub use admin::count_cancellable;
pub use admin::count_replayable;
#[cfg(feature = "cron")]
pub use admin::delete_schedule;
pub use admin::pause_queue;
#[cfg(feature = "cron")]
pub use admin::pause_schedule;
pub use admin::paused_queues;
pub use admin::resume_bulk;
pub use admin::resume_queue;
#[cfg(feature = "cron")]
pub use admin::resume_schedule;
pub use admin::start_bulk;
pub use admin::task_actions;
pub use admin::task_actions_page;
#[doc(hidden)]
pub use bounds::set_timeouts;
#[doc(hidden)]
pub use browse::DONE;
#[doc(hidden)]
pub use browse::FAILED;
#[doc(hidden)]
pub use browse::FAILED_BY_NAME;
pub use browse::FailedFilter;
pub use browse::FailedStatus;
pub use browse::FinishedCursor;
pub use browse::Page;
#[doc(hidden)]
pub use browse::QUEUED_DUE;
#[doc(hidden)]
pub use browse::QUEUED_FUTURE;
pub use browse::QueuedCursor;
#[doc(hidden)]
pub use browse::RUNNING;
pub use browse::RunningCursor;
pub use browse::TaskDetail;
pub use browse::TaskRow;
pub use browse::done_page;
pub use browse::failed_page;
pub use browse::queued_page;
pub use browse::running_page;
pub use browse::task_detail;
#[doc(hidden)]
pub use claim::CLAIM;
pub use claim::ClaimBatch;
pub use claim::PoisonedClaim;
pub use claim::claim;
pub(crate) use claim::claim_in_transaction;
pub use claim::dead_letter;
#[doc(hidden)]
pub use claim::dead_letter_within;
pub use claim::next_due_in;
#[doc(hidden)]
pub use inspect::ATTEMPTS_PAGE;
pub use inspect::attempts;
pub use inspect::attempts_page;
pub use inspect::queue_stats;
pub use inspect::task;
#[doc(hidden)]
pub use maintenance::CLEANUP_CANCELLED;
#[doc(hidden)]
pub use maintenance::CLEANUP_OUTBOX;
#[doc(hidden)]
pub use maintenance::CLEANUP_OUTBOX_AFTER;
pub(crate) use maintenance::OutboxCursor;
#[doc(hidden)]
pub use maintenance::REAP;
pub use maintenance::cleanup;
pub(crate) use maintenance::cleanup_outbox_window;
pub(crate) use maintenance::cleanup_tasks;
pub use maintenance::reap_expired;
#[cfg(feature = "cron")]
#[doc(hidden)]
pub use materialize::SELECT_DUE;
#[cfg(feature = "cron")]
pub use materialize::materialize_due_jobs;
#[cfg(feature = "cron")]
pub(crate) use materialize::materialize_due_jobs_within;
pub use overview::Count;
#[doc(hidden)]
pub use overview::DEAD_GROUPS;
pub use overview::FailureGroup;
#[doc(hidden)]
pub use overview::NO_HANDLER;
pub use overview::NoHandler;
#[doc(hidden)]
pub use overview::OVERVIEW_COUNTS;
#[doc(hidden)]
pub use overview::OVERVIEW_DEAD;
#[doc(hidden)]
pub use overview::OVERVIEW_DONE;
#[doc(hidden)]
pub use overview::OVERVIEW_FAILED_ATTEMPTS;
#[doc(hidden)]
pub use overview::OVERVIEW_QUEUES;
#[doc(hidden)]
pub use overview::OVERVIEW_RUNNING;
pub use overview::Overview;
pub use overview::OverviewParams;
pub use overview::QueueOverview;
pub use overview::overview;
pub use transitions::complete;
pub use transitions::complete_with_outbox;
#[doc(hidden)]
pub use transitions::complete_with_outbox_within;
#[doc(hidden)]
pub use transitions::complete_within;
pub use transitions::completed_by;
pub use transitions::fail_permanently;
#[doc(hidden)]
pub use transitions::fail_permanently_within;
pub use transitions::heartbeat;
#[doc(hidden)]
pub use transitions::heartbeat_bounded;
pub use transitions::lease_status;
pub use transitions::lock_owned;
pub use transitions::release;
#[doc(hidden)]
pub use transitions::release_within;
pub use transitions::retry;
#[doc(hidden)]
pub use transitions::retry_within;
pub use workers::QueueSlots;
pub use workers::WorkerQueueView;
pub use workers::WorkerRegistration;
pub use workers::WorkerStatus;
pub use workers::WorkerView;
pub use workers::prune_workers;
pub use workers::remove_worker;
pub use workers::upsert_worker;
pub use workers::workers;
