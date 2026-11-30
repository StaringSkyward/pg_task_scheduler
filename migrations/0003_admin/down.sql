ALTER TABLE queue_workers DROP CONSTRAINT queue_workers_status_fk;

DROP TABLE queue_worker_queue_finishes;
DROP TABLE queue_worker_task_names;
DROP TABLE queue_worker_queues;
DROP TABLE queue_worker_errors;
DROP TABLE queue_worker_labels;
DROP TABLE queue_worker_statuses;
DROP TABLE queue_workers;
DROP TABLE queue_pauses;
DROP TABLE queue_admin_action_tasks;
DROP TABLE queue_admin_actions;
DROP INDEX queue_tasks_failed_idx;
DROP INDEX queue_tasks_failed_name_idx;
