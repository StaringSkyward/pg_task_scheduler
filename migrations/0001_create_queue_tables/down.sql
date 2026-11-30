ALTER TABLE queue_tasks DROP CONSTRAINT queue_tasks_payload_fk;

DROP TABLE queue_task_attempts;
DROP TABLE queue_task_errors;
DROP TABLE queue_task_payloads;
DROP TABLE queue_outbox_pending;
DROP TABLE queue_outbox;
DROP TABLE queue_tasks;
DROP DOMAIN queue_timestamptz;
DROP FUNCTION queue_is_nonblank(TEXT);
DROP FUNCTION queue_is_identifier(TEXT);
