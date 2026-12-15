ALTER TABLE queue_tasks DROP CONSTRAINT queue_tasks_payload_fk;
ALTER TABLE queue_outbox DROP CONSTRAINT queue_outbox_topic_fk;
ALTER TABLE queue_outbox DROP CONSTRAINT queue_outbox_payload_fk;

DROP TABLE queue_task_attempts;
DROP TABLE queue_task_errors;
DROP TABLE queue_task_payloads;
DROP TABLE queue_outbox_pending;
DROP TABLE queue_outbox_payloads;
DROP TABLE queue_outbox_topics;
DROP TABLE queue_outbox;
DROP TABLE queue_tasks;
DROP TABLE queue_installation;
DROP DOMAIN queue_timestamptz;
DROP FUNCTION queue_is_nonblank(TEXT);
DROP FUNCTION queue_is_identifier(TEXT);
