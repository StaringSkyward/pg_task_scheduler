ALTER TABLE scheduler_jobs DROP CONSTRAINT scheduler_jobs_cursor_fk;

DROP TABLE scheduler_job_rejections;
DROP TABLE scheduler_job_pauses;
DROP TABLE scheduler_job_cursors;
DROP TABLE scheduler_jobs;
