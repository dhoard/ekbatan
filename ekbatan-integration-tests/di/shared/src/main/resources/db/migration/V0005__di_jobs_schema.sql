-- The jobs table again, under a schema of its own: each DI test app's configuration file sets
-- ekbatan.jobs.schema=di_jobs, so db-scheduler reads and writes di_jobs.scheduled_tasks and leaves
-- the table above empty.
CREATE SCHEMA di_jobs;

CREATE TABLE di_jobs.scheduled_tasks (
    task_name TEXT NOT NULL,
    task_instance TEXT NOT NULL,
    task_data BYTEA,
    execution_time TIMESTAMP WITH TIME ZONE NOT NULL,
    picked BOOLEAN NOT NULL,
    picked_by TEXT,
    last_success TIMESTAMP WITH TIME ZONE,
    last_failure TIMESTAMP WITH TIME ZONE,
    consecutive_failures INT,
    last_heartbeat TIMESTAMP WITH TIME ZONE,
    version BIGINT NOT NULL,
    priority SMALLINT,
    PRIMARY KEY (task_name, task_instance)
);

CREATE INDEX execution_time_idx ON di_jobs.scheduled_tasks (execution_time);
CREATE INDEX last_heartbeat_idx ON di_jobs.scheduled_tasks (last_heartbeat);
CREATE INDEX priority_execution_time_idx ON di_jobs.scheduled_tasks (priority DESC, execution_time ASC);
