CREATE TABLE attempts (
  job_id      uuid NOT NULL REFERENCES jobs,
  attempt     int NOT NULL,
  worker_id   text NOT NULL,
  started_at  timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz,
  outcome     text CHECK (outcome IN ('succeeded','failed','unknown')),
  status_code int,
  error       text,
  PRIMARY KEY (job_id, attempt)
);

ALTER TABLE jobs
  ADD COLUMN run_at        timestamptz NOT NULL DEFAULT now(),
  ADD COLUMN attempt       int NOT NULL DEFAULT 0,
  ADD COLUMN failure_count int NOT NULL DEFAULT 0,
  ADD COLUMN max_failures  int NOT NULL DEFAULT 8,
  ADD COLUMN on_unknown    text CHECK (on_unknown IN ('retry','stop')),
  ADD COLUMN worker_id     text,
  DROP CONSTRAINT jobs_state_check,
  ADD CONSTRAINT jobs_state_check
    CHECK (state IN ('queued','running','succeeded','dead','unknown'));

-- Older jobs never chose a policy. 'stop' is the one that cannot cause a duplicate.
UPDATE jobs
SET on_unknown = 'stop',
    run_at = created_at,
    attempt = CASE WHEN state = 'queued' THEN 0 ELSE 1 END;

ALTER TABLE jobs ALTER COLUMN on_unknown SET NOT NULL;

-- Every job that was ever claimed had exactly one attempt. We never recorded who made
-- it or when it started. Errors that do not prove a failure count as unknown.
INSERT INTO attempts
  (job_id, attempt, worker_id, started_at, finished_at, outcome, status_code, error)
SELECT id, 1, 'not recorded', created_at, finished_at,
       CASE WHEN state = 'running' THEN NULL
            WHEN state = 'succeeded' THEN 'succeeded'
            WHEN status_code IS NOT NULL OR error LIKE 'ConnectError%' THEN 'failed'
            ELSE 'unknown' END,
       status_code, error
FROM jobs
WHERE state <> 'queued';

ALTER TABLE jobs DROP COLUMN status_code, DROP COLUMN error;
