ALTER TABLE jobs ADD COLUMN lease_expires_at timestamptz;
ALTER TABLE attempts ADD COLUMN late_status_code int;

-- Jobs left running by workers that crashed before leases existed. An expired lease
-- lets the reaper recover them. It also needs the worker_id, which the oldest lack.
UPDATE jobs j
SET lease_expires_at = now(),
    worker_id = a.worker_id
FROM attempts a
WHERE a.job_id = j.id AND a.attempt = j.attempt AND j.state = 'running';

CREATE INDEX jobs_leases ON jobs (lease_expires_at) WHERE state = 'running';
