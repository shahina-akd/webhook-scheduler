CREATE TABLE endpoints (
  id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  url             text NOT NULL,
  secret          text NOT NULL,
  in_flight       int NOT NULL DEFAULT 0 CHECK (in_flight >= 0),
  max_in_flight   int NOT NULL DEFAULT 5 CHECK (max_in_flight > 0),
  last_claimed_at timestamptz
);

-- Give every URL already in use an endpoint. Nobody knows these random secrets, so
-- their signatures cannot be checked. in_flight starts at the true count.
INSERT INTO endpoints (url, secret, in_flight)
SELECT url, gen_random_uuid()::text, count(*) FILTER (WHERE state = 'running')
FROM jobs
GROUP BY url;

ALTER TABLE jobs ADD COLUMN endpoint_id bigint REFERENCES endpoints;
UPDATE jobs j SET endpoint_id = e.id FROM endpoints e WHERE e.url = j.url;
ALTER TABLE jobs ALTER COLUMN endpoint_id SET NOT NULL, DROP COLUMN url;

CREATE INDEX jobs_due ON jobs (endpoint_id, run_at) WHERE state = 'queued';
