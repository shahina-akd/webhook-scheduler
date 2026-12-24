ALTER TABLE jobs
  ADD COLUMN idempotency_key text,
  ADD COLUMN request_hash    text;

-- Jobs from before this migration never had a key. Give each a unique one.
UPDATE jobs SET idempotency_key = id::text, request_hash = '';

ALTER TABLE jobs
  ALTER COLUMN idempotency_key SET NOT NULL,
  ALTER COLUMN request_hash    SET NOT NULL,
  ADD UNIQUE (idempotency_key);
