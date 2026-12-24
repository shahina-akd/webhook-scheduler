CREATE TABLE jobs (
  id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  url         text NOT NULL,
  payload     jsonb NOT NULL,
  state       text NOT NULL DEFAULT 'queued'
              CHECK (state IN ('queued','running','succeeded','dead')),
  status_code int,
  error       text,
  created_at  timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz
);
