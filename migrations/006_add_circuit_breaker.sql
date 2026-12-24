ALTER TABLE endpoints
  ADD COLUMN health         text NOT NULL DEFAULT 'healthy'
             CHECK (health IN ('healthy','paused','testing')),
  ADD COLUMN failure_streak int NOT NULL DEFAULT 0,
  ADD COLUMN next_test_at   timestamptz;

ALTER TABLE attempts ADD COLUMN is_test boolean NOT NULL DEFAULT false;
