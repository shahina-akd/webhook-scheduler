"""Applies migrations/*.sql in filename order, each one exactly once.

Run with: python -m scheduler.migrate
"""

from pathlib import Path

import psycopg

from scheduler import config

MIGRATIONS_DIR = Path(__file__).parent.parent / "migrations"


def main():
    with psycopg.connect(config.DATABASE_URL, autocommit=True) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
              name       text PRIMARY KEY,
              applied_at timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        applied = {name for (name,) in conn.execute("SELECT name FROM schema_migrations")}

        for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
            if path.name in applied:
                continue
            # The migration and its record commit together, so a failed migration
            # leaves nothing behind and can be run again.
            with conn.transaction():
                conn.execute(path.read_text())
                conn.execute("INSERT INTO schema_migrations (name) VALUES (%s)", [path.name])
            print(f"applied {path.name}")

    print("migrations are up to date")


if __name__ == "__main__":
    main()
