# Database migrations

One SQL file per migration, named `YYYY-MM-DD_<description>.sql`.

Apply manually at deploy time with `psql -v ON_ERROR_STOP=1 -f <file>.sql` against the target database.

Every migration must be idempotent/re-runnable (e.g. `IF NOT EXISTS`, `IS NULL` guards on backfills) and wrapped in a single `BEGIN; ... COMMIT;` transaction.
