select
  current_database() as catalog,
  current_schema() as schema_name,
  version() as engine_version,
  cast(current_timestamp as varchar) as checked_at_utc
