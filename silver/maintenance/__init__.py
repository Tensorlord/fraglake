"""Silver-layer Delta table maintenance utilities (vacuum, compaction, table properties).

Shared by the orphan-vacuum, table-properties and compaction scripts -- keep
additions here generic across those siblings rather than
re-deriving MinIO/Delta plumbing per task.
"""
