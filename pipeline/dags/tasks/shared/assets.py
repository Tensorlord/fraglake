"""Shared Airflow Asset definitions for cross-DAG event wiring.

Single-sources Asset objects that are referenced by more than one DAG file, so
producer (``outlets=[...]``) and consumer (``schedule=...``) sides are the
*same object* and their URIs cannot drift. Airflow 3 identifies Assets by their
exact URI string — a copy-paste mismatch between an outlet and a schedule is a
silent no-op (the schedule just never fires), so sharing the definition here
removes that footgun structurally.
"""

from airflow.sdk import Asset

# Emitted by the HLTV metadata ingestion that loads `dim_matches` and
# `fact_match_veto_process` (not part of the public repository). No DAG
# schedules on it since the v2 inference MV refresh DAG was deleted.
#
# Custom "hltv://" scheme is intentional: the postgres:// scheme has a
# provider-side URI normalizer that requires a 4-part path
# (postgres://<host>/<db>/<schema>/<table>) and raises ValueError at DAG-parse
# time for a 3-part path like this one, which would crash the producer's
# import. hltv:// has no registered normalizer, so it parses cleanly.
HLTV_MATCHES_VETO_ASSET = Asset("hltv://cs_platform/hltv_metadata_bronze/dim_matches_and_veto")
