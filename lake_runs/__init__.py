"""Detached silver and gold lake builds on a Linux host with Docker.

The host side (``python3 -m lake_runs``) needs only the standard library: it validates the request,
starts one memory-capped container per run and answers status queries. The container side
(``lake_runs.supervise``) runs the existing silver, gold and replay commands, one log per window.
Operator guide: ``silver/RUNBOOK_windowed_silver_gold_rebuild.md``.
"""
