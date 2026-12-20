"""Deliver a commit of this repository to a host and run the platform stack from it.

``python -m platform_release deliver`` (run on the workstation) sends the commit and the caller's
layers over ssh as a release, builds the images, runs the registered release steps and the caller's
prepare scripts, refuses while work is running, switches ``current``, recreates the Airflow stack
and prunes old releases.
``activate`` switches back to a release still on the host. ``platform_release.host_config`` loads
the per-host values (``--config`` or ``CS_PLATFORM_HOST_CONFIG``) for ``platform_release`` and
``lake_runs``; like the rest of this package it needs only the standard library.
Operator guide: ``docs/deployment.md``.
"""
