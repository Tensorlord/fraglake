"""Pre-match winner prediction: map model, series model, rank and Elo references, jobs, gates,
versions and publication.

``model.fit_model`` fits one model version; ``model.MatchWinnerModel`` predicts maps and series. ``jobs`` runs the
commands of ``python -m match_winner_model`` (``daily``, ``backfill``, ``fit-monthly``, ``promote``, ``parity``,
``gc``) with the gates of ``gates`` and the store and registry use of ``versions``; ``runtime`` wires the production
services. ``publication.publish`` replaces the six ``hltv_ml`` tables by one staged swap.
"""
