"""Pre-match feature building blocks.

- ``asof_join``: the deterministic strictly-before-the-day join every history feature goes through.
- ``sources``: source tables of a cut as typed frames (Postgres, Gold V2 map outcomes, a frozen extract), fixtures.
- ``map_results``: played maps with winners and round scores.
- ``team_ratings``: Bradley-Terry (with map offsets) and Elo histories from map results.
- ``duel_strengths``: player duel strengths from a ``player_duel_rating`` run on a pinned configuration.
- ``map_features``: match- and map-level features, active pool, expected lineup and roster flag.
"""
from .asof_join import asof_join

__all__ = ["asof_join"]
