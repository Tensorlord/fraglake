from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import predict_match_maps as pmm


def test_normalize_decider_probability_clips_negative_values() -> None:
    normalized = pmm.normalize_decider_probability(np.array([-1.0, 1.0, 3.0], dtype=float))
    assert normalized.tolist() == pytest.approx([0.0, 0.25, 0.75], abs=1e-12)


def test_normalize_decider_probability_zero_sum_returns_uniform() -> None:
    normalized = pmm.normalize_decider_probability(np.array([0.0, 0.0, 0.0], dtype=float))
    assert normalized.tolist() == pytest.approx([1.0 / 3.0, 1.0 / 3.0, 1.0 / 3.0], abs=1e-12)


def test_normalize_probability_within_groups_normalizes_each_group() -> None:
    normalized = pmm.normalize_probability_within_groups(
        np.array([0.2, 0.8, 3.0, 1.0], dtype=float),
        groups=[1, 1, 2, 2],
    )
    assert normalized.tolist() == pytest.approx([0.2, 0.8, 0.75, 0.25], abs=1e-12)


def test_assign_deterministic_rank_uses_candidate_map_tie_break() -> None:
    frame = pd.DataFrame(
        {
            "candidate_map": ["Mirage", "Ancient", "Nuke"],
            "p_occurrence": [0.8, 0.8, 0.2],
        }
    )

    pmm._assign_deterministic_rank(frame, "p_occurrence", "occurrence_rank")

    rank_by_map = dict(zip(frame["candidate_map"].tolist(), frame["occurrence_rank"].tolist()))
    assert rank_by_map == {"Ancient": 1, "Mirage": 2, "Nuke": 3}
