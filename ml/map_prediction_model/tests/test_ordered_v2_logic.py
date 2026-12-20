
import sys
from pathlib import Path
import pandas as pd
import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from train_map1_model import (
    normalize_group_probabilities,
    ORDERED_V2_TARGET,
    TARGET_SPECS,
    build_ordered_v2_step_frequency_baseline_probabilities,
)

def test_ordered_v2_normalization_enforces_availability():
    # Test that normalize_group_probabilities zeroes out unavailable maps
    target_spec = TARGET_SPECS[ORDERED_V2_TARGET]
    
    df = pd.DataFrame({
        "match_key": ["m1", "m1", "m1"],
        "veto_step_index": [1, 1, 1],
        "candidate_map": ["mirage", "inferno", "nuke"],
        "is_candidate_available": [1, 0, 1] # inferno is not available
    })
    
    raw_probs = np.array([0.4, 0.4, 0.2])
    
    normalized = normalize_group_probabilities(
        df, 
        raw_probs, 
        group_cols=target_spec.group_cols,
        availability_mask_col="is_candidate_available"
    )
    
    # Expected: inferno (index 1) should be 0.0
    # mirage and nuke should be normalized to sum to 1.0
    # mirage: 0.4 / (0.4 + 0.2) = 0.666...
    # nuke: 0.2 / (0.4 + 0.2) = 0.333...
    
    assert normalized[1] == 0.0
    assert np.isclose(normalized[0], 0.66666666)
    assert np.isclose(normalized[2], 0.33333333)
    assert np.isclose(normalized.sum(), 1.0)

def test_ordered_v2_step_frequency_baseline_enforces_availability():
    target_spec = TARGET_SPECS[ORDERED_V2_TARGET]
    
    # Train data: mirage was picked at step 1
    train_df = pd.DataFrame({
        "match_key": ["m1", "m1"],
        "veto_step_index": [1, 1],
        "next_action": ["pick", "pick"],
        "next_actor_role": ["team_x", "team_x"],
        "candidate_map": ["mirage", "inferno"],
        "is_step_target_map": [1, 0]
    })
    
    # Score data: inferno is unavailable
    score_df = pd.DataFrame({
        "match_key": ["m2", "m2"],
        "veto_step_index": [1, 1],
        "next_action": ["pick", "pick"],
        "next_actor_role": ["team_x", "team_x"],
        "candidate_map": ["mirage", "inferno"],
        "is_candidate_available": [1, 0]
    })
    
    baseline = build_ordered_v2_step_frequency_baseline_probabilities(
        train_df,
        score_df,
        target_spec=target_spec,
        laplace_alpha=0.1
    )
    
    # inferno (index 1) must be 0.0
    assert baseline[1] == 0.0
    assert baseline[0] == 1.0

def test_ordered_v2_normalization_fallback_when_all_masked():
    # Test fallback behavior when all available candidates are masked out (edge case)
    target_spec = TARGET_SPECS[ORDERED_V2_TARGET]
    
    df = pd.DataFrame({
        "match_key": ["m1", "m1"],
        "veto_step_index": [1, 1],
        "candidate_map": ["mirage", "inferno"],
        "is_candidate_available": [0, 0] # both unavailable!
    })
    
    raw_probs = np.array([0.5, 0.5])
    
    normalized = normalize_group_probabilities(
        df, 
        raw_probs, 
        group_cols=target_spec.group_cols,
        availability_mask_col="is_candidate_available"
    )
    
    # Should fallback to uniform if group_sum is 0 and available_count is 0
    assert np.isclose(normalized[0], 0.5)
    assert np.isclose(normalized[1], 0.5)

if __name__ == "__main__":
    pytest.main([__file__])
