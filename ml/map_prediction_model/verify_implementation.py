import pandas as pd
from train_map1_model import (
    evaluate_v2_active_pool_gate,
    evaluate_starter_coverage_gate,
    evaluate_leftover_completeness_gate,
    resolve_target_slice_dimensions,
    DEFAULT_DATA_QUALITY_THRESHOLDS
)

def test_v2_active_pool_gate_violation():
    print("Testing v2_active_pool_gate with legacy map 'train'...")
    df = pd.DataFrame({
        "candidate_map": ["mirage", "train", "inferno"]
    })
    violations, metrics = evaluate_v2_active_pool_gate(
        df, target_name="team_pick_ordered_v2", thresholds=DEFAULT_DATA_QUALITY_THRESHOLDS
    )
    print(f"Violations: {violations}")
    print(f"Metrics: {metrics}")
    assert any("legacy_row_rate" in v for v in violations), "Should have detected legacy map 'train'"

def test_starter_coverage_gate_violation():
    print("\nTesting starter_coverage_gate with missing group...")
    # Source has 2 groups (match1, teamA) and (match1, teamB)
    source_df = pd.DataFrame({
        "match_key": ["match1", "match1", "match1", "match1"],
        "team_role": ["teamA", "teamA", "teamB", "teamB"],
        "candidate_map": ["mirage", "inferno", "mirage", "inferno"]
    })
    # Target only has 1 group
    target_df = pd.DataFrame({
        "match_key": ["match1", "match1"],
        "team_role": ["teamA", "teamA"],
        "starting_team_hltv_id": [1, 1],
        "starting_team_side": ["teamA", "teamA"]
    })
    violations, metrics = evaluate_starter_coverage_gate(
        source_df, target_df, thresholds=DEFAULT_DATA_QUALITY_THRESHOLDS
    )
    print(f"Violations: {violations}")
    print(f"Metrics: {metrics}")
    assert any("group_coverage_rate" in v for v in violations), "Should have detected missing group"

def test_leftover_completeness_gate_violation():
    print("\nTesting leftover_completeness_gate with incomplete match (6 rows instead of 7)...")
    source_df = pd.DataFrame({
        "match_key": ["match1"] * 7,
        "candidate_map": ["ancient", "anubis", "dust", "inferno", "mirage", "nuke", "overpass"]
    })
    target_df = pd.DataFrame({
        "match_key": ["match1"] * 6,
        "is_leftover_label": [0, 0, 0, 0, 0, 1]
    })
    violations, metrics = evaluate_leftover_completeness_gate(
        source_df, target_df, label_col="is_leftover_label", thresholds=DEFAULT_DATA_QUALITY_THRESHOLDS
    )
    print(f"Violations: {violations}")
    print(f"Metrics: {metrics}")
    assert any("incomplete_match_rate" in v for v in violations), "Should have detected incomplete match"

def test_resolve_target_slice_dimensions():
    print("\nTesting resolve_target_slice_dimensions for team_pick_ordered_v2...")
    df = pd.DataFrame({
        "team_role": ["teamA", "teamB"],
        "starting_team_side": ["teamA", "teamA"],
        "y_true": [1, 0]
    })
    dims = resolve_target_slice_dimensions("team_pick_ordered_v2", df)
    print(f"Dimensions: {dims}")
    assert "team_role" in dims
    assert "starting_team_side" in dims
    assert "starter_alignment" in dims
    assert "starter_alignment" in df.columns
    print(f"Modified DF columns: {df.columns.tolist()}")

    print("\nTesting resolve_target_slice_dimensions for leftover_v2...")
    df_leftover = pd.DataFrame({
        "y_true": [1, 0]
    })
    dims_leftover = resolve_target_slice_dimensions("leftover_v2", df_leftover)
    print(f"Dimensions: {dims_leftover}")
    assert "leftover_outcome" in dims_leftover
    assert "leftover_outcome" in df_leftover.columns

if __name__ == "__main__":
    try:
        test_v2_active_pool_gate_violation()
        test_starter_coverage_gate_violation()
        test_leftover_completeness_gate_violation()
        test_resolve_target_slice_dimensions()
        print("\nALL ADVERSARIAL PROBES PASSED")
    except AssertionError as e:
        print(f"\nADVERSARIAL PROBE FAILED: {e}")
        exit(1)
    except Exception as e:
        print(f"\nAN ERROR OCCURRED: {e}")
        exit(1)
