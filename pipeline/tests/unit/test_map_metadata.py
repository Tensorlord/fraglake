from cs_data_pipeline.utils.map_metadata import canonicalize_map_name, resolve_demo_map_info


def test_canonicalize_map_name_accepts_safe_aliases_only():
    assert canonicalize_map_name("Dust2") == "dust"
    assert canonicalize_map_name("de_mirage") == "mirage"
    assert canonicalize_map_name("infeno") is None
    assert canonicalize_map_name("muke") is None
    assert canonicalize_map_name("p") is None
    assert canonicalize_map_name("m") is None


def test_resolve_demo_map_info_canonicalizes_dust2_filename():
    result = resolve_demo_map_info("2388080-arcred-vs-fire-flux-m1-dust2_102900.dem")

    assert result.map_name == "dust"
    assert result.map_partition == 1
    assert result.source == "filename"
    assert result.extracted_token == "dust2"


def test_resolve_demo_map_info_uses_map_token_after_marker_not_last_suffix():
    result = resolve_demo_map_info("2389000-team-a-vs-team-b-m3-mirage-p2.dem")

    assert result.map_name == "mirage"
    assert result.map_partition == 3
    assert result.source == "filename"
    assert result.extracted_token == "mirage"


def test_resolve_demo_map_info_ignores_m80_team_token_before_real_marker():
    result = resolve_demo_map_info("liquid-vs-m80-m1-ancient.dem")

    assert result.map_name == "ancient"
    assert result.map_partition == 1
    assert result.source == "filename"
    assert result.extracted_token == "ancient"


def test_resolve_demo_map_info_ignores_m80_team_token_for_later_map_marker():
    result = resolve_demo_map_info("monte-vs-m80-m3-mirage.dem")

    assert result.map_name == "mirage"
    assert result.map_partition == 3
    assert result.source == "filename"
    assert result.extracted_token == "mirage"


def test_resolve_demo_map_info_falls_back_to_hltv_maps_played_for_invalid_filename_token():
    result = resolve_demo_map_info(
        "2391508-fuzos-vs-mousquetaires-m1-infeno.dem",
        maps_played=["Inferno"],
    )

    assert result.map_name == "inferno"
    assert result.map_partition == 1
    assert result.source == "hltv_maps_played"
    assert result.extracted_token == "infeno"
    assert result.fallback_token == "Inferno"


def test_resolve_demo_map_info_rejects_invalid_filename_without_valid_fallback():
    result = resolve_demo_map_info("2391508-fuzos-vs-mousquetaires-m1-infeno.dem")

    assert result.map_name is None
    assert result.map_partition == 1
    assert result.source == "unresolved"
    assert result.reason == "unknown_filename_map"


def test_resolve_demo_map_info_does_not_infer_partition_from_malformed_marker():
    result = resolve_demo_map_info(
        "2390875-folha-amarela-vs-metanoia-m.dem",
        maps_played=["Dust2", "Inferno"],
    )

    assert result.map_name is None
    assert result.map_partition == 1
    assert result.source == "unresolved"
    assert result.reason == "missing_valid_map_marker"


def test_resolve_demo_map_info_defaults_missing_marker_to_map_one_without_inferring_map_name():
    result = resolve_demo_map_info(
        "ecstatic-vs-prestige-mirage.dem",
        maps_played=["Mirage"],
    )

    assert result.map_name is None
    assert result.map_partition == 1
    assert result.source == "unresolved"
    assert result.reason == "missing_valid_map_marker"
