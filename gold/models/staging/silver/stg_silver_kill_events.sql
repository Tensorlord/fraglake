WITH date_pruned AS (
    -- Prune to window before the round join so delta_scan sees only the date filter
    -- and can use partition statistics to skip non-matching Parquet files.
    SELECT *
    FROM {{ source('silver', 'kill_events') }}
    WHERE
        {% if var('window_start_date', none) is not none and var('window_end_date', none) is not none -%}
        {{ gold_scope_predicate(none) }}
        {%- else -%}
        true
        {%- endif %}
),
run_scope_rounds AS (
    SELECT DISTINCT
        match_id,
        map_partition,
        round_num
    FROM {{ ref('stg_silver_round_events') }}
),
kill_events_scoped AS (
    SELECT
        -- DuckDB sha256(varchar) returns a 64-char LOWERCASE hex string directly.
        -- NOTE: Trino's to_hex(sha256(to_utf8(...))) returned UPPERCASE hex.
        -- Cross-engine key joins (DuckDB-written vs Trino-era rows) would silently
        -- mismatch. Safe within the DuckDB pipeline because full partitions are
        -- recomputed and overwritten together. No mixed-engine joins in this repo.
        sha256(
            concat_ws(
                '|',
                CAST(ke.tick AS varchar),
                CAST(ke.match_id AS varchar),
                CAST(ke.map_partition AS varchar),
                COALESCE(CAST(ke.killer_steam_id AS varchar), ''),
                COALESCE(CAST(ke.victim_steam_id AS varchar), '')
            )
        ) AS kill_event_key,
        ke.match_id,
        ke.map_partition,
        ke.round_num,
        ke.match_date,
        ke.tick,
        ke.game_time,
        ke.round_start_tick,
        ke.round_time_from_freeze_start,
        ke.round_time_from_freeze_end,
        ke.round_time_from_freeze_end_source,
        ke.is_bomb_planted,
        ke.bomb_plant_tick,
        ke.bomb_time_remaining,
        ke.bomb_time_since_plant,
        ke.killer_steam_id,
        ke.killer_hltv_id,
        ke.killer_name,
        ke.killer_team,
        ke.killer_team_id,
        ke.killer_clan_name,
        ke.killer_last_place_name,
        ke.killer_pos,
        ke.killer_view_x,
        ke.killer_view_y,
        ke.victim_steam_id,
        ke.victim_hltv_id,
        ke.victim_name,
        ke.victim_team,
        ke.victim_team_id,
        ke.victim_clan_name,
        ke.victim_last_place_name,
        ke.victim_pos,
        ke.victim_view_x,
        ke.victim_view_y,
        ke.assister_steam_id,
        ke.assister_hltv_id,
        ke.assister_name,
        ke.assister_last_place_name,
        ke.killer_armor,
        ke.killer_has_helmet,
        ke.killer_has_defuse_kit,
        ke.killer_armor_type,
        ke.victim_armor,
        ke.victim_has_helmet,
        ke.victim_has_defuse_kit,
        ke.victim_armor_type,
        ke.is_headshot,
        ke.no_scope,
        ke.through_smoke,
        ke.assisted_flash,
        ke.attacker_blind,
        ke.penetrated_objects,
        ke.distance,
        ke.weapon_type_id,
        ke.weapon,
        ke.weapon_class_id,
        ke.weapon_class AS weapon_class_name,
        ke.weapon_class,
        ke.is_wallbang,
        ke.is_suicide,
        ke.is_team_kill,
        ke.is_knife_kill,
        ke.kill_type,
        ke.killer_inventory_snapshot,
        ke.victim_inventory_snapshot,
        ke.killer_inventory_snapshot_name,
        ke.victim_inventory_snapshot_name
    FROM date_pruned AS ke
    INNER JOIN run_scope_rounds AS rs
        ON ke.match_id = rs.match_id
        AND ke.map_partition = rs.map_partition
        AND ke.round_num = rs.round_num
)

SELECT
    *
FROM kill_events_scoped
