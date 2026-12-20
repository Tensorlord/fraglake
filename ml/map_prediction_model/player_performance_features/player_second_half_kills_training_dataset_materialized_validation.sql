-- =============================================================================
-- player_second_half_kills_training_dataset_materialized_validation.sql
-- -----------------------------------------------------------------------------
-- Stage manifest for validating the stable materialized/cache relation against
-- the approved player_second_half_kills_v1 final view contract.
--
-- The previous single-query validation exceeded Trino's local stage limit by
-- planning every section together. Run the stage-bounded files listed below in
-- order; each file has its own compact WITH scope and result set.
-- =============================================================================

SELECT
  validation_stage,
  sql_file,
  coverage
FROM (
  VALUES
    (
      1,
      'player_second_half_kills_training_dataset_materialized_validation_01_column_contract.sql',
      'public column count/order parity and required-column presence'
    ),
    (
      2,
      'player_second_half_kills_training_dataset_materialized_validation_02_row_count.sql',
      'row count parity against approved final view'
    ),
    (
      3,
      'player_second_half_kills_training_dataset_materialized_validation_03_final_grain.sql',
      'duplicate final grain checks for source view and materialized relation'
    ),
    (
      4,
      'player_second_half_kills_training_dataset_materialized_validation_04_nulls_and_quality_filters.sql',
      'required nulls, label nulls, train/inactive maps, cutoff round, first-half completeness, future rounds, halftime score, and target name'
    ),
    (
      5,
      'player_second_half_kills_training_dataset_materialized_validation_05_label_distribution.sql',
      'future_kills_r13_plus label distribution parity'
    ),
    (
      6,
      'player_second_half_kills_training_dataset_materialized_validation_06_map_distribution.sql',
      'map distribution parity'
    ),
    (
      7,
      'player_second_half_kills_training_dataset_materialized_validation_07_sample_label_totals.sql',
      'sample match future_kills_r13_plus total parity'
    )
) AS staged_validation(validation_stage, sql_file, coverage)
ORDER BY validation_stage;
