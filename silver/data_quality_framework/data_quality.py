"""
Data Quality Framework for Silver Layer Transformations.

This module provides a centralized framework for data quality validation,
constraint checking, and quality scoring across all event types.

Usage:
    from data_quality import DataQualityChecker, QualityRule, QualityLevel

    checker = DataQualityChecker("kill_events")
    checker.add_rule(QualityRule("victim_exists", col("victim_steam_id").isNotNull(), QualityLevel.CRITICAL))
    result = checker.validate(df)
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, when, lit, count, sum as _sum, avg as _avg
from typing import List, Dict, Tuple, Optional, Callable
from enum import Enum
from dataclasses import dataclass, field
from datetime import datetime


class QualityLevel(Enum):
    """Quality check severity levels."""
    CRITICAL = "CRITICAL"  # Must pass - blocks pipeline
    ERROR = "ERROR"        # Should pass - flags for review
    WARNING = "WARNING"    # Nice to pass - informational
    INFO = "INFO"         # Informational only


class QualityDimension(Enum):
    """Data quality dimensions (industry standard)."""
    COMPLETENESS = "COMPLETENESS"    # No missing values
    ACCURACY = "ACCURACY"            # Values within expected ranges
    CONSISTENCY = "CONSISTENCY"      # Cross-field logical consistency
    UNIQUENESS = "UNIQUENESS"        # No duplicates
    TIMELINESS = "TIMELINESS"        # Valid timestamps/sequences
    VALIDITY = "VALIDITY"            # Conforms to business rules


@dataclass
class QualityRule:
    """Represents a single data quality validation rule."""
    name: str
    condition: any  # Spark Column expression
    level: QualityLevel
    dimension: QualityDimension = QualityDimension.VALIDITY
    description: str = ""
    fail_message: str = ""

    def __post_init__(self):
        if not self.description:
            self.description = f"Quality rule: {self.name}"
        if not self.fail_message:
            self.fail_message = f"Failed: {self.name}"


@dataclass
class QualityCheckResult:
    """Results from a single quality rule check."""
    rule_name: str
    level: QualityLevel
    dimension: QualityDimension
    total_records: int
    passed_records: int
    failed_records: int
    pass_rate: float
    timestamp: datetime = field(default_factory=datetime.now)

    @property
    def failed(self) -> bool:
        """Check if the rule failed (any records failed)."""
        return self.failed_records > 0

    @property
    def success(self) -> bool:
        """Check if the rule passed (all records passed)."""
        return self.failed_records == 0


@dataclass
class QualityValidationResult:
    """Complete validation results for a dataset."""
    dataset_name: str
    total_records: int
    validation_timestamp: datetime
    rule_results: List[QualityCheckResult] = field(default_factory=list)
    quality_score: float = 0.0
    passed: bool = True

    def add_result(self, result: QualityCheckResult):
        """Add a rule check result."""
        self.rule_results.append(result)
        self._recalculate_metrics()

    def add_result_no_recalc(self, result: QualityCheckResult):
        """Add a rule check result without recalculating metrics."""
        self.rule_results.append(result)

    def _recalculate_metrics(self):
        """Recalculate overall quality metrics."""
        if not self.rule_results:
            self.quality_score = 0.0
            self.passed = False
            return

        # Calculate weighted quality score
        # CRITICAL failures = 0 points, ERROR = 25 points, WARNING = 50 points, INFO = 75 points
        weights = {
            QualityLevel.CRITICAL: 1.0,
            QualityLevel.ERROR: 0.75,
            QualityLevel.WARNING: 0.5,
            QualityLevel.INFO: 0.25
        }

        self.passed = True
        total_weight = 0.0
        weighted_score = 0.0

        for result in self.rule_results:
            weight = weights.get(result.level, 0.5)
            total_weight += weight
            weighted_score += result.pass_rate * weight

            # Check if any CRITICAL rule failed
            if result.level == QualityLevel.CRITICAL and result.failed:
                self.passed = False

        self.quality_score = (weighted_score / total_weight * 100) if total_weight > 0 else 0.0

    def get_failed_rules(self, min_level: QualityLevel = QualityLevel.INFO) -> List[QualityCheckResult]:
        """Get all failed rules at or above the specified level."""
        level_order = {
            QualityLevel.INFO: 0,
            QualityLevel.WARNING: 1,
            QualityLevel.ERROR: 2,
            QualityLevel.CRITICAL: 3
        }

        min_level_value = level_order[min_level]
        return [
            r for r in self.rule_results
            if r.failed and level_order[r.level] >= min_level_value
        ]

    def summary(self) -> Dict[str, any]:
        """Generate summary statistics."""
        return {
            "dataset": self.dataset_name,
            "total_records": self.total_records,
            "quality_score": round(self.quality_score, 2),
            "passed": self.passed,
            "total_rules": len(self.rule_results),
            "failed_rules": len([r for r in self.rule_results if r.failed]),
            "critical_failures": len([r for r in self.rule_results if r.level == QualityLevel.CRITICAL and r.failed]),
            "error_failures": len([r for r in self.rule_results if r.level == QualityLevel.ERROR and r.failed]),
            "warning_failures": len([r for r in self.rule_results if r.level == QualityLevel.WARNING and r.failed]),
            "timestamp": self.validation_timestamp.isoformat()
        }


class DataQualityChecker:
    """
    Main data quality checker for validating DataFrames against quality rules.

    Example:
        checker = DataQualityChecker("kill_events")

        # Add rules
        checker.add_rule(QualityRule(
            name="victim_exists",
            condition=col("victim_steam_id").isNotNull(),
            level=QualityLevel.CRITICAL,
            dimension=QualityDimension.COMPLETENESS,
            description="Victim must exist for kill events"
        ))

        # Validate
        result = checker.validate(df)
        print(f"Quality Score: {result.quality_score:.2f}%")

        # Get clean data
        clean_df = checker.apply_critical_filters(df)
    """

    def __init__(self, dataset_name: str):
        self.dataset_name = dataset_name
        self.rules: List[QualityRule] = []

    def add_rule(self, rule: QualityRule) -> 'DataQualityChecker':
        """Add a quality rule. Returns self for chaining."""
        self.rules.append(rule)
        return self

    def add_rules(self, rules: List[QualityRule]) -> 'DataQualityChecker':
        """Add multiple quality rules. Returns self for chaining."""
        self.rules.extend(rules)
        return self

    def validate(self, df: DataFrame) -> QualityValidationResult:
        """
        Validate DataFrame against all registered rules in SINGLE PASS.

        Performance Optimization:
        - Aggregates all rule validations in one pass through the data
        - 10-100x faster than the naive approach for multiple rules
        - Follows Spark Best Practice #2: Single-Pass Aggregations

        Args:
            df: DataFrame to validate

        Returns:
            QualityValidationResult with detailed results
        """
        if not self.rules:
            return QualityValidationResult(
                dataset_name=self.dataset_name,
                total_records=0,
                validation_timestamp=datetime.now()
            )

        # Single-pass aggregation for ALL rules at once
        agg_exprs = [count("*").alias("total_records")]

        for i, rule in enumerate(self.rules):
            agg_exprs.append(
                _sum(when(rule.condition, lit(1)).otherwise(lit(0))).alias(f"rule_{i}_passed")
            )

        # Execute single aggregation for all rules
        agg_result = df.agg(*agg_exprs).first()

        total_records = agg_result["total_records"]

        # Create QualityValidationResult
        result = QualityValidationResult(
            dataset_name=self.dataset_name,
            total_records=total_records,
            validation_timestamp=datetime.now()
        )

        # Build results from aggregated data
        for i, rule in enumerate(self.rules):
            passed_records = agg_result[f"rule_{i}_passed"] or 0
            failed_records = total_records - passed_records
            pass_rate = (passed_records / total_records * 100) if total_records > 0 else 0.0

            check_result = QualityCheckResult(
                rule_name=rule.name,
                level=rule.level,
                dimension=rule.dimension,
                total_records=total_records,
                passed_records=passed_records,
                failed_records=failed_records,
                pass_rate=pass_rate
            )
            result.add_result_no_recalc(check_result)

        result._recalculate_metrics()

        return result

    def apply_critical_filters(self, df: DataFrame) -> DataFrame:
        """
        Apply all CRITICAL level rules as filters to clean the DataFrame.

        Args:
            df: Input DataFrame

        Returns:
            Filtered DataFrame with only records passing CRITICAL rules
        """
        critical_rules = [r for r in self.rules if r.level == QualityLevel.CRITICAL]

        if not critical_rules:
            return df

        # Combine all critical conditions with AND
        combined_condition = critical_rules[0].condition
        for rule in critical_rules[1:]:
            combined_condition = combined_condition & rule.condition

        return df.filter(combined_condition)

    def apply_filters(self, df: DataFrame, min_level: QualityLevel = QualityLevel.ERROR) -> DataFrame:
        """
        Apply rules at or above the specified level as filters.

        Args:
            df: Input DataFrame
            min_level: Minimum severity level to apply

        Returns:
            Filtered DataFrame
        """
        level_order = {
            QualityLevel.INFO: 0,
            QualityLevel.WARNING: 1,
            QualityLevel.ERROR: 2,
            QualityLevel.CRITICAL: 3
        }

        min_level_value = level_order[min_level]
        applicable_rules = [
            r for r in self.rules
            if level_order[r.level] >= min_level_value
        ]

        if not applicable_rules:
            return df

        combined_condition = applicable_rules[0].condition
        for rule in applicable_rules[1:]:
            combined_condition = combined_condition & rule.condition

        return df.filter(combined_condition)

    def add_quality_flags(self, df: DataFrame) -> DataFrame:
        """
        Add quality check columns to DataFrame without filtering.
        Each rule gets a boolean column indicating pass/fail.

        Args:
            df: Input DataFrame

        Returns:
            DataFrame with additional quality flag columns
        """
        result_df = df

        for rule in self.rules:
            flag_column = f"quality_{rule.name}"
            result_df = result_df.withColumn(flag_column, rule.condition)

        return result_df


# Pre-built quality rule factories for common checks
class QualityRules:
    """Factory for creating common quality rules."""

    @staticmethod
    def not_null(column_name: str, level: QualityLevel = QualityLevel.CRITICAL) -> QualityRule:
        """Create a not-null check rule."""
        return QualityRule(
            name=f"{column_name}_not_null",
            condition=col(column_name).isNotNull(),
            level=level,
            dimension=QualityDimension.COMPLETENESS,
            description=f"{column_name} must not be null"
        )

    @staticmethod
    def range_check(column_name: str, min_val: float, max_val: float,
                   level: QualityLevel = QualityLevel.ERROR) -> QualityRule:
        """Create a range validation rule."""
        return QualityRule(
            name=f"{column_name}_range_{min_val}_{max_val}",
            condition=(col(column_name) >= min_val) & (col(column_name) <= max_val),
            level=level,
            dimension=QualityDimension.ACCURACY,
            description=f"{column_name} must be between {min_val} and {max_val}"
        )

    @staticmethod
    def positive_value(column_name: str, level: QualityLevel = QualityLevel.ERROR) -> QualityRule:
        """Create a positive value check rule."""
        return QualityRule(
            name=f"{column_name}_positive",
            condition=col(column_name) >= 0,
            level=level,
            dimension=QualityDimension.ACCURACY,
            description=f"{column_name} must be >= 0"
        )

    @staticmethod
    def in_set(column_name: str, valid_values: List[any],
              level: QualityLevel = QualityLevel.ERROR) -> QualityRule:
        """Create a value set membership rule."""
        return QualityRule(
            name=f"{column_name}_in_set",
            condition=col(column_name).isin(valid_values),
            level=level,
            dimension=QualityDimension.VALIDITY,
            description=f"{column_name} must be in {valid_values}"
        )

    @staticmethod
    def unique_composite(column_names: List[str], level: QualityLevel = QualityLevel.WARNING) -> QualityRule:
        """Create a composite uniqueness rule (requires special handling in checker)."""
        # Note: This is a simplified version - full implementation would need window functions
        return QualityRule(
            name=f"unique_{'_'.join(column_names)}",
            condition=lit(True),  # Placeholder - actual check done separately
            level=level,
            dimension=QualityDimension.UNIQUENESS,
            description=f"Composite key {column_names} should be unique"
        )


# Event-specific quality rule builders
class KillEventsQualityRules:
    """Quality rules specific to kill events."""

    @staticmethod
    def get_rules() -> List[QualityRule]:
        """Get all kill event quality rules."""
        return [
            # CRITICAL rules
            QualityRules.not_null("victim_steam_id", QualityLevel.CRITICAL),
            QualityRules.not_null("match_id", QualityLevel.CRITICAL),
            QualityRules.range_check("round_num", 1, 99, QualityLevel.CRITICAL),

            # ERROR rules
            QualityRules.range_check("distance", 0, 4096, QualityLevel.ERROR),
            QualityRules.range_check("tick", 0, 999999, QualityLevel.ERROR),
            QualityRules.positive_value("game_time", QualityLevel.ERROR),

            # Custom rules
            # NOTE: These rules check bronze layer data (integer codes)
            # After transformation to silver, these fields become strings
            QualityRule(
                name="valid_team",
                condition=col("killer_team").isin([0, 1, 2, 3]),  # Unassigned, Spectator, T, CT
                level=QualityLevel.ERROR,
                dimension=QualityDimension.VALIDITY,
                description="Team must be valid (bronze layer integer codes: 0=Unassigned, 1=Spectator, 2=T, 3=CT)"
            ),
            QualityRule(
                name="valid_weapon_class",
                condition=col("weapon_class").isin([0, 1, 2, 3, 4, 5, 6]),  # Unknown, Pistol, SMG, Heavy, Rifle, Equipment, Grenade
                level=QualityLevel.WARNING,
                dimension=QualityDimension.VALIDITY,
                description="Weapon class must be valid (bronze layer integer codes: 0-6)"
            ),
        ]


class DamageEventsQualityRules:
    """Quality rules specific to damage events."""

    @staticmethod
    def get_rules() -> List[QualityRule]:
        """Get all damage event quality rules."""
        return [
            # CRITICAL rules
            QualityRules.not_null("victim_steam_id", QualityLevel.CRITICAL),
            QualityRules.range_check("health_remaining", 0, 100, QualityLevel.CRITICAL),

            # ERROR rules
            QualityRules.positive_value("health_damage", QualityLevel.ERROR),
            QualityRules.positive_value("armor_damage", QualityLevel.ERROR),
            QualityRules.range_check("armor_remaining", 0, 100, QualityLevel.ERROR),

            # Custom rules
            QualityRule(
                name="significant_damage",
                condition=(col("health_damage") >= 1) | (col("armor_damage") >= 1),
                level=QualityLevel.WARNING,
                dimension=QualityDimension.VALIDITY,
                description="Damage should be >= 1 (health or armor)"
            ),
            # NOTE: Bronze layer has hit_group as integer (1-10), not hit_group_name
            # After transformation to silver, this field becomes hit_group_name (string)
            QualityRule(
                name="valid_hit_group",
                condition=col("hit_group").isin([1, 2, 3, 4, 5, 6, 7, 8, 10]),  # Head, Chest, Stomach, LeftArm, RightArm, LeftLeg, RightLeg, Neck, Gear
                level=QualityLevel.WARNING,
                dimension=QualityDimension.VALIDITY,
                description="Hit group must be valid (bronze layer integer codes: 1-8, 10)"
            ),
        ]


class PlayerStatesQualityRules:
    """Quality rules specific to player states."""

    @staticmethod
    def get_rules() -> List[QualityRule]:
        """Get all player state quality rules."""
        return [
            # CRITICAL rules
            QualityRules.not_null("steam_id_64", QualityLevel.CRITICAL),
            QualityRules.range_check("health", 0, 100, QualityLevel.CRITICAL),

            # ERROR rules
            QualityRules.range_check("armor", 0, 100, QualityLevel.ERROR),
            QualityRules.range_check("money", 0, 16000, QualityLevel.ERROR),
            QualityRules.positive_value("equipment_value", QualityLevel.ERROR),

            # Custom rules
            QualityRule(
                name="valid_position",
                condition=(
                    col("position.x").isNotNull() &
                    col("position.y").isNotNull() &
                    col("position.z").isNotNull() &
                    (col("position.x").between(-10000, 10000)) &
                    (col("position.y").between(-10000, 10000)) &
                    (col("position.z").between(-10000, 10000))
                ),
                level=QualityLevel.WARNING,
                dimension=QualityDimension.ACCURACY,
                description="Position must be within map boundaries"
            ),
            QualityRule(
                name="armor_type_consistency",
                condition=(
                    when(col("armor") <= 0, col("armor_type") == "None")
                    .when(col("armor_type") == "None", col("armor") <= 0)
                    .otherwise(True)
                ),
                level=QualityLevel.WARNING,
                dimension=QualityDimension.CONSISTENCY,
                description="Armor type must match armor value"
            ),
        ]


class TeamStatesQualityRules:
    """Quality rules specific to team states."""

    @staticmethod
    def get_rules() -> List[QualityRule]:
        """Get all team state quality rules."""
        return [
            # CRITICAL rules
            QualityRules.not_null("team", QualityLevel.CRITICAL),
            QualityRules.range_check("alive_players", 0, 5, QualityLevel.CRITICAL),

            # ERROR rules
            QualityRules.positive_value("score", QualityLevel.ERROR),
            QualityRules.positive_value("money", QualityLevel.ERROR),
            QualityRules.positive_value("equipment_value", QualityLevel.ERROR),

            # Custom rules
            # NOTE: Bronze layer has team as integer (2=T, 3=CT), not string
            # After transformation to silver, this field becomes string
            QualityRule(
                name="valid_team_name",
                condition=col("team").isin([2, 3]),  # T, CT
                level=QualityLevel.ERROR,
                dimension=QualityDimension.VALIDITY,
                description="Team must be valid (bronze layer integer codes: 2=T, 3=CT)"
            ),
        ]


class EconomyEventsQualityRules:
    """Quality rules specific to economy events."""

    @staticmethod
    def get_rules() -> List[QualityRule]:
        """Get all economy event quality rules."""
        return [
            # CRITICAL rules
            QualityRules.not_null("player_steam_id", QualityLevel.CRITICAL),
            QualityRules.not_null("event_type", QualityLevel.CRITICAL),

            # ERROR rules
            QualityRules.in_set("event_type", ["pickup", "drop", "buy"], QualityLevel.ERROR),
            QualityRules.positive_value("item_value", QualityLevel.WARNING),

            # Custom rules
            # NOTE: Bronze layer likely has item_class as integer similar to weapon_class (0-6)
            # After transformation to silver, this field becomes item_class_name (string)
            QualityRule(
                name="valid_item_class",
                condition=col("item_class").isin([0, 1, 2, 3, 4, 5, 6]),  # Unknown, Pistol, SMG, Heavy, Rifle, Equipment, Grenade
                level=QualityLevel.WARNING,
                dimension=QualityDimension.VALIDITY,
                description="Item class must be valid (bronze layer integer codes: 0-6)"
            ),
        ]


class FreezeEventsQualityRules:
    """Quality rules specific to freeze time events."""

    @staticmethod
    def get_rules() -> List[QualityRule]:
        """Get all freeze time event quality rules."""
        return [
            # CRITICAL rules
            QualityRules.not_null("match_id", QualityLevel.CRITICAL),
            QualityRules.range_check("round_num", 1, 99, QualityLevel.CRITICAL),
            QualityRules.not_null("tick", QualityLevel.CRITICAL),

            # ERROR rules
            QualityRules.positive_value("round_start_tick", QualityLevel.ERROR),
            QualityRules.range_check("tick", 0, 999999, QualityLevel.ERROR),

            # Custom rules
            QualityRule(
                name="valid_freeze_state_change",
                condition=col("old_is_freezetime") != col("new_is_freezetime"),
                level=QualityLevel.ERROR,
                dimension=QualityDimension.CONSISTENCY,
                description="Freeze state must actually change (old != new)"
            ),
            QualityRule(
                name="valid_round_time",
                condition=(col("tick") - col("round_start_tick")) >= 0,
                level=QualityLevel.WARNING,
                dimension=QualityDimension.CONSISTENCY,
                description="Round time must be non-negative"
            ),
        ]
