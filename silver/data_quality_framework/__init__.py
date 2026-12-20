"""
Data Quality Framework for Silver Layer Transformations.

This package provides a comprehensive framework for data quality validation,
filtering, cleaning, metrics collection, and quality reporting.

Main Components:
- DataQualityChecker: Core validation and quality checking
- Filters: Outlier detection, position validation, business rules, temporal filters
- Cleaners: Null handling, string normalization, numeric cleaning, duplicate handling
- Quality Metrics: Metrics collection and statistical profiling
- Quality Reporter: Quality reporting and trend analysis

Usage:
    from silver_transformations.data_quality_framework import (
        DataQualityChecker, QualityRule, QualityLevel,
        OutlierFilter, NullHandler, MetricsCollector, QualityReporter
    )
"""

# Core data quality validation
from .data_quality import (
    QualityLevel,
    QualityDimension,
    QualityRule,
    QualityCheckResult,
    QualityValidationResult,
    DataQualityChecker,
    QualityRules,
    KillEventsQualityRules,
    DamageEventsQualityRules,
    PlayerStatesQualityRules,
    TeamStatesQualityRules,
    EconomyEventsQualityRules,
    FreezeEventsQualityRules,
)

# Filtering functionality
from .filters import (
    FilterResult,
    OutlierFilter,
    PositionFilter,
    BusinessRuleFilter,
    TemporalFilter,
    CompositeFilter,
)

# Data cleaning functionality
from .cleaners import (
    CleaningResult,
    NullHandler,
    StringNormalizer,
    NumericCleaner,
    DuplicateHandler,
    CompositeCleaner,
    EventCleaners,
)

# Quality metrics and profiling
from .quality_metrics import (
    ColumnMetrics,
    DatasetMetrics,
    MetricsCollector,
    StatisticalProfiler,
    DataQualityDashboard,
)

# Quality reporting and trend analysis
from .quality_reporter import (
    QualityReport,
    QualityReporter,
    QualityTrendAnalyzer,
)

__all__ = [
    # Core validation
    "QualityLevel",
    "QualityDimension",
    "QualityRule",
    "QualityCheckResult",
    "QualityValidationResult",
    "DataQualityChecker",
    "QualityRules",
    "KillEventsQualityRules",
    "DamageEventsQualityRules",
    "PlayerStatesQualityRules",
    "TeamStatesQualityRules",
    "EconomyEventsQualityRules",
    "FreezeEventsQualityRules",
    # Filters
    "FilterResult",
    "OutlierFilter",
    "PositionFilter",
    "BusinessRuleFilter",
    "TemporalFilter",
    "CompositeFilter",
    # Cleaners
    "CleaningResult",
    "NullHandler",
    "StringNormalizer",
    "NumericCleaner",
    "DuplicateHandler",
    "CompositeCleaner",
    "EventCleaners",
    # Metrics
    "ColumnMetrics",
    "DatasetMetrics",
    "MetricsCollector",
    "StatisticalProfiler",
    "DataQualityDashboard",
    # Reporting
    "QualityReport",
    "QualityReporter",
    "QualityTrendAnalyzer",
]
