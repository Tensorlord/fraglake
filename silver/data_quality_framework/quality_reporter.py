"""
Data Quality Reporting System for Silver Layer.

This module generates comprehensive quality reports, tracks metrics,
and exports quality data for monitoring and analysis.

Usage:
    from quality_reporter import QualityReporter

    reporter = QualityReporter()
    reporter.add_validation_result(validation_result)
    reporter.add_metrics(metrics)
    report = reporter.generate_report()
    reporter.save_report(report, "quality_report.json")
"""

from typing import Dict, List, Optional
from dataclasses import dataclass, field, asdict
from datetime import datetime
import json
from pathlib import Path

from .data_quality import QualityValidationResult, QualityLevel
from .quality_metrics import DatasetMetrics


@dataclass
class QualityReport:
    """Comprehensive quality report for a dataset."""
    dataset_name: str
    report_timestamp: datetime
    overall_quality_score: float
    validation_passed: bool

    # Summary stats
    total_records: int
    total_columns: int
    completeness_score: float
    uniqueness_score: float

    # Validation results
    total_rules_checked: int
    rules_passed: int
    rules_failed: int
    critical_failures: int
    error_failures: int
    warning_failures: int

    # Metrics
    dataset_metrics: Optional[Dict] = None
    validation_details: List[Dict] = field(default_factory=list)
    recommendations: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict:
        """Convert to dictionary for serialization."""
        return {
            "dataset_name": self.dataset_name,
            "report_timestamp": self.report_timestamp.isoformat(),
            "overall_quality_score": round(self.overall_quality_score, 2),
            "validation_passed": self.validation_passed,
            "summary": {
                "total_records": self.total_records,
                "total_columns": self.total_columns,
                "completeness_score": round(self.completeness_score, 2),
                "uniqueness_score": round(self.uniqueness_score, 2)
            },
            "validation_summary": {
                "total_rules_checked": self.total_rules_checked,
                "rules_passed": self.rules_passed,
                "rules_failed": self.rules_failed,
                "critical_failures": self.critical_failures,
                "error_failures": self.error_failures,
                "warning_failures": self.warning_failures
            },
            "dataset_metrics": self.dataset_metrics,
            "validation_details": self.validation_details,
            "recommendations": self.recommendations
        }

    def to_json(self, pretty: bool = True) -> str:
        """Convert to JSON string."""
        indent = 2 if pretty else None
        return json.dumps(self.to_dict(), indent=indent)

    def print_summary(self):
        """Print a human-readable summary."""
        print("=" * 80)
        print(f"DATA QUALITY REPORT: {self.dataset_name}")
        print("=" * 80)
        print(f"Timestamp: {self.report_timestamp.isoformat()}")
        print(f"Overall Quality Score: {self.overall_quality_score:.2f}%")
        print(f"Validation Status: {'PASSED' if self.validation_passed else 'FAILED'}")
        print()
        print("SUMMARY STATISTICS:")
        print(f"  Total Records: {self.total_records:,}")
        print(f"  Total Columns: {self.total_columns}")
        print(f"  Completeness: {self.completeness_score:.2f}%")
        print(f"  Uniqueness: {self.uniqueness_score:.2f}%")
        print()
        print("VALIDATION RESULTS:")
        print(f"  Rules Checked: {self.total_rules_checked}")
        print(f"  Rules Passed: {self.rules_passed}")
        print(f"  Rules Failed: {self.rules_failed}")
        if self.critical_failures > 0:
            print(f"  ❌ CRITICAL Failures: {self.critical_failures}")
        if self.error_failures > 0:
            print(f"  ⚠️  ERROR Failures: {self.error_failures}")
        if self.warning_failures > 0:
            print(f"  ⚡ WARNING Failures: {self.warning_failures}")
        print()

        if self.validation_details:
            print("FAILED RULES:")
            for detail in self.validation_details:
                if not detail.get("passed", True):
                    level_symbol = {"CRITICAL": "❌", "ERROR": "⚠️", "WARNING": "⚡"}.get(detail.get("level"), "ℹ️")
                    print(f"  {level_symbol} {detail['rule_name']}: {detail['pass_rate']:.2f}% passed")
            print()

        if self.recommendations:
            print("RECOMMENDATIONS:")
            for rec in self.recommendations:
                print(f"  • {rec}")
            print()

        print("=" * 80)


class QualityReporter:
    """
    Main quality reporting system.

    Example:
        reporter = QualityReporter()

        # Add validation results
        reporter.add_validation_result(validation_result)

        # Add metrics
        reporter.add_metrics(metrics)

        # Generate report
        report = reporter.generate_report()
        report.print_summary()

        # Save report
        reporter.save_report(report, "output/quality_report.json")
    """

    def __init__(self):
        self.validation_results: List[QualityValidationResult] = []
        self.metrics: Optional[DatasetMetrics] = None

    def add_validation_result(self, result: QualityValidationResult) -> 'QualityReporter':
        """Add a validation result to the report."""
        self.validation_results.append(result)
        return self

    def add_metrics(self, metrics: DatasetMetrics) -> 'QualityReporter':
        """Add dataset metrics to the report."""
        self.metrics = metrics
        return self

    def generate_report(self) -> QualityReport:
        """Generate comprehensive quality report."""
        if not self.validation_results and not self.metrics:
            raise ValueError("No validation results or metrics to report")

        # Use first validation result for main stats, or derive from metrics
        if self.validation_results:
            primary_validation = self.validation_results[0]
            dataset_name = primary_validation.dataset_name
            total_records = primary_validation.total_records
            validation_passed = primary_validation.passed
        else:
            dataset_name = self.metrics.dataset_name
            total_records = self.metrics.total_records
            validation_passed = True

        # Aggregate validation results
        total_rules = sum(len(v.rule_results) for v in self.validation_results)
        rules_passed = sum(
            sum(1 for r in v.rule_results if r.success)
            for v in self.validation_results
        )
        rules_failed = total_rules - rules_passed

        critical_failures = sum(
            sum(1 for r in v.rule_results if r.level == QualityLevel.CRITICAL and r.failed)
            for v in self.validation_results
        )
        error_failures = sum(
            sum(1 for r in v.rule_results if r.level == QualityLevel.ERROR and r.failed)
            for v in self.validation_results
        )
        warning_failures = sum(
            sum(1 for r in v.rule_results if r.level == QualityLevel.WARNING and r.failed)
            for v in self.validation_results
        )

        # Get metrics values
        if self.metrics:
            total_columns = self.metrics.total_columns
            completeness_score = self.metrics.overall_completeness
            uniqueness_score = (
                100 - (self.metrics.duplicate_count / self.metrics.total_records * 100)
                if self.metrics.total_records > 0 else 100
            )
            overall_quality_score = self.metrics.quality_score
            dataset_metrics = self.metrics.to_dict()
        else:
            total_columns = 0
            completeness_score = 100.0
            uniqueness_score = 100.0
            overall_quality_score = (
                sum(v.quality_score for v in self.validation_results) / len(self.validation_results)
                if self.validation_results else 0.0
            )
            dataset_metrics = None

        # Compile validation details
        validation_details = []
        for validation in self.validation_results:
            for rule_result in validation.rule_results:
                validation_details.append({
                    "rule_name": rule_result.rule_name,
                    "level": rule_result.level.value,
                    "dimension": rule_result.dimension.value,
                    "passed": rule_result.success,
                    "pass_rate": round(rule_result.pass_rate, 2),
                    "failed_records": rule_result.failed_records,
                    "total_records": rule_result.total_records
                })

        # Generate recommendations
        recommendations = self._generate_recommendations(
            completeness_score, uniqueness_score, critical_failures,
            error_failures, warning_failures, validation_details
        )

        return QualityReport(
            dataset_name=dataset_name,
            report_timestamp=datetime.now(),
            overall_quality_score=overall_quality_score,
            validation_passed=validation_passed,
            total_records=total_records,
            total_columns=total_columns,
            completeness_score=completeness_score,
            uniqueness_score=uniqueness_score,
            total_rules_checked=total_rules,
            rules_passed=rules_passed,
            rules_failed=rules_failed,
            critical_failures=critical_failures,
            error_failures=error_failures,
            warning_failures=warning_failures,
            dataset_metrics=dataset_metrics,
            validation_details=validation_details,
            recommendations=recommendations
        )

    def _generate_recommendations(
        self,
        completeness: float,
        uniqueness: float,
        critical_failures: int,
        error_failures: int,
        warning_failures: int,
        validation_details: List[Dict]
    ) -> List[str]:
        """Generate actionable recommendations based on quality issues."""
        recommendations = []

        # Completeness recommendations
        if completeness < 95:
            recommendations.append(
                f"Data completeness is {completeness:.2f}%. "
                f"Consider investigating null values and implementing imputation strategies."
            )

        # Uniqueness recommendations
        if uniqueness < 95:
            recommendations.append(
                f"Data uniqueness is {uniqueness:.2f}%. "
                f"Review duplicate handling logic and key column definitions."
            )

        # Critical failures
        if critical_failures > 0:
            recommendations.append(
                f"Found {critical_failures} CRITICAL quality failures. "
                f"These must be resolved before production use."
            )

        # Error failures
        if error_failures > 5:
            recommendations.append(
                f"Found {error_failures} ERROR-level quality issues. "
                f"Review error rules and data sources."
            )

        # Warning failures
        if warning_failures > 10:
            recommendations.append(
                f"Found {warning_failures} WARNING-level issues. "
                f"While not blocking, these should be investigated."
            )

        # Specific field recommendations
        low_pass_rate_fields = [
            d for d in validation_details
            if not d["passed"] and d["pass_rate"] < 50
        ]

        if low_pass_rate_fields:
            field_names = [d["rule_name"] for d in low_pass_rate_fields[:3]]
            recommendations.append(
                f"Fields with < 50% pass rate: {', '.join(field_names)}. "
                f"Prioritize fixing these fields."
            )

        # Overall recommendations
        if not recommendations:
            recommendations.append("Data quality is good. Continue monitoring for anomalies.")

        return recommendations

    def save_report(self, report: QualityReport, file_path: str):
        """
        Save report to JSON file.

        Args:
            report: QualityReport to save
            file_path: Path to output JSON file
        """
        # Ensure directory exists
        Path(file_path).parent.mkdir(parents=True, exist_ok=True)

        # Write JSON
        with open(file_path, 'w') as f:
            f.write(report.to_json())

        print(f"✅ Quality report saved to: {file_path}")

    def save_summary(self, report: QualityReport, file_path: str):
        """
        Save a simplified summary report.

        Args:
            report: QualityReport to summarize
            file_path: Path to output text file
        """
        # Ensure directory exists
        Path(file_path).parent.mkdir(parents=True, exist_ok=True)

        with open(file_path, 'w') as f:
            f.write(f"DATA QUALITY SUMMARY: {report.dataset_name}\n")
            f.write(f"{'=' * 80}\n")
            f.write(f"Timestamp: {report.report_timestamp.isoformat()}\n")
            f.write(f"Quality Score: {report.overall_quality_score:.2f}%\n")
            f.write(f"Validation: {'PASSED' if report.validation_passed else 'FAILED'}\n")
            f.write(f"Records: {report.total_records:,}\n")
            f.write(f"Completeness: {report.completeness_score:.2f}%\n")
            f.write(f"Uniqueness: {report.uniqueness_score:.2f}%\n")
            f.write(f"\nRules: {report.rules_passed}/{report.total_rules_checked} passed\n")
            f.write(f"Critical Failures: {report.critical_failures}\n")
            f.write(f"Error Failures: {report.error_failures}\n")
            f.write(f"Warning Failures: {report.warning_failures}\n")

            if report.recommendations:
                f.write(f"\nRECOMMENDATIONS:\n")
                for rec in report.recommendations:
                    f.write(f"  • {rec}\n")

        print(f"✅ Quality summary saved to: {file_path}")


class QualityTrendAnalyzer:
    """
    Analyze quality trends over time.

    Example:
        analyzer = QualityTrendAnalyzer()
        analyzer.load_reports("output/reports/")
        trends = analyzer.analyze_trends()
        print(trends)
    """

    def __init__(self):
        self.reports: List[QualityReport] = []

    def load_reports(self, directory: str):
        """Load all quality reports from a directory."""
        report_files = Path(directory).glob("*.json")

        for file_path in report_files:
            with open(file_path, 'r') as f:
                report_dict = json.load(f)
                # Simplified loading - would need full deserialization logic
                self.reports.append(report_dict)

    def analyze_trends(self) -> Dict:
        """Analyze quality trends across loaded reports."""
        if not self.reports:
            return {}

        # Sort by timestamp
        sorted_reports = sorted(
            self.reports,
            key=lambda r: r.get("report_timestamp", "")
        )

        # Calculate trends
        quality_scores = [r.get("overall_quality_score", 0) for r in sorted_reports]
        completeness_scores = [
            r.get("summary", {}).get("completeness_score", 0)
            for r in sorted_reports
        ]

        return {
            "total_reports": len(sorted_reports),
            "quality_score_trend": {
                "first": quality_scores[0] if quality_scores else 0,
                "last": quality_scores[-1] if quality_scores else 0,
                "average": sum(quality_scores) / len(quality_scores) if quality_scores else 0,
                "improving": quality_scores[-1] > quality_scores[0] if len(quality_scores) > 1 else None
            },
            "completeness_trend": {
                "first": completeness_scores[0] if completeness_scores else 0,
                "last": completeness_scores[-1] if completeness_scores else 0,
                "average": sum(completeness_scores) / len(completeness_scores) if completeness_scores else 0
            }
        }
