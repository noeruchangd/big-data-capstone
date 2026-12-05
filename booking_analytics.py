import os
from dataclasses import dataclass
from typing import Any, Optional
from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True)
class AnalyticsConfig:
    """Configuration for BI reporting, insight functions, and troubleshooting indices (Branch 3)."""
    report_output_path: str
    report_format: str = "parquet"
    unsuccessful_payment_statuses: tuple[str, ...] = ("FAILED", "REFUNDED")
    high_failure_rate_threshold: float = 0.15  # 15% alert threshold for troubleshooting indices
    enable_bi_export: bool = True

    @classmethod
    def from_env(cls) -> "AnalyticsConfig":
        base_uri = os.getenv("HDFS_URI", "hdfs://localhost:9017").rstrip("/")
        default_report_path = f"{base_uri}/analytics/bi_reports"
        return cls(
            report_output_path=os.getenv("BI_REPORT_OUTPUT_PATH", default_report_path),
            report_format=os.getenv("BI_REPORT_FORMAT", "parquet"),
            unsuccessful_payment_statuses=tuple(
                s.strip()
                for s in os.getenv("UNSUCCESSFUL_PAYMENT_STATUSES", "FAILED,REFUNDED").split(",")
                if s.strip()
            ),
            high_failure_rate_threshold=float(
                os.getenv("HIGH_FAILURE_RATE_THRESHOLD", "0.15")
            ),
            enable_bi_export=os.getenv("ENABLE_BI_EXPORT", "true").lower() == "true",
        )


def init_analytics(
    spark: SparkSession,
    config: Optional[AnalyticsConfig] = None,
) -> AnalyticsConfig:
    """Initialize and validate configuration for BI analytics and troubleshooting."""
    cfg = config or AnalyticsConfig.from_env()
    # TODO: Register predefined BI insight & troubleshooting functions
    return cfg


def run_bi_analytics(
    spark: SparkSession,
    df: DataFrame,
    batch_id: int,
    config: AnalyticsConfig,
    dashboard_context: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """
    Branch 3 entry point: Run predefined BI insight functions and troubleshooting
    indices using the batch DataFrame and outputs from Branch 1 / Branch 2.
    """
    # TODO: Implement predefined insight extractors and troubleshooting index checks
    return {
        "batch_id": batch_id,
        "dashboard_context": dashboard_context,
    }