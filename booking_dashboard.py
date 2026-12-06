from dataclasses import dataclass, field
import os
import time
from typing import Any, Optional

import mysql.connector
from pyspark.sql import DataFrame, SparkSession

from booking_dashboard_p1 import build_page1_datasets, init_page1
from booking_dashboard_p2 import build_page2_datasets, init_page2
from booking_dashboard_p3 import build_page3_datasets, init_page3


@dataclass
class DashboardConfig:
    """Shared configuration for Branch 2 dashboard extraction and throttled MySQL writes."""

    mysql_host: str
    mysql_port: int
    mysql_database: str
    mysql_user: str
    mysql_password: str

    # Target MySQL summary tables across page modules
    table_ceo_overview: str = "dash_ceo_overview_city_theater"
    table_demand_forecast: str = "dash_movie_demand_forecast"
    table_concessions: str = "dash_concessions_summary"
    table_booking_behavior: str = "dash_booking_behavior_summary"
    table_payments: str = "dash_payment_methods_summary"

    # Seat occupation classification thresholds (%):
    # Slow: 0-15%, Moderate: 15-40%, High: 40-75%, Sold-out: 75-100%
    occupancy_slow_max: float = 15.0
    occupancy_moderate_max: float = 40.0
    occupancy_high_max: float = 75.0
    occupancy_sold_out_max: float = 100.0

    # 14-day demand forecast configuration (EMA active; Spark MLlib hook ready)
    forecast_horizon_days: int = 14
    forecast_model_type: str = "ema"  # "ema" | "mllib"
    ema_alpha: float = 0.3

    # Booking lead-time percentile targets
    lead_time_percentiles: tuple[float, ...] = (0.25, 0.5, 0.75, 0.9)

    # Throttle MySQL writes to every ~60-120s so live booking transactions stay fast
    mysql_write_interval_seconds: float = 90.0
    jdbc_batch_size: int = 500
    repartition_num: int = 4

    # Feature toggles per page module
    enable_page1: bool = True
    enable_page2: bool = False
    enable_page3: bool = False

    # Internal monotonic throttle & micro-batch accumulation state
    _last_mysql_write_monotonic: float = field(default=0.0, repr=False, compare=False)
    _buffered_batches: list[DataFrame] = field(default_factory=list, repr=False, compare=False)

    @classmethod
    def from_env(cls) -> "DashboardConfig":
        return cls(
            mysql_host=os.environ["MYSQL_HOST"],
            mysql_port=int(os.environ["MYSQL_PORT"]),
            mysql_database=os.environ["MYSQL_DATABASE"],
            mysql_user=os.environ["MYSQL_USER"],
            mysql_password=os.environ["MYSQL_PASSWORD"],
            table_ceo_overview=os.getenv(
                "DASH_TABLE_CEO_OVERVIEW", "dash_ceo_overview_city_theater"
            ),
            table_demand_forecast=os.getenv(
                "DASH_TABLE_DEMAND_FORECAST", "dash_movie_demand_forecast"
            ),
            table_concessions=os.getenv(
                "DASH_TABLE_CONCESSIONS", "dash_concessions_summary"
            ),
            table_booking_behavior=os.getenv(
                "DASH_TABLE_BOOKING_BEHAVIOR", "dash_booking_behavior_summary"
            ),
            table_payments=os.getenv(
                "DASH_TABLE_PAYMENTS", "dash_payment_methods_summary"
            ),

            occupancy_slow_max=float(os.getenv("OCCUPANCY_SLOW_MAX", "15.0")),
            occupancy_moderate_max=float(os.getenv("OCCUPANCY_MODERATE_MAX", "40.0")),
            occupancy_high_max=float(os.getenv("OCCUPANCY_HIGH_MAX", "75.0")),
            occupancy_sold_out_max=float(os.getenv("OCCUPANCY_SOLD_OUT_MAX", "100.0")),
            forecast_horizon_days=int(os.getenv("FORECAST_HORIZON_DAYS", "14")),
            forecast_model_type=os.getenv("FORECAST_MODEL_TYPE", "ema").lower(),
            ema_alpha=float(os.getenv("EMA_ALPHA", "0.3")),
            mysql_write_interval_seconds=float(
                os.getenv("DASHBOARD_MYSQL_WRITE_INTERVAL_SEC", "90.0")
            ),
            jdbc_batch_size=int(os.getenv("DASHBOARD_JDBC_BATCH_SIZE", "500")),
            repartition_num=int(os.getenv("DASHBOARD_REPARTITION_NUM", "4")),
            enable_page1=os.getenv("DASHBOARD_ENABLE_PAGE1", "true").lower() == "true",
            enable_page2=os.getenv("DASHBOARD_ENABLE_PAGE2", "true").lower() == "true",
            enable_page3=os.getenv("DASHBOARD_ENABLE_PAGE3", "true").lower() == "true",
        )


def jdbc_url(config: DashboardConfig) -> str:
    """Build JDBC connection string for MySQL."""
    return (
        f"jdbc:mysql://{config.mysql_host}:{config.mysql_port}/{config.mysql_database}"
        "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Ho_Chi_Minh"
    )


def read_mysql_table(spark: SparkSession, config: DashboardConfig, table: str) -> DataFrame:
    """Read a reference or transactional MySQL table via Spark JDBC."""
    return (
        spark.read.format("jdbc")
        .option("url", jdbc_url(config))
        .option("dbtable", table)
        .option("user", config.mysql_user)
        .option("password", config.mysql_password)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .load()
    )


def upsert_rows_to_mysql(
    rows: list[dict[str, Any]],
    table_name: str,
    conflict_cols: list[str],
    config: DashboardConfig,
) -> int:
    """Idempotently upsert list-of-dict records into a MySQL summary table."""
    if not rows:
        return 0

    columns = list(rows[0].keys())
    placeholders = ", ".join(["%s"] * len(columns))
    col_list_sql = ", ".join(f"`{c}`" for c in columns)
    update_cols = [c for c in columns if c not in conflict_cols]
    update_sql = ", ".join(f"`{c}` = VALUES(`{c}`)" for c in update_cols)

    sql = (
        f"INSERT INTO `{table_name}` ({col_list_sql}) "
        f"VALUES ({placeholders}) "
        f"ON DUPLICATE KEY UPDATE {update_sql}"
    )

    conn = mysql.connector.connect(
        host=config.mysql_host,
        port=config.mysql_port,
        database=config.mysql_database,
        user=config.mysql_user,
        password=config.mysql_password,
    )
    try:
        cursor = conn.cursor()
        payload = [tuple(r[c] for c in columns) for r in rows]
        for i in range(0, len(payload), config.jdbc_batch_size):
            cursor.executemany(sql, payload[i : i + config.jdbc_batch_size])
        conn.commit()
        cursor.close()
        return len(payload)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def upsert_dataframe_to_mysql(
    df: Optional[DataFrame],
    table_name: str,
    conflict_cols: list[str],
    config: DashboardConfig,
) -> int:
    """Collect a Spark DataFrame and upsert it into MySQL."""
    if df is None:
        return 0
    rows = [row.asDict(recursive=True) for row in df.collect()]
    return upsert_rows_to_mysql(rows, table_name, conflict_cols, config)


def init_dashboard(
    spark: SparkSession,
    config: Optional[DashboardConfig] = None,
) -> DashboardConfig:
    """Initialize DashboardConfig and delegate page-specific initialization."""
    cfg = config or DashboardConfig.from_env()
    if cfg.mysql_write_interval_seconds < 0:
        raise ValueError("mysql_write_interval_seconds must be >= 0")
    if not (0.0 < cfg.ema_alpha <= 1.0):
        raise ValueError("ema_alpha must be in (0, 1]")
    if cfg.repartition_num < 1:
        raise ValueError("repartition_num must be >= 1")

    if cfg.enable_page1:
        init_page1(spark, cfg)
    if cfg.enable_page2:
        init_page2(spark, cfg)
    if cfg.enable_page3:
        init_page3(spark, cfg)

    return cfg


def _union_buffered_batches(batches: list[DataFrame]) -> DataFrame:
    """Combine buffered micro-batches into a single DataFrame."""
    combined = batches[0]
    for extra_df in batches[1:]:
        combined = combined.unionByName(extra_df, allowMissingColumns=True)
    return combined


def extract_dashboard_metrics(
    spark: SparkSession,
    df: DataFrame,
    batch_id: int,
    config: DashboardConfig,
    prior_context: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """
    Branch 2 entry point: Buffers micro-batches, throttles MySQL summary writes
    to the configured interval (~60-120s), calls enabled page builders
    (p1, p2, p3), upserts results into MySQL, and returns context for Branch 3.
    """
    config._buffered_batches.append(df)

    now = time.monotonic()
    elapsed = now - config._last_mysql_write_monotonic
    should_flush = (
        config._last_mysql_write_monotonic == 0.0
        or elapsed >= config.mysql_write_interval_seconds
    )

    if not should_flush:
        return {
            "batch_id": batch_id,
            "mysql_flushed": False,
            "buffered_batches": len(config._buffered_batches),
            "prior_context": prior_context,
        }

    combined_df = _union_buffered_batches(config._buffered_batches)
    working_df = combined_df.repartition(config.repartition_num, "movie_id").persist()

    try:
        if working_df.rdd.isEmpty():
            config._buffered_batches.clear()
            config._last_mysql_write_monotonic = now
            return {
                "batch_id": batch_id,
                "mysql_flushed": True,
                "rows_written": 0,
                "prior_context": prior_context,
            }

        page_outputs: dict[str, Any] = {}
        written_counts: dict[str, int] = {}

        if config.enable_page1:
            p1_result = build_page1_datasets(spark, working_df, batch_id, config)
            page_outputs["page1"] = p1_result
            written_counts["ceo_overview"] = upsert_dataframe_to_mysql(
                p1_result.get("overview_df"),
                config.table_ceo_overview,
                ["city", "theater", "screen_format", "time_slot", "seat_type", "booking_date"],
                config,
            )
            written_counts["demand_forecast"] = upsert_dataframe_to_mysql(
                p1_result.get("forecast_df"),
                config.table_demand_forecast,
                ["forecast_date", "movie_id", "city", "horizon_day"],
                config,
            )

        if config.enable_page2:
            p2_result = build_page2_datasets(
                spark,
                working_df,
                batch_id,
                config,
                page1_context=page_outputs.get("page1"),
            )
            page_outputs["page2"] = p2_result
            written_counts["concessions"] = upsert_dataframe_to_mysql(
                p2_result.get("concessions_df"),
                config.table_concessions,
                ["city", "theater", "time_slot", "concession_id", "item_type", "membership_tier", "used_voucher_flag"],
                config,
            )

        if config.enable_page3:
            p3_result = build_page3_datasets(
                spark,
                working_df,
                batch_id,
                config,
                prior_pages=page_outputs,
            )
            page_outputs["page3"] = p3_result
            written_counts["booking_behavior"] = upsert_dataframe_to_mysql(
                p3_result.get("booking_behavior_df"),
                config.table_booking_behavior,
                ["metric_scope", "dimension_key", "booking_date"],
                config,
            )
            written_counts["payments"] = upsert_dataframe_to_mysql(
                p3_result.get("payments_df"),
                config.table_payments,
                ["payment_method", "payment_status", "booking_date"],
                config,
            )

        config._buffered_batches.clear()
        config._last_mysql_write_monotonic = now

        return {
            "batch_id": batch_id,
            "mysql_flushed": True,
            "rows_written": written_counts,
            "pages": page_outputs,
            "prior_context": prior_context,
        }
    finally:
        working_df.unpersist()