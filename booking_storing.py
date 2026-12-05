from dataclasses import dataclass
import os
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    current_timestamp,
    expr,
    from_utc_timestamp,
    greatest,
    hour,
    length,
    lit,
    lower,
    row_number,
    to_date,
    to_timestamp,
    trim,
    upper,
    when,
)
from pyspark.sql.types import LongType, StringType
from pyspark.sql.window import Window


@dataclass(frozen=True)
class StoringConfig:
    """
    Configuration for long-term HDFS storage (Branch 1).
    Including: HDFS-related config, seat constraint, revenue threshold
    """

    hdfs_base_uri: str
    hdfs_booking_path: str
    hdfs_quarantine_path: str
    hdfs_checkpoint_path: str
    file_format: str = "parquet"
    write_mode: str = "append"
    compression: str = "snappy"
    partition_cols: tuple[str, ...] = ("booking_date",)
    min_tickets_per_booking: int = 1
    max_tickets_per_booking: int = 8
    revenue_medium_threshold_vnd: int = 200_000
    revenue_high_threshold_vnd: int = 500_000
    write_quarantine: bool = True

    @classmethod
    def from_env(cls) -> "StoringConfig":
        base_uri = os.getenv("HDFS_URI", "hdfs://localhost:9017").rstrip("/")
        booking_path = os.getenv(
            "HDFS_BOOKING_PATH",
            f"{base_uri}/booking/booking_analytics",
        )
        quarantine_path = os.getenv(
            "HDFS_QUARANTINE_PATH",
            f"{base_uri}/booking/booking_quarantine",
        )
        checkpoint_path = os.getenv(
            "HDFS_STORING_CHECKPOINT_PATH",
            f"{base_uri}/checkpoints/booking_storing_v1",
        )
        partition_raw = os.getenv("HDFS_PARTITION_COLS", "booking_date")
        partition_cols = tuple(
            col_name.strip()
            for col_name in partition_raw.split(",")
            if col_name.strip()
        )
        return cls(
            hdfs_base_uri=base_uri,
            hdfs_booking_path=booking_path,
            hdfs_quarantine_path=quarantine_path,
            hdfs_checkpoint_path=checkpoint_path,
            file_format=os.getenv("HDFS_FILE_FORMAT", "parquet"),
            write_mode=os.getenv("HDFS_WRITE_MODE", "append"),
            compression=os.getenv("HDFS_COMPRESSION", "snappy"),
            partition_cols=partition_cols,
            min_tickets_per_booking=int(os.getenv("MIN_TICKETS_PER_BOOKING", "1")),
            max_tickets_per_booking=int(os.getenv("MAX_TICKETS_PER_BOOKING", "8")),
            revenue_medium_threshold_vnd=int(
                os.getenv("REVENUE_MEDIUM_THRESHOLD_VND", "200000")
            ),
            revenue_high_threshold_vnd=int(
                os.getenv("REVENUE_HIGH_THRESHOLD_VND", "500000")
            ),
            write_quarantine=os.getenv("HDFS_WRITE_QUARANTINE", "true").lower() == "true",
        )


def init_storing(
    spark: SparkSession,
    config: Optional[StoringConfig] = None,
) -> StoringConfig:
    """Initialize and validate configuration for HDFS storing."""
    cfg = config or StoringConfig.from_env()
    if not cfg.hdfs_booking_path:
        raise ValueError("HDFS booking path cannot be empty.")
    if cfg.min_tickets_per_booking < 1 or cfg.max_tickets_per_booking < cfg.min_tickets_per_booking:
        raise ValueError("Invalid ticket count bounds in StoringConfig.")
    return cfg


def _normalize_strings_and_types(df: DataFrame) -> DataFrame:
    """Trim string fields, normalize status/location casing, and cast numeric columns."""
    parsed_ts = coalesce(
        to_timestamp(col("booking_time"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"),
        to_timestamp(col("booking_time"), "yyyy-MM-dd'T'HH:mm:ss.SSS"),
        to_timestamp(col("booking_time"), "yyyy-MM-dd'T'HH:mm:ss"),
        to_timestamp(col("booking_time")),
    )
    vn_timestamp = from_utc_timestamp(parsed_ts, "Asia/Ho_Chi_Minh")

    return (
        df.withColumn("booking_id", trim(col("booking_id").cast(StringType())))
        .withColumn("movie_id", trim(col("movie_id").cast(StringType())))
        .withColumn("movie_name", trim(col("movie_name").cast(StringType())))
        .withColumn("city", trim(col("city").cast(StringType())))
        .withColumn("theater", trim(col("theater").cast(StringType())))
        .withColumn("booking_status", upper(trim(col("booking_status").cast(StringType()))))
        .withColumn("tickets", col("tickets").cast(LongType()))
        .withColumn("ticket_price", col("ticket_price").cast(LongType()))
        .withColumn("concession_amount", coalesce(col("concession_amount").cast(LongType()), lit(0)))
        .withColumn("discount_amount", coalesce(col("discount_amount").cast(LongType()), lit(0)))
        .withColumn("total_amount", col("total_amount").cast(LongType()))
        .withColumn("booking_time_parsed", vn_timestamp)
        .withColumn(
            "booking_date",
            coalesce(to_date(vn_timestamp), to_date(trim(col("booking_date")), "yyyy-MM-dd")),
        )
        .withColumn(
            "booking_hour",
            coalesce(hour(vn_timestamp).cast(LongType()), col("booking_hour").cast(LongType())),
        )
    )


def _enrich_booking_fields(df: DataFrame, config: StoringConfig) -> DataFrame:
    """Derive time-slot, financial helper columns, flags, and revenue bucket."""
    gross_before_discount = (col("tickets") * col("ticket_price")) + col("concession_amount")
    expected_total = greatest(
        lit(0),
        gross_before_discount - col("discount_amount"),
    ).cast(LongType())

    time_slot_expr = (
        when((col("booking_hour") >= 6) & (col("booking_hour") < 12), lit("MORNING"))
        .when((col("booking_hour") >= 12) & (col("booking_hour") < 17), lit("AFTERNOON"))
        .when((col("booking_hour") >= 17) & (col("booking_hour") < 22), lit("EVENING_PEAK"))
        .otherwise(lit("LATE_NIGHT"))
    )

    revenue_cat_expr = (
        when(col("total_amount") >= lit(config.revenue_high_high_threshold_vnd) if hasattr(config, "revenue_high_high_threshold_vnd") else col("total_amount") >= lit(config.revenue_high_threshold_vnd), lit("High"))
        .when(col("total_amount") >= lit(config.revenue_medium_threshold_vnd), lit("Medium"))
        .otherwise(lit("Low"))
    )

    return (
        df.withColumn("gross_amount", gross_before_discount.cast(LongType()))
        .withColumn("expected_total_amount", expected_total.cast(LongType()))
        .withColumn(
            "has_amount_discrepancy",
            col("total_amount") != expected_total.cast(LongType()),
        )
        .withColumn("has_concessions", col("concession_amount") > lit(0))
        .withColumn("has_discount", col("discount_amount") > lit(0))
        .withColumn("time_slot", time_slot_expr)
        .withColumn("revenue_category", revenue_cat_expr)
        .withColumn("ingested_at", current_timestamp())
    )


def _split_valid_and_invalid(df: DataFrame, config: StoringConfig) -> tuple[DataFrame, DataFrame]:
    """Separate valid rows from malformed rows and attach a rejection reason."""
    reason_expr = (
        when(col("booking_id").isNull() | (length(col("booking_id")) == 0), lit("MISSING_BOOKING_ID"))
        .when(col("movie_id").isNull() | (length(col("movie_id")) == 0), lit("MISSING_MOVIE_ID"))
        .when(col("city").isNull() | (length(col("city")) == 0), lit("MISSING_CITY"))
        .when(col("theater").isNull() | (length(col("theater")) == 0), lit("MISSING_THEATER"))
        .when(col("booking_time_parsed").isNull(), lit("INVALID_BOOKING_TIME"))
        .when(col("booking_date").isNull(), lit("INVALID_BOOKING_DATE"))
        .when(
            col("booking_hour").isNull()
            | (col("booking_hour") < lit(0))
            | (col("booking_hour") > lit(23)),
            lit("INVALID_BOOKING_HOUR"),
        )
        .when(
            ~col("booking_status").isin("CONFIRMED", "CANCELLED"),
            lit("INVALID_BOOKING_STATUS"),
        )
        .when(
            col("tickets").isNull()
            | (col("tickets") < lit(config.min_tickets_per_booking))
            | (col("tickets") > lit(config.max_tickets_per_booking)),
            lit("INVALID_TICKET_COUNT"),
        )
        .when(
            col("ticket_price").isNull() | (col("ticket_price") < lit(0)),
            lit("INVALID_TICKET_PRICE"),
        )
        .when(col("concession_amount") < lit(0), lit("NEGATIVE_CONCESSION_AMOUNT"))
        .when(col("discount_amount") < lit(0), lit("NEGATIVE_DISCOUNT_AMOUNT"))
        .when(
            col("total_amount").isNull() | (col("total_amount") < lit(0)),
            lit("INVALID_TOTAL_AMOUNT"),
        )
        .otherwise(lit(None).cast(StringType()))
    )

    tagged_df = df.withColumn("rejection_reason", reason_expr)
    valid_df = tagged_df.filter(col("rejection_reason").isNull()).drop("rejection_reason")
    invalid_df = tagged_df.filter(col("rejection_reason").isNotNull()).withColumn(
        "quarantined_at", current_timestamp()
    )
    return valid_df, invalid_df


def _deduplicate_batch(valid_df: DataFrame) -> DataFrame:
    """Deduplicate by booking_id within the micro-batch, keeping the latest timestamp."""
    dedup_window = Window.partitionBy("booking_id").orderBy(
        col("booking_time_parsed").desc_nulls_last(),
        col("ingested_at").desc_nulls_last(),
    )
    return (
        valid_df.withColumn("_rn", row_number().over(dedup_window))
        .filter(col("_rn") == 1)
        .drop("_rn")
        .withColumn("booking_time", col("booking_time_parsed"))
        .drop("booking_time_parsed")
    )

def _write_parquet(
    df: DataFrame,
    path: str,
    config: StoringConfig,
    partition_cols: tuple[str, ...],
) -> None:
    writer = (
        df.coalesce(1)
        .write.format(config.file_format)
        .mode(config.write_mode)
        .option("compression", config.compression)
    )
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(path)


def store_booking_batch(
    spark: SparkSession,
    df: DataFrame,
    batch_id: int,
    config: StoringConfig,
) -> DataFrame:
    """
    Branch 1 entry point: Clean, transform, and persist batch data to HDFS.
    Returns the cleaned/enriched DataFrame for downstream modules.
    """
    normalized_df = _normalize_strings_and_types(df)
    valid_raw_df, invalid_df = _split_valid_and_invalid(normalized_df, config)
    enriched_df = _enrich_booking_fields(valid_raw_df, config)
    cleaned_df = _deduplicate_batch(enriched_df).persist()

    try:
        valid_count = cleaned_df.count()
        invalid_count = invalid_df.count() if config.write_quarantine else 0

        print(
            f"[Branch 1 | Batch {batch_id}] Valid records: {valid_count}, "
            f"Quarantined records: {invalid_count}"
        )

        # if config.write_quarantine and invalid_count > 0:
        #     _write_parquet(
        #         invalid_df.withColumn("city_clean", lower(coalesce(col("city"), lit("unknown")))),
        #         config.hdfs_quarantine_path,
        #         config,
        #         partition_cols=("booking_date",),
        #     )

        # if valid_count > 0:
        #     _write_parquet(
        #         cleaned_df,
        #         config.hdfs_booking_path,
        #         config,
        #         partition_cols=config.partition_cols,
        #     )

        return cleaned_df
    finally:
        cleaned_df.unpersist()