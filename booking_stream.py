import logging
import os
from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    explode,
    from_json,
    lit,
    rank,
    struct,
    to_json,
)
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from pyspark.sql.window import Window

logger = logging.getLogger(__name__)

from booking_analytics import AnalyticsConfig, init_analytics, run_bi_analytics
from booking_dashboard import DashboardConfig, extract_dashboard_metrics, init_dashboard
from booking_storing import StoringConfig, init_storing, store_booking_batch


def load_env_config() -> dict[str, str]:
    """Load and validate core environment variables for the streaming pipeline."""
    load_dotenv()

    config = {
        "KAFKA_BOOTSTRAP_SERVERS": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        "BOOKING_TOPIC": os.getenv("BOOKING_TOPIC", "booking_events"),
        "SPARK_APP_NAME": os.getenv("SPARK_APP_NAME", "MovieBookingStreaming"),
        "SPARK_LOCAL_DIR": os.getenv("SPARK_LOCAL_DIR", "C:/spark-tmp"),
        "STREAM_CHECKPOINT_PATH": os.getenv(
            "STREAM_CHECKPOINT_PATH",
            f"{os.getenv('HDFS_URI', 'hdfs://localhost:9017').rstrip('/')}/checkpoints/booking_stream_v1",
        ),
        "MYSQL_HOST": os.getenv("MYSQL_HOST", ""),
        "MYSQL_PORT": os.getenv("MYSQL_PORT", ""),
        "MYSQL_DATABASE": os.getenv("MYSQL_DATABASE", ""),
        "MYSQL_USER": os.getenv("MYSQL_USER", ""),
        "MYSQL_PASSWORD": os.getenv("MYSQL_PASSWORD", ""),
        "CONFLICT_TOPIC": os.getenv("CONFLICT_TOPIC", "booking_conflicts"),
        "CONFLICT_RATE_WARN_THRESHOLD": os.getenv("CONFLICT_RATE_WARN_THRESHOLD", "0.30"),
    }

    required_keys = [
        "MYSQL_HOST",
        "MYSQL_PORT",
        "MYSQL_DATABASE",
        "MYSQL_USER",
        "MYSQL_PASSWORD",
    ]
    missing = [k for k in required_keys if not config[k]]
    if missing:
        raise RuntimeError(f"Missing required environment variables: {', '.join(missing)}")

    os.makedirs(config["SPARK_LOCAL_DIR"], exist_ok=True)
    return config


def create_spark_session(env_cfg: dict[str, str]) -> SparkSession:
    """Create and configure the SparkSession."""
    spark_local_dir = env_cfg["SPARK_LOCAL_DIR"]
    spark = (
        SparkSession.builder
        .appName(env_cfg["SPARK_APP_NAME"])
        .config("spark.local.dir", spark_local_dir)
        .config("spark.hadoop.hadoop.tmp.dir", spark_local_dir)
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "1")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0,"
            "com.mysql:mysql-connector-j:9.4.0",
        )
        .config(
            "spark.hadoop.fs.file.impl",
            "org.apache.hadoop.fs.RawLocalFileSystem",
        )
        .config(
            "spark.hadoop.fs.hdfs.impl",
            "org.apache.hadoop.hdfs.DistributedFileSystem",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def get_booking_event_schema() -> StructType:
    """Define incoming Kafka booking event JSON schema."""
    return StructType([
        StructField("booking_id", StringType(), True),
        StructField("movie_id", StringType(), True),
        StructField("movie_name", StringType(), True),
        StructField("city", StringType(), True),
        StructField("theater", StringType(), True),
        StructField("tickets", IntegerType(), True),
        StructField("ticket_price", DoubleType(), True),
        StructField("concession_amount", DoubleType(), True),
        StructField("discount_amount", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("booking_status", StringType(), True),
        StructField("booking_time", StringType(), True),
        StructField("booking_date", StringType(), True),
        StructField("booking_hour", IntegerType(), True),
        StructField("revenue_category", StringType(), True),
        StructField("showtime_id", StringType(), True),
        StructField("seat_ids", ArrayType(IntegerType()), True),
    ])


def create_kafka_stream(spark: SparkSession, env_cfg: dict[str, str]) -> DataFrame:
    """Initialize Kafka source stream and parse raw JSON payloads."""
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", env_cfg["KAFKA_BOOTSTRAP_SERVERS"])
        .option("subscribe", env_cfg["BOOKING_TOPIC"])
        .option("startingOffsets", os.getenv("KAFKA_STARTING_OFFSETS", "latest"))
        .option("failOnDataLoss", "false")
        .load()
    )

    return (
        raw_stream
        .selectExpr("CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), get_booking_event_schema()).alias("data"))
        .select("data.*")
    )


def detect_conflicts(batch_df: DataFrame) -> DataFrame:
    """Label each event in the batch as a conflict winner (null) or loser (SEAT_CONFLICT).

    Steps:
    1. Explode seat_ids into (booking_id, showtime_id, seat_id) rows.
    2. Window over (showtime_id, seat_id) ordered by booking_time ASC, booking_id ASC;
       rank each row — rank 1 is the winner for that seat.
    3. Collect the booking_ids that appear with rank > 1 in at least one conflicting pair.
       A pair is only a conflict when two or more bookings share the same (showtime_id, seat_id),
       so single-occupant seats produce rank 1 only and are never losers.
    4. Left-join back to batch_df; set conflict_reason = "SEAT_CONFLICT" for losers, null otherwise.
    """
    if batch_df.rdd.isEmpty():
        return batch_df.withColumn("conflict_reason", lit(None).cast(StringType()))

    # Step 1: explode seat_ids
    exploded = (
        batch_df
        .select("booking_id", "showtime_id", "booking_time", explode("seat_ids").alias("seat_id"))
    )

    # Step 2: rank within each (showtime_id, seat_id) group
    seat_window = (
        Window
        .partitionBy("showtime_id", "seat_id")
        .orderBy(col("booking_time").asc(), col("booking_id").asc())
    )
    ranked = exploded.withColumn("seat_rank", rank().over(seat_window))

    # Step 3: collect loser booking_ids — rank > 1 in any conflicting pair.
    # A pair is conflicting only when at least one row has rank > 1, meaning
    # there were multiple bookings for that seat. Using rank > 1 directly gives
    # us this: if only one booking exists for a seat, its rank is 1 and it never
    # appears here.
    losers = (
        ranked
        .filter(col("seat_rank") > 1)
        .select("booking_id")
        .distinct()
    )

    # Step 4: left-join and assign conflict_reason
    labelled = (
        batch_df
        .join(losers, on="booking_id", how="left_anti")  # winners / clean
        .withColumn("conflict_reason", lit(None).cast(StringType()))
        .unionByName(
            batch_df
            .join(losers, on="booking_id", how="left_semi")  # losers
            .withColumn("conflict_reason", lit("SEAT_CONFLICT"))
        )
    )

    return labelled


def route_dead_letters(
    losers_df: DataFrame,
    conflict_topic: str,
    kafka_servers: str,
    batch_id: int = -1,
) -> None:
    """Publish each conflict-loser row as a JSON message to the dead-letter Kafka topic.

    Serialises all columns (original fields + conflict_reason) to a JSON string and
    writes them via the Spark kafka sink.  Failures are logged at WARNING level and
    swallowed so the clean path continues uninterrupted.  An empty DataFrame is a
    no-op (Requirement 5.5).
    """
    if losers_df.rdd.isEmpty():
        return

    try:
        (
            losers_df
            .select(to_json(struct("*")).alias("value"))
            .write
            .format("kafka")
            .option("kafka.bootstrap.servers", kafka_servers)
            .option("topic", conflict_topic)
            .save()
        )
    except Exception as exc:
        record_count = losers_df.count()
        logger.warning(
            "Dead-letter write failed for batch %s (%d records): %s",
            batch_id,
            record_count,
            exc,
        )


def log_conflict_stats(
    batch_id: int,
    total: int,
    clean: int,
    conflicts: int,
    by_showtime: list,
    threshold: float = 0.30,
) -> None:
    """Log per-batch conflict statistics to stdout.

    Always logs one summary line (Requirement 6.1).
    Logs an additional WARNING line when conflict_rate > threshold (Requirement 6.2).
    Logs the top-3 showtime_ids by conflict count when at least one conflict exists (Requirement 6.3).

    Args:
        batch_id:    Spark micro-batch identifier.
        total:       Total number of events in the batch.
        clean:       Number of conflict-free (winner) events.
        conflicts:   Number of conflict-loser events.
        by_showtime: List of (showtime_id, conflict_count) tuples sorted descending by count.
        threshold:   Conflict-rate threshold above which a WARNING is emitted (default 0.30).
    """
    # Requirement 6.1 — always log a summary line
    logger.info(
        "Batch %s stats: total=%d  clean=%d  conflicts=%d",
        batch_id,
        total,
        clean,
        conflicts,
    )

    # Requirement 6.2 — high-rate warning (guard against zero-total to avoid ZeroDivisionError)
    if total > 0 and conflicts / total > threshold:
        conflict_rate = conflicts / total
        logger.warning(
            "HIGH CONFLICT RATE — batch %s: conflict_rate=%.4f (threshold=%.4f)",
            batch_id,
            conflict_rate,
            threshold,
        )

    # Requirement 6.3 — top-3 showtime_ids when at least one conflict is present
    if conflicts > 0:
        top3 = by_showtime[:3]
        for showtime_id, count in top3:
            logger.info(
                "Batch %s conflict hotspot: showtime_id=%s  conflicts=%d",
                batch_id,
                showtime_id,
                count,
            )


def build_batch_processor(
    spark: SparkSession,
    storing_cfg: StoringConfig,
    dashboard_cfg: DashboardConfig,
    analytics_cfg: AnalyticsConfig,
    env_cfg: dict,
):
    """Call branches for long-term storing, dashboard data preparation and analytics."""
    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        # --- Conflict detection and routing (Requirements 3.6, 4.1-4.5, 5.3) ---

        # Step 1: label every row as winner (conflict_reason=null) or loser (SEAT_CONFLICT)
        labelled_df = detect_conflicts(batch_df)

        # Step 2: split into clean (winners) and losers
        clean_df = labelled_df.filter(col("conflict_reason").isNull())
        losers_df = labelled_df.filter(col("conflict_reason") == "SEAT_CONFLICT")

        # Step 3: route losers to dead-letter Kafka topic (Requirement 5.3)
        route_dead_letters(
            losers_df,
            env_cfg["CONFLICT_TOPIC"],
            env_cfg["KAFKA_BOOTSTRAP_SERVERS"],
            batch_id=batch_id,
        )

        # Step 4: collect stats for observability logging (Requirements 6.1-6.3)
        total = labelled_df.count()
        conflicts = losers_df.count()
        clean = total - conflicts

        if conflicts > 0:
            by_showtime = (
                losers_df
                .groupBy("showtime_id")
                .count()
                .orderBy(col("count").desc())
                .limit(3)
                .rdd
                .map(lambda r: (r["showtime_id"], r["count"]))
                .collect()
            )
        else:
            by_showtime = []

        # Step 5: log per-batch conflict statistics
        log_conflict_stats(batch_id, total, clean, conflicts, by_showtime)

        # Step 6: drop conflict-layer columns so branches see the pre-feature schema
        # (Requirements 4.4, 4.5, 8.1-8.3)
        final_df = clean_df.drop("conflict_reason", "showtime_id", "seat_ids")

        # Branch 1
        stored_df = store_booking_batch(spark, final_df, batch_id, storing_cfg)

        # Branch 2
        dashboard_ctx = extract_dashboard_metrics(
            spark, stored_df, batch_id, dashboard_cfg,
        )

        # Branch 3
        run_bi_analytics(
            spark, stored_df, batch_id, analytics_cfg,
            dashboard_context=dashboard_ctx,
        )

    return process_batch


def main() -> None:
    env_cfg = load_env_config()
    spark = create_spark_session(env_cfg)

    storing_cfg = init_storing(spark, StoringConfig.from_env())
    dashboard_cfg = init_dashboard(spark, DashboardConfig.from_env())
    analytics_cfg = init_analytics(spark, AnalyticsConfig.from_env())

    parsed_stream_df = create_kafka_stream(spark, env_cfg)
    batch_handler = build_batch_processor(
        spark=spark,
        storing_cfg=storing_cfg,
        dashboard_cfg=dashboard_cfg,
        analytics_cfg=analytics_cfg,
        env_cfg=env_cfg,
    )

    query = (
        parsed_stream_df.writeStream
        .foreachBatch(batch_handler)
        .outputMode("append")
        .option("checkpointLocation", env_cfg["STREAM_CHECKPOINT_PATH"])
        .start()
    )

    try:
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()