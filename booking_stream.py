import os
from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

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


def build_batch_processor(
    spark: SparkSession,
    storing_cfg: StoringConfig,
    dashboard_cfg: DashboardConfig,
    analytics_cfg: AnalyticsConfig,
):
    """Call branches for long-term storing, dashboard data preparation and analytics."""
    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        # Branch 1
        stored_df = store_booking_batch(spark, batch_df, batch_id, storing_cfg)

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