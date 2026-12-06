from typing import TYPE_CHECKING, Any, Optional

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType

if TYPE_CHECKING:
    from booking_dashboard import DashboardConfig


def init_page3(spark: SparkSession, config: "DashboardConfig") -> None:
    _ = spark

    if not config.table_booking_behavior:
        raise ValueError("table_booking_behavior cannot be empty")

    if not config.table_payments:
        raise ValueError("table_payments cannot be empty")
    

def _read_mysql_ref(
    spark: SparkSession,
    config: "DashboardConfig",
    table: str,
) -> DataFrame:
    jdbc_url = (
        f"jdbc:mysql://{config.mysql_host}:{config.mysql_port}/"
        f"{config.mysql_database}"
        "?useSSL=false"
        "&allowPublicKeyRetrieval=true"
        "&serverTimezone=Asia/Ho_Chi_Minh"
    )

    return (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", table)
        .option("user", config.mysql_user)
        .option("password", config.mysql_password)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .load()
    )


def _register_page3_udfs() -> dict[str, Any]:
    @F.udf(StringType())
    def party_size_bucket(tickets: Optional[int]) -> str:
        if tickets is None:
            return "UNKNOWN"

        if tickets == 1:
            return "SOLO"

        if tickets == 2:
            return "DUO"

        if 3 <= tickets <= 5:
            return "GROUP"

        return "LARGE_GROUP"

    return {
        "party_size_bucket": party_size_bucket,
    }


def _build_booking_behavior_df(
    spark: SparkSession,
    batch_df: DataFrame,
    config: "DashboardConfig",
    party_bucket_udf: Any,
) -> DataFrame:
    """
    Produces:
        1. Seats Per Booking Distribution
        2. Booking Lead Time Percentiles
    """

    # Seats Per Booking
    confirmed_df = (
        batch_df.filter(F.col("booking_status") == "CONFIRMED")
        .withColumn(
            "party_size_bucket",
            party_bucket_udf(F.col("tickets")),
        )
    )

    seat_dist_df = (
        confirmed_df.groupBy(
            "booking_date",
            "tickets",
            "party_size_bucket",
        )
        .agg(
            F.countDistinct("booking_id")
            .cast(LongType())
            .alias("booking_count"),
            F.sum("tickets")
            .cast(LongType())
            .alias("total_seats"),
        )
    )

    seat_win = Window.partitionBy("booking_date")

    seat_dist_df = (
        seat_dist_df.withColumn(
            "day_total_seats",
            F.sum("total_seats").over(seat_win),
        )
        .withColumn(
            "seat_share_pct",
            F.round(
                F.when(
                    F.col("day_total_seats") > 0,
                    (F.col("total_seats") * 100.0)
                    / F.col("day_total_seats"),
                ).otherwise(F.lit(0.0)),
                2,
            ),
        )
        .select(
            F.lit("SEATS_PER_BOOKING").alias("metric_scope"),
            F.concat_ws(
                ":",
                F.col("party_size_bucket"),
                F.col("tickets").cast("string"),
            ).alias("dimension_key"),
            "booking_date",
            "booking_count",
            "total_seats",
            "seat_share_pct",
            F.lit(0.0).alias("lead_time_p25_hours"),
            F.lit(0.0).alias("lead_time_p50_hours"),
            F.lit(0.0).alias("lead_time_p75_hours"),
            F.lit(0.0).alias("lead_time_p90_hours"),
        )
    )

    # Lead Time Percentiles
    bookings_df = _read_mysql_ref(
        spark,
        config,
        "bookings",
    ).select(
        "booking_id",
        "showtime_id",
        "booked_at",
    )

    showtimes_df = _read_mysql_ref(
        spark,
        config,
        "showtimes",
    ).select(
        "showtime_id",
        "show_date",
        "start_time",
        "auditorium_id",
    )

    auditoriums_df = _read_mysql_ref(
        spark,
        config,
        "auditoriums",
    ).select(
        "auditorium_id",
        "screen_format",
    )

    lead_df = (
        batch_df.select(
            "booking_id",
            "booking_date",
            "movie_id",
            "city",
        )
        .join(bookings_df, "booking_id", "inner")
        .join(showtimes_df, "showtime_id", "inner")
        .join(auditoriums_df, "auditorium_id", "left")
        .withColumn(
            "show_datetime",
            F.to_timestamp(
                F.concat_ws(
                    " ",
                    F.col("show_date").cast("string"),
                    F.date_format(F.col("start_time"), "HH:mm:ss"),
                ),
                "yyyy-MM-dd HH:mm:ss",
            ),
        )
        .withColumn(
            "lead_time_hours",
            F.when(
                F.col("show_datetime").isNotNull()
                & F.col("booked_at").isNotNull(),
                (
                    F.unix_timestamp("show_datetime")
                    - F.unix_timestamp("booked_at")
                ) / 3600.0,
            ).otherwise(F.lit(0.0))
        )
        .filter(F.col("lead_time_hours") >= 0)
    )

    lead_pct_df = (
        lead_df.groupBy(
            "booking_date",
            "movie_id",
            "city",
            "screen_format",
        )
        .agg(
            F.countDistinct("booking_id")
            .cast(LongType())
            .alias("booking_count"),
            F.expr(
                "percentile_approx(lead_time_hours, 0.25)"
            )
            .cast(DoubleType())
            .alias("p25"),
            F.expr(
                "percentile_approx(lead_time_hours, 0.50)"
            )
            .cast(DoubleType())
            .alias("p50"),
            F.expr(
                "percentile_approx(lead_time_hours, 0.75)"
            )
            .cast(DoubleType())
            .alias("p75"),
            F.expr(
                "percentile_approx(lead_time_hours, 0.90)"
            )
            .cast(DoubleType())
            .alias("p90"),
        )
    )

    lead_behavior_df = lead_pct_df.select(
        F.lit("LEAD_TIME_PERCENTILES").alias(
            "metric_scope"
        ),
        F.concat_ws(
            "|",
            "movie_id",
            "city",
            "screen_format",
        ).alias("dimension_key"),
        "booking_date",
        "booking_count",
        F.lit(0).cast(LongType()).alias("total_seats"),
        F.lit(0.0).cast(DoubleType()).alias("seat_share_pct"),
        F.round("p25", 2).alias("lead_time_p25_hours"),
        F.round("p50", 2).alias("lead_time_p50_hours"),
        F.round("p75", 2).alias("lead_time_p75_hours"),
        F.round("p90", 2).alias("lead_time_p90_hours"),
    )

    return seat_dist_df.unionByName(
        lead_behavior_df,
        allowMissingColumns=True,
    )


# PAYMENTS
def _build_payments_df(
    spark: SparkSession,
    batch_df: DataFrame,
    config: "DashboardConfig",
) -> DataFrame:
    payments_df = _read_mysql_ref(
        spark,
        config,
        "payments",
    ).select(
        "booking_id",
        "payment_method",
        "amount",
        "status",
        "created_at",
        "paid_at",
    )

    joined = payments_df.join(
        batch_df.select(
            "booking_id",
            "booking_date",
        ),
        "booking_id",
        "left",
    )

    agg_df = (
        joined.groupBy(
            "payment_method",
            "status",
            "booking_date",
        )
        .agg(
            F.count("*")
            .cast(LongType())
            .alias("tx_count"),
            F.sum("amount")
            .cast(LongType())
            .alias("total_amount"),
            F.sum(
                F.when(
                    F.col("status").isin(
                        "FAILED",
                        "REFUNDED",
                    ),
                    1,
                ).otherwise(0)
            )
            .cast(LongType())
            .alias("unsuccessful_tx_count"),
        )
    )

    day_win = Window.partitionBy("booking_date")

    method_win = Window.partitionBy(
        "payment_method",
        "booking_date",
    )

    return (
        agg_df.withColumn(
            "day_total_tx",
            F.sum("tx_count").over(day_win),
        )
        .withColumn(
            "day_total_volume",
            F.sum("total_amount").over(day_win),
        )
        .withColumn(
            "method_total_tx",
            F.sum("tx_count").over(method_win),
        )
        .withColumn(
            "method_unsuccessful_tx",
            F.sum("unsuccessful_tx_count").over(method_win),
        )
        .withColumn(
            "method_tx_share",
            F.round(
                F.when(
                    F.col("day_total_tx") > 0,
                    F.col("tx_count") / F.col("day_total_tx"),
                ).otherwise(0.0),
                4,
            ),
        )
        .withColumn(
            "method_volume_share",
            F.round(
                F.when(
                    F.col("day_total_volume") > 0,
                    F.col("total_amount") / F.col("day_total_volume"),
                ).otherwise(0.0),
                4,
            ),
        )
        .withColumn(
            "unsuccessful_ratio",
            F.round(
                F.when(
                    F.col("method_total_tx") > 0,
                    F.col("method_unsuccessful_tx") / F.col("method_total_tx"),
                ).otherwise(0.0),
                4,
            ),
        )
        .select(
            "payment_method",
            F.col("status").alias("payment_status"),
            "booking_date",
            "tx_count",
            "total_amount",
            "method_tx_share",
            "method_volume_share",
            "unsuccessful_tx_count",
            "unsuccessful_ratio",
        )
    )

# ENTRY POINT
def build_page3_datasets(
    spark: SparkSession,
    df: DataFrame,
    batch_id: int,
    config: "DashboardConfig",
    prior_pages: Optional[dict[str, Any]] = None,
) -> dict[str, DataFrame]:
    _ = (batch_id, prior_pages)

    udfs = _register_page3_udfs()

    cached_df = df.persist()

    try:
        booking_behavior_df = (
            _build_booking_behavior_df(spark, cached_df, config, udfs["party_size_bucket"])
            .fillna({
                "booking_count": 0,
                "total_seats": 0,
                "seat_share_pct": 0.0,
                "lead_time_p25_hours": 0.0,
                "lead_time_p50_hours": 0.0,
                "lead_time_p75_hours": 0.0,
                "lead_time_p90_hours": 0.0,
            })
            .filter(F.col("booking_date").isNotNull())
        )

        payments_df = (
            _build_payments_df(spark, cached_df, config)
            .fillna({
                "tx_count": 0,
                "total_amount": 0,
                "method_tx_share": 0.0,
                "method_volume_share": 0.0,
                "unsuccessful_tx_count": 0,
                "unsuccessful_ratio": 0.0,
            })
            .filter(F.col("booking_date").isNotNull())
            .filter(F.col("payment_method").isNotNull())
            .filter(F.col("payment_status").isNotNull())
        )

        return {
            "booking_behavior_df": booking_behavior_df,
            "payments_df": payments_df,
        }

    finally:
        print("Page 3 executed successfully.")
        cached_df.unpersist()