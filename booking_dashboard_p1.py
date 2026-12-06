from datetime import timedelta
import math
from typing import TYPE_CHECKING, Any, Optional
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.column import Column
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

if TYPE_CHECKING:
    from booking_dashboard import DashboardConfig


def init_page1(spark: SparkSession, config: "DashboardConfig") -> None:
    """Validate Page 1 configuration parameters before streaming starts."""
    if config.forecast_horizon_days < 1:
        raise ValueError("forecast_horizon_days must be >= 1")
    if not (0.0 < config.ema_alpha <= 1.0):
        raise ValueError("ema_alpha must be in (0, 1]")
    if not (
        0.0
        <= config.occupancy_slow_max
        <= config.occupancy_moderate_max
        <= config.occupancy_high_max
        <= config.occupancy_sold_out_max
    ):
        raise ValueError("Occupancy tier thresholds must be non-decreasing.")


def _read_mysql_ref(spark: SparkSession, config: "DashboardConfig", table: str) -> DataFrame:
    """Read a reference/operational MySQL table using shared DashboardConfig."""
    jdbc_url = (
        f"jdbc:mysql://{config.mysql_host}:{config.mysql_port}/{config.mysql_database}"
        "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Ho_Chi_Minh"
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


def _register_page1_udfs(config: "DashboardConfig") -> dict[str, Any]:
    """Register UDFs for occupancy classification, time slots, and CEO health score."""
    
    def _occupancy_tier_expr(ratio_col: Column) -> Column:
        """Native Spark SQL expression for occupancy classification buckets."""
        return (
            F.when(
                ratio_col.isNull() | (ratio_col <= F.lit(config.occupancy_slow_max)),
                F.lit("Slow"),
            )
            .when(
                ratio_col <= F.lit(config.occupancy_moderate_max),
                F.lit("Moderate"),
            )
            .when(
                ratio_col <= F.lit(config.occupancy_high_max),
                F.lit("High"),
            )
            .otherwise(F.lit("Sold-out"))
        )

    def _time_slot_expr(hour_col: Column) -> Column:
        """Native Spark SQL expression for booking/showtime hour buckets."""
        return (
            F.when(hour_col.isNull(), F.lit("UNKNOWN"))
            .when((hour_col >= F.lit(6)) & (hour_col < F.lit(12)), F.lit("MORNING"))
            .when((hour_col >= F.lit(12)) & (hour_col < F.lit(17)), F.lit("AFTERNOON"))
            .when((hour_col >= F.lit(17)) & (hour_col < F.lit(22)), F.lit("EVENING_PEAK"))
            .otherwise(F.lit("LATE_NIGHT"))
        )

    def _ceo_health_score_expr(
        conf_rate_col: Column,
        occ_pct_col: Column,
        attach_rate_col: Column,
    ) -> Column:
        """Native Spark SQL expression for CEO health score (0-100)."""
        conf_clamped = F.greatest(F.lit(0.0), F.least(F.lit(1.0), F.coalesce(conf_rate_col, F.lit(0.0))))
        occ_clamped = F.greatest(
            F.lit(0.0),
            F.least(F.lit(1.0), F.coalesce(occ_pct_col, F.lit(0.0)) / F.lit(100.0)),
        )
        att_clamped = F.greatest(F.lit(0.0), F.least(F.lit(1.0), F.coalesce(attach_rate_col, F.lit(0.0))))

        raw_score = (
            F.lit(0.45) * conf_clamped
            + F.lit(0.35) * occ_clamped
            + F.lit(0.20) * att_clamped
        ) * F.lit(100.0)
        return F.round(raw_score, 2).cast(DoubleType())

    return {
        "classify_occupancy_tier": _occupancy_tier_expr,
        "bucket_time_slot": _time_slot_expr,
        "compute_ceo_health_score": _ceo_health_score_expr,
    }


def _enrich_page1_base(
    spark: SparkSession,
    batch_df: DataFrame,
    config: "DashboardConfig",
    udfs: dict[str, Any],
) -> DataFrame:
    """
    Join streaming bookings with dimension/showtime/seat tables using broadcast joins
    for small lookup tables and key-aligned joins for larger tables.
    Couple seats are counted as 1 seat unit.
    """
    bucket_time_slot = udfs["bucket_time_slot"]

    cities_df = F.broadcast(
        _read_mysql_ref(spark, config, "cities").select("city_id", "city_name")
    )
    theaters_df = F.broadcast(
        _read_mysql_ref(spark, config, "theaters").select(
            "theater_id", "city_id", F.col("name").alias("dim_theater_name")
        )
    )
    auditoriums_df = F.broadcast(
        _read_mysql_ref(spark, config, "auditoriums").select(
            "auditorium_id", "theater_id", "screen_format", "total_seats"
        )
    )
    seats_df = F.broadcast(
        _read_mysql_ref(spark, config, "seats").select(
            "seat_id", "auditorium_id", "seat_type", "is_active"
        )
    )

    bookings_df = _read_mysql_ref(spark, config, "bookings").select(
        "booking_id", "showtime_id"
    )
    showtimes_df = _read_mysql_ref(spark, config, "showtimes").select(
        "showtime_id", "auditorium_id", "show_date", "start_time"
    )
    booking_seats_df = _read_mysql_ref(spark, config, "booking_seats").select(
        "booking_id", "showtime_id", "seat_id"
    )

    capacity_by_seat_type = (
        seats_df.filter(F.col("is_active") == True)  # noqa: E712
        .groupBy("auditorium_id", "seat_type")
        .agg(F.countDistinct("seat_id").alias("seat_type_capacity"))
    )

    booked_seats_enriched = (
        booking_seats_df.join(seats_df, on="seat_id", how="left")
        .groupBy(
            "booking_id",
            "showtime_id",
            F.coalesce(F.col("seat_type"), F.lit("STANDARD")).alias("seat_type"),
        )
        .agg(F.count("*").alias("booked_seat_units"))
    )

    return (
        batch_df.alias("b")
        .join(showtimes_df.alias("st"), on="movie_id", how="left")
        .join(auditoriums_df.alias("aud"), on="auditorium_id", how="left")
        .join(theaters_df.alias("th"), on="theater_id", how="left")
        .join(cities_df.alias("ct"), on="city_id", how="left")
        .join(
            booked_seats_enriched.alias("bs"),
            on=["booking_id", "showtime_id"],
            how="left",
        )
        .join(
            capacity_by_seat_type.alias("cap"),
            on=["auditorium_id", "seat_type"],
            how="left",
        )
        .withColumn("screen_format", F.coalesce(F.col("screen_format"), F.lit("2D")))
        .withColumn("seat_type", F.coalesce(F.col("seat_type"), F.lit("STANDARD")))
        .withColumn(
            "effective_seats_booked",
            F.coalesce(F.col("bs.booked_seat_units"), F.col("b.tickets")).cast(LongType()),
        )
        .withColumn(
            "seat_total_capacity",
            F.coalesce(
                F.col("cap.seat_type_capacity"),
                F.col("aud.total_seats"),
                F.col("b.tickets"),
            ).cast(LongType()),
        )
        .withColumn(
            "show_hour",
            F.coalesce(
                F.hour(F.col("st.start_time")).cast(IntegerType()),
                F.col("b.booking_hour").cast(IntegerType()),
            ),
        )
        .withColumn("time_slot", bucket_time_slot(F.col("show_hour")))
        .withColumn(
            "confirmed_revenue",
            F.when(F.col("b.booking_status") == "CONFIRMED", F.col("b.total_amount"))
            .otherwise(F.lit(0))
            .cast(LongType()),
        )
        .withColumn(
            "gross_revenue",
            F.coalesce(F.col("b.gross_amount"), F.col("b.total_amount")).cast(LongType()),
        )
        .withColumn(
            "concession_revenue",
            F.when(F.col("b.booking_status") == "CONFIRMED", F.col("b.concession_amount"))
            .otherwise(F.lit(0))
            .cast(LongType()),
        )
        .withColumn(
            "discount_total",
            F.coalesce(F.col("b.discount_amount"), F.lit(0)).cast(LongType()),
        )
    )


def _build_overview_df(enriched_df: DataFrame, udfs: dict[str, Any]) -> DataFrame:
    """Build Page 1 CEO overview metrics with status pivot, window shares, and DoD lag."""
    classify_tier = udfs["classify_occupancy_tier"]
    compute_health = udfs["compute_ceo_health_score"]

    group_cols = [
        "city",
        "theater",
        "screen_format",
        "time_slot",
        "seat_type",
        "booking_date",
    ]

    pivoted_status = (
        enriched_df.groupBy(*group_cols)
        .pivot("booking_status", ["CONFIRMED", "CANCELLED"])
        .agg(F.countDistinct("booking_id"))
        .withColumn("confirmed_bookings", F.coalesce(F.col("CONFIRMED"), F.lit(0)).cast(LongType()))
        .withColumn("cancelled_bookings", F.coalesce(F.col("CANCELLED"), F.lit(0)).cast(LongType()))
        .drop("CONFIRMED", "CANCELLED")
    )

    metrics_agg = enriched_df.groupBy(*group_cols).agg(
        F.sum("effective_seats_booked").cast(LongType()).alias("effective_seats_booked"),
        F.max("seat_total_capacity").cast(LongType()).alias("seat_total_capacity"),
        F.sum("confirmed_revenue").cast(LongType()).alias("confirmed_revenue"),
        F.sum("gross_revenue").cast(LongType()).alias("gross_revenue"),
        F.sum("discount_total").cast(LongType()).alias("discount_total"),
        F.sum("concession_revenue").cast(LongType()).alias("concession_revenue"),
        F.avg(F.when(F.col("concession_revenue") > 0, 1.0).otherwise(0.0)).alias(
            "concession_attach_rate"
        ),
    )

    combined = pivoted_status.join(metrics_agg, on=group_cols, how="inner")

    overall_win = Window.partitionBy("booking_date")
    city_win = Window.partitionBy("city", "booking_date")
    dod_win = Window.partitionBy(
        "city", "theater", "screen_format", "time_slot", "seat_type"
    ).orderBy("booking_date")

    with_ratios = (
        combined.withColumn(
            "total_bookings",
            (F.col("confirmed_bookings") + F.col("cancelled_bookings")).cast(LongType()),
        )
        .withColumn(
            "confirmation_rate",
            F.when(
                F.col("total_bookings") > 0,
                F.col("confirmed_bookings").cast(DoubleType()) / F.col("total_bookings"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "occupancy_ratio_pct",
            F.when(
                F.col("seat_total_capacity") > 0,
                F.least(
                    F.lit(100.0),
                    (F.col("effective_seats_booked").cast(DoubleType()) / F.col("seat_total_capacity"))
                    * 100.0,
                ),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("occupancy_tier", classify_tier(F.col("occupancy_ratio_pct")))
        .withColumn("network_revenue_day", F.sum("confirmed_revenue").over(overall_win))
        .withColumn("city_revenue_day", F.sum("confirmed_revenue").over(city_win))
        .withColumn(
            "revenue_share_overall",
            F.when(
                F.col("network_revenue_day") > 0,
                F.col("confirmed_revenue").cast(DoubleType()) / F.col("network_revenue_day"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "revenue_share_city",
            F.when(
                F.col("city_revenue_day") > 0,
                F.col("confirmed_revenue").cast(DoubleType()) / F.col("city_revenue_day"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "prev_day_revenue",
            F.coalesce(F.lag("confirmed_revenue", 1).over(dod_win), F.lit(0)).cast(LongType()),
        )
        .withColumn(
            "revenue_dod_change_pct",
            F.when(
                F.col("prev_day_revenue") > 0,
                ((F.col("confirmed_revenue") - F.col("prev_day_revenue")).cast(DoubleType())
                 / F.col("prev_day_revenue"))
                * 100.0,
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "ceo_health_score",
            compute_health(
                F.col("confirmation_rate"),
                F.col("occupancy_ratio_pct"),
                F.col("concession_attach_rate"),
            ),
        )
    )

    return with_ratios.select(
        "city",
        "theater",
        "screen_format",
        "time_slot",
        "seat_type",
        "booking_date",
        "confirmed_bookings",
        "cancelled_bookings",
        "total_bookings",
        F.round("confirmation_rate", 4).alias("confirmation_rate"),
        "effective_seats_booked",
        "seat_total_capacity",
        F.round("occupancy_ratio_pct", 2).alias("occupancy_ratio_pct"),
        "occupancy_tier",
        "confirmed_revenue",
        "gross_revenue",
        "discount_total",
        "concession_revenue",
        F.round("revenue_share_overall", 4).alias("revenue_share_overall"),
        F.round("revenue_share_city", 4).alias("revenue_share_city"),
        "prev_day_revenue",
        F.round("revenue_dod_change_pct", 2).alias("revenue_dod_change_pct"),
        "ceo_health_score",
    )


def _build_demand_forecast_df(
    spark: SparkSession,
    batch_df: DataFrame,
    config: "DashboardConfig",
) -> DataFrame:
    """Compute 14-day movie demand forecast (by city and ALL_CITIES) using EMA."""
    out_schema = StructType([
        StructField("forecast_date", DateType(), False),
        StructField("movie_id", StringType(), False),
        StructField("movie_name", StringType(), False),
        StructField("city", StringType(), False),
        StructField("horizon_day", IntegerType(), False),
        StructField("historical_tickets", LongType(), False),
        StructField("ema_daily_tickets", DoubleType(), False),
        StructField("predicted_tickets", DoubleType(), False),
        StructField("lower_bound_tickets", DoubleType(), False),
        StructField("upper_bound_tickets", DoubleType(), False),
        StructField("model_version", StringType(), False),
    ])

    daily_movie_city = (
        batch_df.filter(F.col("booking_status") == "CONFIRMED")
        .groupBy("booking_date", "movie_id", "movie_name", "city")
        .agg(F.sum("tickets").cast(LongType()).alias("historical_tickets"))
    )

    daily_movie_overall = (
        daily_movie_city.groupBy("booking_date", "movie_id", "movie_name")
        .agg(F.sum("historical_tickets").cast(LongType()).alias("historical_tickets"))
        .withColumn("city", F.lit("ALL_CITIES"))
    )

    rows = daily_movie_city.unionByName(daily_movie_overall).collect()
    if not rows:
        return spark.createDataFrame([], schema=out_schema)

    grouped: dict[tuple[str, str, str], list[tuple[Any, int]]] = {}
    for r in rows:
        key = (r["movie_id"], r["movie_name"], r["city"])
        grouped.setdefault(key, []).append((r["booking_date"], int(r["historical_tickets"])))

    alpha = config.ema_alpha
    horizon = config.forecast_horizon_days
    records: list[tuple[Any, ...]] = []

    for (movie_id, movie_name, city), pts in grouped.items():
        pts.sort(key=lambda item: item[0])
        ema = float(pts[0][1])
        residuals: list[float] = []

        for idx, (_, qty) in enumerate(pts):
            if idx > 0:
                residuals.append(float(qty) - ema)
                ema = alpha * float(qty) + (1.0 - alpha) * ema

        last_date, last_hist = pts[-1]
        sigma = (
            math.sqrt(sum(err * err for err in residuals) / len(residuals))
            if residuals
            else max(1.0, 0.2 * ema)
        )

        for h in range(1, horizon + 1):
            target_date = last_date + timedelta(days=h)
            margin = 1.28 * sigma * math.sqrt(h)
            records.append((
                target_date,
                movie_id,
                movie_name,
                city,
                h,
                int(last_hist),
                round(ema, 2),
                round(max(0.0, ema), 2),
                round(max(0.0, ema - margin), 2),
                round(max(0.0, ema + margin), 2),
                f"{config.forecast_model_type}_v1",
            ))

    return spark.createDataFrame(records, schema=out_schema)


def build_page1_datasets(
    spark: SparkSession,
    df: DataFrame,
    batch_id: int,
    config: "DashboardConfig",
) -> dict[str, DataFrame]:
    """
    Page 1 entry point called by booking_dashboard.py.
    Returns {"overview_df": ..., "forecast_df": ...}.
    """
    _ = batch_id
    udfs = _register_page1_udfs(config)
    enriched_df = _enrich_page1_base(spark, df, config, udfs).persist()
    try:
        overview_df = _build_overview_df(enriched_df, udfs)
        forecast_df = _build_demand_forecast_df(spark, enriched_df, config)
        return {
            "overview_df": overview_df,
            "forecast_df": forecast_df,
        }
    finally:
        enriched_df.unpersist()