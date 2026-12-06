from datetime import datetime
from typing import TYPE_CHECKING, Any, Optional

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType

if TYPE_CHECKING:
    from booking_dashboard import DashboardConfig


def init_page2(spark: SparkSession, config: "DashboardConfig") -> None:
    """Validate Page 2 configuration parameters before streaming starts."""
    _ = spark
    if not config.table_concessions:
        raise ValueError("table_concessions cannot be empty in DashboardConfig.")


def _read_mysql_ref(spark: SparkSession, config: "DashboardConfig", table: str) -> DataFrame:
    """Read a reference or transactional MySQL table via Spark JDBC."""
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


def _register_page2_udfs() -> dict[str, Any]:
    """Register custom UDFs for Page 2 concession rules."""

    @F.udf(returnType=StringType())
    def classify_expiry_status(expires_at: Optional[datetime]) -> str:
        if expires_at is None:
            return "NO_EXPIRY"
        now = datetime.now()
        if expires_at < now:
            return "EXPIRED"
        remaining_hours = (expires_at - now).total_seconds() / 3600.0
        if remaining_hours <= 72.0:
            return "EXPIRING_SOON"
        return "ACTIVE"

    @F.udf(returnType=StringType())
    def bucket_booking_time_slot(hour_val: Optional[int]) -> str:
        if hour_val is None:
            return "UNKNOWN"
        if 6 <= hour_val < 12:
            return "MORNING"
        if 12 <= hour_val < 17:
            return "AFTERNOON"
        if 17 <= hour_val < 22:
            return "EVENING_PEAK"
        return "LATE_NIGHT"

    return {
        "classify_expiry_status": classify_expiry_status,
        "bucket_booking_time_slot": bucket_booking_time_slot,
    }


def _build_concessions_df(
    spark: SparkSession,
    batch_df: DataFrame,
    config: "DashboardConfig",
) -> DataFrame:
    """
    Build Page 2 concession analytics dataset covering:
    - Bookings with concessions by city, theater, and time slot (count & ratio)
    - Popular concessions overall and by membership_tier + voucher usage
    - Standalone vs. combo quantities (ratio & difference)
    """
    udfs = _register_page2_udfs()
    classify_expiry = udfs["classify_expiry_status"]
    bucket_slot = udfs["bucket_booking_time_slot"]

    # Broadcast small catalog/reference tables
    concessions_df = F.broadcast(
        _read_mysql_ref(spark, config, "concessions").select(
            "concession_id",
            F.col("name").alias("concession_name"),
            "item_type",
            "category",
            F.col("price").cast(LongType()).alias("unit_price"),
            "expires_at",
            "is_available",
        )
    )
    combo_items_df = F.broadcast(
        _read_mysql_ref(spark, config, "combo_items").select(
            "combo_id",
            "component_id",
            F.col("quantity").cast(LongType()).alias("combo_component_qty"),
        )
    )
    users_df = F.broadcast(
        _read_mysql_ref(spark, config, "users").select(
            "user_id",
            "membership_tier",
        )
    )

    # Transactional tables for concession line items and booking metadata
    bookings_mysql_df = _read_mysql_ref(spark, config, "bookings").select(
        "booking_id",
        "user_id",
        "voucher_id",
        "booking_status",
    )
    booking_concessions_df = _read_mysql_ref(spark, config, "booking_concessions").select(
        "booking_id",
        "concession_id",
        F.col("quantity").cast(LongType()).alias("ordered_qty"),
    )

    # Enrich streaming batch with time_slot and booking context
    stream_ctx = (
        batch_df.alias("s")
        .withColumn(
            "time_slot",
            F.coalesce(F.col("time_slot"), bucket_slot(F.col("booking_hour").cast(IntegerType()))),
        )
        .join(bookings_mysql_df.alias("bk"), on="booking_id", how="left")
        .join(users_df.alias("u"), on="user_id", how="left")
        .withColumn(
            "membership_tier",
            F.coalesce(F.col("u.membership_tier"), F.lit("MEMBER")),
        )
        .withColumn(
            "used_voucher_flag",
            F.when(
                F.col("bk.voucher_id").isNotNull() | (F.coalesce(F.col("s.discount_amount"), F.lit(0)) > 0),
                F.lit(1),
            )
            .otherwise(F.lit(0))
            .cast(IntegerType()),
        )
        .withColumn(
            "effective_status",
            F.coalesce(F.col("bk.booking_status"), F.col("s.booking_status")),
        )
    )

    confirmed_stream = stream_ctx.filter(F.col("effective_status") == "CONFIRMED").persist()

    try:
        # Total confirmed bookings per (city, theater, time_slot) for attach ratio
        slot_totals = (
            confirmed_stream.groupBy("city", "theater", "time_slot")
            .agg(F.countDistinct("booking_id").alias("total_confirmed_bookings"))
        )

        # Join confirmed bookings with concession line items and catalog metadata
        # 2. Compute line_revenue on lines_joined (1 row per booking_concessions line)
        lines_joined = (
            confirmed_stream.join(booking_concessions_df.alias("bc"), on="booking_id", how="inner")
            .join(
                concessions_df.alias("c"),
                F.col("bc.concession_id") == F.col("c.concession_id"),
                how="inner",
            )
            .withColumn("expiry_status", classify_expiry(F.col("c.expires_at")))
            .withColumn(
                "line_revenue",
                (F.col("bc.ordered_qty") * F.coalesce(F.col("c.unit_price"), F.lit(0))).cast(LongType()),
            )
            .withColumn(
                "standalone_qty",
                F.when(F.col("c.item_type") == "SINGLE", F.col("bc.ordered_qty"))
                .otherwise(F.lit(0))
                .cast(LongType()),
            )
            .withColumn(
                "combo_direct_qty",
                F.when(F.col("c.item_type") == "COMBO", F.col("bc.ordered_qty"))
                .otherwise(F.lit(0))
                .cast(LongType()),
            )
        )

        # Expand combo items into component quantities so items bought in combos are tracked
        combo_expanded = (
            lines_joined.filter(F.col("c.item_type") == "COMBO")
            .join(
                combo_items_df.alias("ci"),
                F.col("c.concession_id") == F.col("ci.combo_id"),
                how="left",
            )
            .withColumn(
                "combo_implied_qty",
                (
                    F.col("combo_direct_qty")
                    * F.coalesce(F.col("ci.combo_component_qty"), F.lit(1))
                ).cast(LongType()),
            )
        )

        # Unpivot/stack standalone and combo quantities into a unified per-row representation
        standalone_part = lines_joined.select(
            "city",
            "theater",
            "time_slot",
            F.col("c.concession_id").alias("concession_id"),
            F.col("c.concession_name").alias("concession_name"),
            F.col("c.item_type").alias("item_type"),
            F.col("c.category").alias("category"),
            "expiry_status",
            "membership_tier",
            "used_voucher_flag",
            "booking_id",
            "standalone_qty",
            F.lit(0).cast(LongType()).alias("combo_implied_qty"),
            F.col("line_revenue").alias("concession_revenue"),
        )

        combo_part = combo_expanded.select(
            "city",
            "theater",
            "time_slot",
            F.col("c.concession_id").alias("concession_id"),
            F.col("c.concession_name").alias("concession_name"),
            F.col("c.item_type").alias("item_type"),
            F.col("c.category").alias("category"),
            "expiry_status",
            "membership_tier",
            "used_voucher_flag",
            "booking_id",
            F.lit(0).cast(LongType()).alias("standalone_qty"),
            "combo_implied_qty",
            F.lit(0).cast(LongType()).alias("concession_revenue"),
        )

        unified_lines = standalone_part.unionByName(combo_part)

        group_cols = [
            "city",
            "theater",
            "time_slot",
            "concession_id",
            "concession_name",
            "item_type",
            "category",
            "expiry_status",
            "membership_tier",
            "used_voucher_flag",
        ]

        agg_df = (
            unified_lines.groupBy(*group_cols)
            .agg(
                F.countDistinct("booking_id").cast(LongType()).alias("concession_bookings"),
                F.sum("standalone_qty").cast(LongType()).alias("standalone_qty"),
                F.sum("combo_implied_qty").cast(LongType()).alias("combo_implied_qty"),
                F.sum("concession_revenue").cast(LongType()).alias("concession_revenue"),
            )
            .join(slot_totals, on=["city", "theater", "time_slot"], how="left")
            .withColumn(
                "total_confirmed_bookings",
                F.coalesce(F.col("total_confirmed_bookings"), F.lit(0)).cast(LongType()),
            )
            .withColumn(
                "concession_attach_ratio",
                F.when(
                    F.col("total_confirmed_bookings") > 0,
                    F.col("concession_bookings").cast(DoubleType())
                    / F.col("total_confirmed_bookings"),
                ).otherwise(F.lit(0.0)),
            )
            .withColumn(
                "total_component_qty",
                (F.col("standalone_qty") + F.col("combo_implied_qty")).cast(LongType()),
            )
            .withColumn(
                "combo_vs_single_ratio",
                F.when(
                    F.col("standalone_qty") > 0,
                    F.col("combo_implied_qty").cast(DoubleType()) / F.col("standalone_qty"),
                )
                .when(F.col("combo_implied_qty") > 0, F.lit(999.0))
                .otherwise(F.lit(0.0)),
            )
            .withColumn(
                "standalone_vs_combo_diff",
                (F.col("standalone_qty") - F.col("combo_implied_qty")).cast(LongType()),
            )
        )

        # Rank popular concessions within each (membership_tier, used_voucher_flag) segment
        segment_rank_win = Window.partitionBy("membership_tier", "used_voucher_flag").orderBy(
            F.desc("total_component_qty"),
            F.desc("concession_revenue"),
        )

        ranked_df = agg_df.withColumn(
            "segment_rank",
            F.dense_rank().over(segment_rank_win).cast(IntegerType()),
        )

        return ranked_df.select(
            "city",
            "theater",
            "time_slot",
            "concession_id",
            "item_type",
            "membership_tier",
            "used_voucher_flag",
            "concession_name",
            "category",
            "expiry_status",
            "concession_bookings",
            "total_confirmed_bookings",
            F.round("concession_attach_ratio", 4).alias("concession_attach_ratio"),
            "standalone_qty",
            "combo_implied_qty",
            "total_component_qty",
            F.round("combo_vs_single_ratio", 4).alias("combo_vs_single_ratio"),
            "standalone_vs_combo_diff",
            "concession_revenue",
            "segment_rank",
        )
    finally:
        confirmed_stream.unpersist()


def build_page2_datasets(
    spark: SparkSession,
    df: DataFrame,
    batch_id: int,
    config: "DashboardConfig",
    page1_context: Optional[dict[str, Any]] = None,
) -> dict[str, DataFrame]:
    """
    Page 2 entry point called by booking_dashboard.py.
    Returns {"concessions_df": ...}.
    """
    _ = (batch_id, page1_context)
    concessions_df = _build_concessions_df(spark, df, config)

    print("Page 2 executed successfully.")

    return {
        "concessions_df": concessions_df,
    }