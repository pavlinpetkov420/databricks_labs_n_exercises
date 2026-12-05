from pyspark.sql import DataFrame, functions as F
from retail_bundle import columns as C

def explode_lines(orders: DataFrame) -> DataFrame:
    return (
        orders
        .withColumn("order_ts", F.expr(C.ORDER_TS_EXPR))
        .select(
            F.col(C.ORDER_ID).cast("string").alias("order_id"),
            F.col(C.CUSTOMER_ID).cast("string").alias("customer_id"),
            "order_ts",
            F.explode(C.LINES).alias("l")
        ).select(
            "order_id", "customer_id", "order_ts",
            F.col(f"l.{C.LINE_PRODUCT_ID}").cast("string").alias("product_id"),
            F.col(f"l.{C.LINE_PRODUCT_NAME}").cast("string").alias("product_name"),
            F.col(f"l.{C.LINE_QTY}").cast("double").alias("qty"),
            F.col(f"l.{C.LINE_PRICE}").cast("double").alias("unit_price"),
        )
    )

def drop_invalid(lines: DataFrame) -> DataFrame:
    return (
        lines.filter(
           (F.col("qty") > 0) & (F.col("unit_price") > 0) & (F.col("customer_id").isNotNull()) 
        )
    )

def add_revenue(lines: DataFrame) -> DataFrame:
    return (
        lines.withColumn(
            "line_revenue",
            F.round(F.col("qty") * F.col("unit_price"), 2)
        )
    )

def daily_revenue(lines: DataFrame) -> DataFrame:
    return (
        lines.groupBy(F.to_date("order_ts").alias("day"))
        .agg(
            F.round(F.sum("line_revenue"), 2).alias("revenue"),
            F.countDistinct("order_ts").alias("orders")
        )
    )