import argparse
from pyspark.sql import SparkSession
from retail_bundle.transforms import explode_lines, drop_invalid, add_revenue, daily_revenue

def main():
    # Process Arguments
    p = argparse.ArgumentParser()
    for a in ("--catalog", "--schema", "--source"):
        p.add_argument(a, required=True)
    a = p.parse_args()

    # Spark Code
    spark = SparkSession.builder.getOrCreate()

    # Read source data, parse & transform
    lines = (
        spark.read
        .json(a.source)
        .transform(explode_lines)
        .transform(drop_invalid)
        .transform(add_revenue)     
    )

    # Write to order_lines table
    (
        lines.write
        .mode("overwrite")
        .saveAsTable(f"{a.catalog}.{a.schema}.order_lines")
    )

    # Write to daily_revenue
    (
        lines.transform(daily_revenue)
        .write.mode("overwrite")
        .saveAsTable(f"{a.catalog}.{a.schema}.daily_revenue")
    )

    print("Number of Lines in order_lines: ", spark.table(f"{a.catalog}.{a.schema}.order_lines").count())



