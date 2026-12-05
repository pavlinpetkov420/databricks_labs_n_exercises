import argparse
from pyspark.sql import SparkSession
from de_pro_first_bundle.transforms import drop_invalid, add_trip_minutes


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", required=True)
    p.add_argument("--schema", required=True)
    args = p.parse_args()

    spark = SparkSession.builder.getOrCreate()
    target = f"{args.catalog}.{args.schema}.trips_bundle_demo"

    (spark.read.table("samples.nyctaxi.trips")
          .transform(drop_invalid)
          .transform(add_trip_minutes)
          .write.mode("overwrite").saveAsTable(target))
    print(f"Wrote {spark.table(target).count()} rows to {target}")


if __name__ == "__main__":
    main()