from pyspark.sql import DataFrame, functions as F


def drop_invalid(df: DataFrame) -> DataFrame:
    return df.filter((F.col("trip_distance") > 0) & (F.col("fare_amount") > 0))


def add_trip_minutes(df: DataFrame) -> DataFrame:
    seconds = F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")
    return df.withColumn("trip_minutes", F.round(seconds / 60, 2))