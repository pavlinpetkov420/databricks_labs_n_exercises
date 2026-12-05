from pyspark.testing import assertDataFrameEqual
from src.de_pro_first_bundle.transforms import drop_invalid

SCHEMA = "trip_distance double, fare_amount double"


def test_drop_invalid_keeps_only_positive(spark):
    df = spark.createDataFrame([(1.0, 5.0), (0.0, 5.0), (2.0, -1.0), (3.0, 7.0)], SCHEMA)
    expected = spark.createDataFrame([(3.0, 7.0), (1.0, 5.0)], SCHEMA)  # reversed order on purpose
    assertDataFrameEqual(df.transform(drop_invalid), expected)          # passes: row order ignored by default