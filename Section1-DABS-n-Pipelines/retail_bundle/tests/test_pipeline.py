import datetime as dt
import pytest
from pyspark.sql import functions as F
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual
from pyspark.sql.types import (StructType, StructField, StringType, LongType, DoubleType,
                               ArrayType, TimestampType)
from retail_bundle import columns as C
from retail_bundle.transforms import explode_lines, drop_invalid, add_revenue, daily_revenue

# Mirrors the real sales_orders schema (price/qty are LONG, order_number LONG,
# order_datetime STRING of epoch seconds)
LINE = StructType([
    StructField("curr", StringType()),
    StructField(C.LINE_PRODUCT_ID, StringType()),
    StructField(C.LINE_PRODUCT_NAME, StringType()),
    StructField(C.LINE_PRICE, LongType()),
    StructField(C.LINE_QTY, LongType()),
    StructField("unit", StringType()),
])
RAW = StructType([
    StructField(C.ORDER_ID, LongType()),
    StructField(C.CUSTOMER_ID, StringType()),
    StructField("order_datetime", StringType()),
    StructField(C.LINES, ArrayType(LINE)),
])
TS_VALUE = "1577872800"          # 2020-01-01 10:00:00 UTC


@pytest.fixture
def raw_orders(spark):
    return spark.createDataFrame([
        (1, "c1", TS_VALUE, [("USD", "p1", "Lamp", 10, 2, "pcs"), ("USD", "p2", "Desk", 3, 3, "pcs")]),
        (2, None, TS_VALUE, [("USD", "p1", "Lamp", 10, 1, "pcs")]),             # no customer
        (3, "c3", TS_VALUE, [("USD", "p3", "Sofa", 5, -1, "pcs")]),             # negative qty
        (4, "c4", "",       [("USD", "p4", "Rug", 7, 1, "pcs")]),               # empty order_datetime (real dirt)
    ], RAW)


def test_schema_first(raw_orders):
    out = raw_orders.transform(explode_lines).transform(add_revenue)
    expected = StructType([
        StructField("order_id", StringType()), StructField("customer_id", StringType()),
        StructField("order_ts", TimestampType()), StructField("product_id", StringType()),
        StructField("product_name", StringType()), StructField("qty", DoubleType()),
        StructField("unit_price", DoubleType()), StructField("line_revenue", DoubleType()),
    ])
    assertSchemaEqual(out.schema, expected)


def test_explode_counts_lines(raw_orders):
    assert raw_orders.transform(explode_lines).count() == 5


def test_empty_timestamp_becomes_null(raw_orders):
    ts = raw_orders.transform(explode_lines).where("order_id = '4'").select("order_ts").first()[0]
    assert ts is None


def test_valid_lines(spark, raw_orders):
    out = (raw_orders.transform(explode_lines).transform(drop_invalid).transform(add_revenue)
           .where("order_id = '1'").select("order_id", "product_id", "line_revenue"))
    expected = spark.createDataFrame([("1", "p2", 9.0), ("1", "p1", 20.0)],
                                     "order_id string, product_id string, line_revenue double")
    assertDataFrameEqual(out, expected)                      # row order differs on purpose


def test_float_tolerance(spark):
    df = spark.createDataFrame([(3.0, 1.1)], "qty double, unit_price double")
    out = df.select((F.col("qty") * F.col("unit_price")).alias("x"))   # 3.3000000000000003 (3.0 * 3.33 is exactly 9.99, so no good)
    expected = spark.createDataFrame([(3.3,)], "x double")
    assertDataFrameEqual(out, expected)                       # passes: default rtol absorbs it
    with pytest.raises(Exception):
        assertDataFrameEqual(out, expected, rtol=0.0, atol=0.0)   # exact comparison fails


def test_row_order_ignored_by_default(spark):
    a = spark.createDataFrame([(1,), (2,)], "x int")
    b = spark.createDataFrame([(2,), (1,)], "x int")
    assertDataFrameEqual(a, b)
    with pytest.raises(Exception):
        assertDataFrameEqual(a, b, checkRowOrder=True)


def test_daily_revenue(spark, raw_orders):
    out = (raw_orders.transform(explode_lines).transform(drop_invalid).transform(add_revenue)
           .where("order_ts IS NOT NULL").transform(daily_revenue))
    expected = spark.createDataFrame([(dt.date(2020, 1, 1), 29.0, 1)], "day date, revenue double, orders bigint")
    assertDataFrameEqual(out, expected)