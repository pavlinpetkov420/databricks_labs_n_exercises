from pyspark.testing import assertDataFrameEqual
from retail_bundle import columns as C
from retail_bundle.transforms import drop_invalid, add_revenue

LINES_SCHEMA = "order_id string, customer_id string, qty double, unit_price double"


def test_drop_invalid_and_revenue(spark):
    df = spark.createDataFrame([("o1", "c1", 2.0, 5.0), ("o2", None, 1.0, 3.0),
                                ("o3", "c3", -1.0, 4.0), ("o4", "c4", 3.0, 0.5)], LINES_SCHEMA)
    out = df.transform(drop_invalid).transform(add_revenue).select("order_id", "line_revenue")
    expected = spark.createDataFrame([("o4", 1.5), ("o1", 10.0)], "order_id string, line_revenue double")
    assertDataFrameEqual(out, expected)     # row order differs on purpose

def test_explode_lines(spark):
    from retail_bundle.transforms import explode_lines
    df = spark.createDataFrame(
        [("1", "c1", "1700000000", [("p1", "Widget", "2.5", "4")])],
        "order_number string, customer_id string, order_datetime string, "
        "ordered_products array<struct<id:string,name:string,price:string,qty:string>>",
    )
    out = explode_lines(df).collect()
    assert len(out) == 1
    assert (out[0].product_id, out[0].qty, out[0].unit_price) == ("p1", 4.0, 2.5)
