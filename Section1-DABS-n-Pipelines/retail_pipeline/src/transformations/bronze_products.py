from pyspark import pipelines as dp
from pyspark.sql import functions as F

SRC = "/Volumes/samples/databricks/datasets/retail-org/products/"

@dp.table(name="products_bronze", comment="Product catalog via Auto Loader (CSV)")
def products_bronze():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("sep", ";")              # products.csv is semicolon-separated
            .option("cloudFiles.inferColumnTypes", "true")
            .load(SRC)
            .select("*", F.col("_metadata.file_name").alias("source_file"),
                    F.current_timestamp().alias("ingested_at")))