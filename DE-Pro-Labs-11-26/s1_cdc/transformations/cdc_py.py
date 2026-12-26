from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr

dp.create_streaming_table("customers_sdc1_py")
dp.create_auto_cdc_flow(
    target="customers_sdc1_py",
    source="dev_ppetkov1.bronze.customers_cdc",
    keys=["customer_id"],
    sequence_by=col("event_ts"),
    apply_as_deletes=expr("operation = 'DELETE'"),
    except_column_list=["operation", "event_ts"],
    stored_as_scd_type=1
)