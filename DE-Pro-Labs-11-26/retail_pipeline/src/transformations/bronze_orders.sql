CREATE OR REFRESH STREAMING TABLE orders_bronze
COMMENT 'Raw retail orders (nested JSON) via Auto Loader'
AS SELECT
  *,
  _metadata.file_name              AS source_file,
  _metadata.file_modification_time AS source_file_ts,
  current_timestamp()              AS ingested_at
FROM STREAM read_files(
  '/Volumes/dev_ppetkov1/ops/landing/orders/',
  format => 'json'
);