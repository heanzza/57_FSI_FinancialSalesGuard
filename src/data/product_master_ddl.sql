CREATE TABLE ${catalog}.${schema}.product_master (
  product_id STRING COLLATE UTF8_BINARY,
  product_name STRING COLLATE UTF8_BINARY,
  product_type STRING COLLATE UTF8_BINARY,
  risk_level INT,
  risk_label STRING COLLATE UTF8_BINARY,
  category STRING COLLATE UTF8_BINARY)
USING delta
DEFAULT COLLATION UTF8_BINARY
TBLPROPERTIES (
  'delta.enableChangeDataFeed' = 'true',
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.changeDataFeed' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7',
  'delta.parquet.compression.codec' = 'zstd')
