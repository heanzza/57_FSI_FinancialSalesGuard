CREATE TABLE ${catalog}.${schema}.governance_rules (
  rule_id STRING COLLATE UTF8_BINARY,
  rule_name STRING COLLATE UTF8_BINARY,
  legal_reference STRING COLLATE UTF8_BINARY,
  description STRING COLLATE UTF8_BINARY,
  severity STRING COLLATE UTF8_BINARY)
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
