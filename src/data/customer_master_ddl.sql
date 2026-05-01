CREATE TABLE ${catalog}.${schema}.customer_master (
  customer_id STRING COLLATE UTF8_BINARY,
  customer_name STRING COLLATE UTF8_BINARY,
  age INT,
  gender STRING COLLATE UTF8_BINARY,
  risk_tolerance STRING COLLATE UTF8_BINARY,
  investment_experience STRING COLLATE UTF8_BINARY,
  annual_income STRING COLLATE UTF8_BINARY,
  financial_assets STRING COLLATE UTF8_BINARY,
  investment_purpose STRING COLLATE UTF8_BINARY,
  branch STRING COLLATE UTF8_BINARY,
  suitability_score DOUBLE,
  is_elderly BOOLEAN,
  is_senior BOOLEAN,
  has_cognitive_concern BOOLEAN,
  needs_family_consent BOOLEAN,
  registration_date STRING COLLATE UTF8_BINARY)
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
