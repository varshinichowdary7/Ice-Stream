SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '10s';
SET 'table.dml-sync' = 'false';

CREATE CATALOG iceberg WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = 'http://iceberg-rest:8181',
  'warehouse' = 's3://warehouse/',
  's3.endpoint' = 'http://minio:9000',
  's3.path-style-access' = 'true'
);

CREATE TEMPORARY TABLE kafka_clean (
  event_id STRING,
  event_time TIMESTAMP(6) WITH LOCAL TIME ZONE,
  order_id STRING,
  customer_id STRING,
  product_id STRING,
  category STRING,
  quantity BIGINT,
  unit_price DOUBLE,
  subtotal DOUBLE,
  tax_amount DOUBLE,
  shipping_amount DOUBLE,
  total_amount DOUBLE,
  currency STRING,
  payment_method STRING,
  country STRING,
  status STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'checkout.events.clean',
  'properties.bootstrap.servers' = 'kafka:19092',
  'properties.group.id' = 'flink-clean-ingest',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

CREATE TEMPORARY TABLE kafka_dlq (
  ingest_time TIMESTAMP(6) WITH LOCAL TIME ZONE,
  event_id STRING,
  raw_payload STRING,
  violations STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'checkout.events.dlq',
  'properties.bootstrap.servers' = 'kafka:19092',
  'properties.group.id' = 'flink-dlq-ingest',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

EXECUTE STATEMENT SET
BEGIN
  INSERT INTO iceberg.`checkout`.`events`
    SELECT event_id, event_time, order_id, customer_id, product_id, category, quantity,
           unit_price, subtotal, tax_amount, shipping_amount, total_amount, currency,
           payment_method, country, status
    FROM kafka_clean;
  INSERT INTO iceberg.`checkout`.`events_dlq`
    SELECT ingest_time, event_id, raw_payload, violations
    FROM kafka_dlq;
END;
