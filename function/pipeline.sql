CREATE TABLE IF NOT EXISTS `bronze.ingest_log` (
  load_job_id STRING,
  file_uri STRING,
  loaded_at TIMESTAMP,
  row_count INT64
);

MERGE `bronze.ingest_log` AS log
USING (SELECT @load_job_id AS load_job_id) AS batch
ON log.load_job_id = batch.load_job_id
WHEN NOT MATCHED THEN
  INSERT (load_job_id, file_uri, loaded_at, row_count)
  VALUES (batch.load_job_id, @file_uri, @loaded_at, @row_count);

CREATE OR REPLACE TABLE `silver.calls_clean`
PARTITION BY call_date
CLUSTER BY queue_id AS
SELECT
  call_id,
  queue_id,
  CAST(started_at_utc AS TIMESTAMP) AS started_at_utc,
  CAST(ended_at_utc AS TIMESTAMP) AS ended_at_utc,
  DATE(CAST(started_at_utc AS TIMESTAMP), 'UTC') AS call_date,
  wait_seconds,
  queue_name,
  agent_name,
  customer_phone_number,
  wait_seconds <= 20 AS answered_within_20_seconds
FROM `bronze.calls_raw` AS raw
WHERE call_id IS NOT NULL
  AND queue_id IS NOT NULL
  AND started_at_utc IS NOT NULL
  AND ended_at_utc IS NOT NULL
  AND queue_name IS NOT NULL
  AND agent_name IS NOT NULL
  AND customer_phone_number IS NOT NULL
  AND wait_seconds >= 0
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY call_id
  ORDER BY raw.started_at_utc DESC, raw.ended_at_utc DESC, TO_JSON_STRING(raw)
) = 1;

CREATE OR REPLACE TABLE `gold.daily_queue_sla` AS
SELECT
  call_date,
  queue_id,
  MAX(queue_name) AS queue_name,
  COUNT(*) AS call_count,
  COUNTIF(answered_within_20_seconds) AS calls_within_20_seconds,
  ROUND(100 * AVG(IF(answered_within_20_seconds, 1, 0)), 2) AS sla_percent,
  AVG(IF(answered_within_20_seconds, 1, 0)) < 0.8 AS below_sla_target
FROM `silver.calls_clean`
GROUP BY call_date, queue_id;
