-- Uruchom oba zapytania osobno. Porównaj wyniki i total_bytes_processed.

-- 1. Odczyt gotowego raportu SLA z Gold.
SELECT
  call_date,
  queue_id,
  queue_name,
  call_count,
  calls_within_20_seconds,
  sla_percent,
  below_sla_target
FROM `gold.daily_queue_sla`
ORDER BY call_date, queue_id;

-- 2. Obliczenie tego samego raportu z pojedynczych połączeń w Silver.
SELECT
  call_date,
  queue_id,
  MAX(queue_name) AS queue_name,
  COUNT(*) AS call_count,
  COUNTIF(answered_within_20_seconds) AS calls_within_20_seconds,
  ROUND(100 * AVG(IF(answered_within_20_seconds, 1, 0)), 2) AS sla_percent,
  AVG(IF(answered_within_20_seconds, 1, 0)) < 0.8 AS below_sla_target
FROM `silver.calls_clean`
GROUP BY call_date, queue_id
ORDER BY call_date, queue_id;
