-- Po przetworzeniu dużej próbki ustaw datę połączeń w UTC i uruchom z katalogu repozytorium:
-- bq --location=europe-central2 query --use_legacy_sql=false --nouse_cache \
--   --parameter='report_date:DATE:YYYY-MM-DD' < sql/optimization_check.sql
-- Sprawdź zgodność obu wyników i porównaj total_bytes_processed z dwóch zadań
-- podrzędnych SELECT w szczegółach wykonania skryptu w BigQuery.

-- Silver: obliczenie raportu z pojedynczych połączeń.
SELECT
  call_date,
  queue_id,
  MAX(queue_name) AS queue_name,
  COUNT(*) AS call_count,
  COUNTIF(answered_within_20_seconds) AS calls_within_20_seconds,
  ROUND(100 * AVG(IF(answered_within_20_seconds, 1, 0)), 2) AS sla_percent,
  AVG(IF(answered_within_20_seconds, 1, 0)) < 0.8 AS below_sla_target
FROM `silver.calls_clean`
WHERE call_date = @report_date
GROUP BY call_date, queue_id
ORDER BY call_date, queue_id;

-- Gold: odczyt tego samego raportu z gotowego agregatu.
SELECT
  call_date,
  queue_id,
  queue_name,
  call_count,
  calls_within_20_seconds,
  sla_percent,
  below_sla_target
FROM `gold.daily_queue_sla`
WHERE call_date = @report_date
ORDER BY call_date, queue_id;
