-- Po załadowaniu miesiąca danych wybierz dzień z tego miesiąca i uruchom z katalogu repozytorium.
-- bq --location=europe-central2 query --use_legacy_sql=false --nouse_cache \
--   --parameter='report_date:DATE:2026-11-02' < sql/optimization_check.sql
-- W szczegółach wykonania porównaj total_bytes_processed osobno dla par 1–2 i 3–4.

-- 1. Silver z filtrem na jedną partycję dzienną.
SELECT
  COUNT(*) AS call_count,
  SUM(wait_seconds) AS total_wait_seconds
FROM `silver.calls_clean`
WHERE call_date = @report_date;

-- 2. Ta sama agregacja na Silver dla całego miesiąca wybranej daty.
SELECT
  COUNT(*) AS call_count,
  SUM(wait_seconds) AS total_wait_seconds
FROM `silver.calls_clean`
WHERE call_date >= DATE_TRUNC(@report_date, MONTH)
  AND call_date < DATE_ADD(DATE_TRUNC(@report_date, MONTH), INTERVAL 1 MONTH);

-- 3. Silver z obliczeniem dziennego raportu z pojedynczych połączeń.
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

-- 4. Gold z gotowym raportem dla tego samego dnia. Wynik ma być zgodny z zapytaniem 3.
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
