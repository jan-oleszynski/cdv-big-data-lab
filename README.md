# Raport SLA contact center w BigQuery

Pliki Parquet z odebranymi połączeniami trafiają z Cloud Storage do Bronze. Silver usuwa niepoprawne rekordy i duplikaty oraz oznacza połączenia odebrane w ciągu 20 sekund. Gold zapisuje dzienne SLA dla każdej kolejki i wskazuje wyniki poniżej celu 80%.

## Układ tabeli Silver

`silver.calls_clean` ma dzienne partycje po `call_date` w UTC. Raporty regularnie wybierają dzień lub zakres dat, więc BigQuery może pominąć partycje spoza zakresu. Przy czterech kolejkach i małych partycjach dziennych korzyść z klastrowania po `queue_id` byłaby prawdopodobnie mała. Warto wrócić do tej decyzji, jeśli partycje urosną i zapytania zaczną często wybierać pojedyncze kolejki. [Partycjonowanie](https://docs.cloud.google.com/bigquery/docs/querying-partitioned-tables), [klastrowanie](https://docs.cloud.google.com/bigquery/docs/clustered-tables)

## Pomiar w BigQuery

Po załadowaniu listopadowych plików uruchom z katalogu repozytorium:

```bash
bq --location=europe-central2 query --use_legacy_sql=false --nouse_cache \
  --parameter='report_date:DATE:2026-11-02' < sql/optimization_check.sql
```

W szczegółach zadania porównaj `total_bytes_processed` z czterech zapytań podrzędnych:

1. Zapytania 1 i 2 pokazują koszt skanu dla jednego dnia i całego miesiąca. Oba czytają te same kolumny Silver i stosują tę samą agregację.
2. Zapytania 3 i 4 zwracają ten sam raport SLA dla wybranego dnia. Porównanie pokazuje różnicę między obliczeniem raportu z rekordów Silver a odczytem gotowego agregatu w Gold.

Jeśli tabela Silver powstała wcześniej z klastrowaniem, przed wdrożeniem zmienionej definicji usuń jej konfigurację klastrowania. Podstaw identyfikator projektu, w którym działa potok. [Dokumentacja polecenia `bq update`](https://docs.cloud.google.com/bigquery/docs/reference/bq-cli-reference#bq_update)

```bash
bq update --clustering_fields='' 'PROJECT_ID:silver.calls_clean'
```
