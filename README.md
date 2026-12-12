# Raport SLA contact center w BigQuery

Wgranie pliku Parquet do Cloud Storage uruchamia przez Eventarc funkcję Cloud Run, która ładuje dane do BigQuery. Bronze przechowuje surowe dane, a Silver usuwa niepoprawne rekordy i duplikaty. Gold liczy dzienne SLA dla każdej kolejki, dzieląc liczbę połączeń odebranych w ciągu 20 sekund przez liczbę wszystkich odebranych połączeń. Raport oznacza wyniki poniżej celu 80%.

## Wdrożenie

Potrzebujesz projektu GCP z aktywnym rozliczaniem, poleceń `gcloud`, `bq` i `python3` oraz zalogowanego w `gcloud` konta z uprawnieniami do tworzenia zasobów i nadawania ról IAM w projekcie. W katalogu repozytorium podstaw identyfikator swojego projektu.

```bash
PROJECT_ID=twoj-projekt-gcp
./scripts/deploy.sh "$PROJECT_ID"
```

Skrypt tworzy bucket `PROJECT_ID-sla-landing`, datasety `bronze`, `silver` i `gold`, funkcję Cloud Run oraz trigger Eventarc w `europe-central2`.

## Demo

Po aktywacji triggera wygeneruj i wgraj plik z syntetycznymi połączeniami. Generator wypisze oczekiwaną liczbę rekordów w Bronze i Silver oraz SLA dla każdej kolejki.

```bash
DEMO_DIR=$(mktemp -d)
python3 -m venv "$DEMO_DIR/venv"
"$DEMO_DIR/venv/bin/python" -m pip install pyarrow
"$DEMO_DIR/venv/bin/python" scripts/generate_data.py \
  --profile demo --date 2026-11-02 --output-dir "$DEMO_DIR"
gcloud storage cp "$DEMO_DIR/calls_2026-11-02.parquet" "gs://${PROJECT_ID}-sla-landing/"
```

Wgranie pliku uruchamia przetwarzanie w tle. Gdy w logach funkcji pojawi się komunikat `Przetworzono` dla pliku demo, odczytaj raport i porównaj go z wynikiem generatora.

```bash
bq --project_id="$PROJECT_ID" --location=europe-central2 query --use_legacy_sql=false \
  --parameter='demo_date:DATE:2026-11-02' \
  'SELECT * FROM `gold.daily_queue_sla` WHERE call_date = @demo_date ORDER BY queue_id'
```

## Układ tabeli Silver

`silver.calls_clean` ma dzienne partycje po `call_date` w UTC. Przy zapytaniach z filtrem na dzień lub zakres dat BigQuery może pominąć partycje spoza zakresu. Przy czterech kolejkach i małych partycjach dziennych korzyść z klastrowania po `queue_id` byłaby prawdopodobnie mała. Warto wrócić do tej decyzji, jeśli partycje urosną i zapytania zaczną często wybierać pojedyncze kolejki. [Partycjonowanie](https://docs.cloud.google.com/bigquery/docs/querying-partitioned-tables), [klastrowanie](https://docs.cloud.google.com/bigquery/docs/clustered-tables)

## Pomiar w BigQuery

Uruchom osobno oba zapytania z [sql/optimization_check.sql](sql/optimization_check.sql), z wyłączoną pamięcią podręczną wyników. Pierwsze odczytuje gotowy raport z Gold, a drugie wylicza ten sam raport z rekordów Silver. Oba obejmują wszystkie dostępne daty.

Sprawdź, czy zapytania zwracają te same wiersze, i porównaj `total_bytes_processed` w szczegółach obu zadań. Pomiar pokazuje różnicę w liczbie bajtów przetworzonych przy odczycie gotowego agregatu i przy obliczaniu raportu z pojedynczych połączeń.
