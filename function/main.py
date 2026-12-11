import json
import os
from hashlib import sha256
from pathlib import Path

import functions_framework
from google.api_core.exceptions import Conflict
from google.cloud import bigquery


PIPELINE_SQL = Path(__file__).with_name("pipeline.sql").read_text(encoding="utf-8")


@functions_framework.cloud_event
def process_file(cloud_event):
    """Ładuje plik Parquet do Bronze, a następnie odświeża Silver i Gold."""
    data = cloud_event.data
    name = data["name"]
    if not name.lower().endswith(".parquet"):
        return

    uri = f"gs://{data['bucket']}/{name}"
    client = bigquery.Client(location=os.environ.get("BQ_LOCATION", "europe-central2"))
    raw_table = f"{client.project}.bronze.calls_raw"

    # Powtórzone zdarzenie dla tej samej wersji pliku używa tego samego zadania.
    file_version = json.dumps([uri, data["generation"]])
    job_id = "load_calls_" + sha256(file_version.encode("utf-8")).hexdigest()
    try:
        load_job = client.load_table_from_uri(
            uri,
            raw_table,
            job_id=job_id,
            job_config=bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.PARQUET,
                write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            ),
        )
    except Conflict:
        load_job = client.get_job(job_id, location=client.location)
    load_job.result()

    # Po błędzie SQL ponowne wywołanie może dokończyć pipeline bez ponownego ładowania.
    query_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("load_job_id", "STRING", job_id),
            bigquery.ScalarQueryParameter("file_uri", "STRING", uri),
            bigquery.ScalarQueryParameter("loaded_at", "TIMESTAMP", load_job.ended),
            bigquery.ScalarQueryParameter("row_count", "INT64", load_job.output_rows),
        ]
    )
    client.query(PIPELINE_SQL, job_config=query_config).result()
    print(f"Przetworzono {uri} ({load_job.output_rows} wierszy).")
