#!/usr/bin/env bash
set -Eeuo pipefail

usage() {
  echo "Użycie: $0 PROJECT_ID"
}

fail() {
  printf 'Błąd: %s\n' "$*" >&2
  exit 1
}

if [[ ${1:-} == --help || ${1:-} == -h ]]; then
  usage
  exit 0
fi

if [[ $# != 1 || ! $1 =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]]; then
  usage >&2
  fail "Podaj identyfikator projektu GCP."
fi

for tool in gcloud bq python3; do
  command -v "$tool" >/dev/null || fail "Brakuje polecenia $tool."
done

project=$1
region=europe-central2
bucket="${project}-sla-landing"
service=sla-pipeline
trigger=sla-parquet-finalized
event_type=google.cloud.storage.object.v1.finalized
repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
stage="Sprawdzanie projektu"
trap 'status=$?; printf "Błąd na etapie: %s (kod %s).\n" "$stage" "$status" >&2' ERR

start_stage() {
  stage=$1
  printf '\n%s\n' "$stage"
}

cloud() {
  gcloud --quiet --project="$project" "$@"
}

bigquery() {
  bq --project_id="$project" --location="$region" "$@"
}

ensure_account() {
  local account_id=$1 email accounts
  email="${account_id}@${project}.iam.gserviceaccount.com"
  accounts=$(cloud iam service-accounts list --filter="email=$email" --format='value(email)') || return
  if [[ -z $accounts ]]; then
    cloud iam service-accounts create "$account_id" --display-name="$2" >&2 || return
  fi
  printf '%s\n' "$email"
}

retry_on() {
  local attempts=$1 delay=$2 retry_message=$3 attempt output status
  shift 3

  for ((attempt = 1; attempt <= attempts; attempt++)); do
    if output=$("$@" 2>&1); then
      printf '%s\n' "$output"
      return
    else
      status=$?
    fi

    printf '%s\n' "$output" >&2
    if [[ $attempt == "$attempts" || $output != *"$retry_message"* ]]; then
      return "$status"
    fi
    printf 'Ponawiam za %s s.\n' "$delay" >&2
    sleep "$delay"
  done
}

grant_project_role() {
  local account=$1 role=$2
  # IAM projektu może jeszcze nie widzieć nowego konta.
  retry_on 6 15 "$account does not exist" cloud projects add-iam-policy-binding "$project" \
    --member="serviceAccount:$account" --role="$role" --condition=None >/dev/null
}

cloud projects describe "$project" --format='value(projectId)' >/dev/null
printf 'Projekt %s | region %s | bucket gs://%s\n' "$project" "$region" "$bucket"

start_stage '[1/5] Włączanie API'
cloud services enable artifactregistry.googleapis.com bigquery.googleapis.com \
  cloudbuild.googleapis.com eventarc.googleapis.com iam.googleapis.com \
  logging.googleapis.com pubsub.googleapis.com run.googleapis.com storage.googleapis.com

start_stage '[2/5] Konfiguracja kont i bucketa'
runtime_account=$(ensure_account sla-runtime "SLA pipeline runtime")
build_account=$(ensure_account sla-build "SLA pipeline build")
trigger_account=$(ensure_account sla-eventarc "SLA pipeline Eventarc")

grant_project_role "$build_account" roles/run.builder
grant_project_role "$runtime_account" roles/bigquery.jobUser
grant_project_role "$trigger_account" roles/eventarc.eventReceiver

bucket_location=$(cloud storage buckets list --raw --format='json(name,location)' |
  python3 -c '
import json
import sys

for bucket in json.load(sys.stdin):
    if bucket["name"] == sys.argv[1]:
        print(bucket["location"].lower())
        break
' "$bucket")
if [[ -z $bucket_location ]]; then
  cloud storage buckets create "gs://$bucket" --location="$region" \
    --uniform-bucket-level-access --public-access-prevention
elif [[ $bucket_location != "$region" ]]; then
  fail "Bucket gs://$bucket znajduje się w $bucket_location. Oczekiwany region to $region."
fi

lifecycle_file=$(mktemp)
trap 'rm -f -- "$lifecycle_file"' EXIT
cat >"$lifecycle_file" <<'JSON'
{
  "rule": [
    {
      "action": {"type": "SetStorageClass", "storageClass": "ARCHIVE"},
      "condition": {"age": 30, "matchesStorageClass": ["STANDARD", "NEARLINE", "COLDLINE"]}
    }
  ]
}
JSON
cloud storage buckets update "gs://$bucket" --lifecycle-file="$lifecycle_file" \
  --public-access-prevention
for role in roles/storage.objectViewer roles/storage.legacyBucketReader; do
  cloud storage buckets add-iam-policy-binding "gs://$bucket" \
    --member="serviceAccount:$runtime_account" --role="$role" >/dev/null
done

storage_agent=$(cloud storage service-agent)
[[ $storage_agent =~ ^service-[0-9]+@gs-project-accounts\.iam\.gserviceaccount\.com$ ]] ||
  fail "gcloud storage service-agent nie zwrócił poprawnego adresu agenta Cloud Storage."
grant_project_role "$storage_agent" roles/pubsub.publisher

start_stage '[3/5] Konfiguracja BigQuery'
for dataset in bronze silver gold; do
  bigquery query --use_legacy_sql=false \
    "CREATE SCHEMA IF NOT EXISTS \`$project.$dataset\` OPTIONS(location='$region')" >/dev/null
  dataset_location=$(bigquery show --format=prettyjson "$project:$dataset" |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["location"])')
  [[ $dataset_location == "$region" ]] ||
    fail "Dataset $project:$dataset znajduje się w $dataset_location. Oczekiwany region to $region."
  bigquery query --use_legacy_sql=false \
    "GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`$project.$dataset\` TO 'serviceAccount:$runtime_account'" >/dev/null
done

start_stage '[4/5] Wdrażanie funkcji Cloud Run'
# SQL odświeża całe tabele Silver i Gold. Ogranicz liczbę równoległych wywołań.
cloud run deploy "$service" --region="$region" --source="$repo_dir/function" \
  --function=process_file --base-image=python312 \
  --build-service-account="projects/$project/serviceAccounts/$build_account" \
  --service-account="$runtime_account" --no-allow-unauthenticated --ingress=internal \
  --update-env-vars="BQ_LOCATION=$region" --max=1 --concurrency=1 --timeout=540s

cloud run services add-iam-policy-binding "$service" --region="$region" \
  --member="serviceAccount:$trigger_account" --role=roles/run.invoker --condition=None >/dev/null

start_stage '[5/5] Konfiguracja Eventarc'
trigger_name="projects/$project/locations/$region/triggers/$trigger"
existing_trigger=$(cloud eventarc triggers list --location="$region" \
  --filter="name=$trigger_name" --format='value(name)')
if [[ -z $existing_trigger ]]; then
  # Przy pierwszym wdrożeniu uprawnienia agenta Eventarc mogą jeszcze się propagować.
  retry_on 5 30 'Eventarc Service Agent' cloud eventarc triggers create "$trigger" \
    --location="$region" --destination-run-service="$service" --destination-run-region="$region" \
    --event-filters="type=$event_type" --event-filters="bucket=$bucket" \
    --service-account="$trigger_account" || fail "Nie udało się utworzyć triggera $trigger."
fi

if ! cloud eventarc triggers describe "$trigger" --location="$region" --format=json |
  python3 -c '
import json
import sys

event_type, bucket, service, region, account = sys.argv[1:]
trigger = json.load(sys.stdin)
filters = {item["attribute"]: item["value"] for item in trigger["eventFilters"]}
destination = trigger["destination"].get("cloudRun", {})
matches = (
    filters == {"type": event_type, "bucket": bucket}
    and destination.get("service") == service
    and destination.get("region") == region
    and destination.get("path", "/") == "/"
    and trigger["serviceAccount"] == account
)
sys.exit(0 if matches else 1)
' "$event_type" "$bucket" "$service" "$region" "$trigger_account"; then
  fail "Nie udało się potwierdzić konfiguracji triggera $trigger."
fi

printf '\nWdrożono %s. Trigger może potrzebować kilku minut przed odebraniem pierwszego zdarzenia.\n' "$service"
printf 'Wgraj nowy plik Parquet do gs://%s, aby uruchomić potok.\n' "$bucket"
