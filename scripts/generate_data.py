"""Generuje dzienny plik Parquet z odebranymi połączeniami do demonstracji SLA."""

import argparse
from collections import Counter
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
from typing import NamedTuple

import pyarrow as pa
import pyarrow.parquet as pq


class Queue(NamedTuple):
    name: str
    agent_ids: tuple[str, ...]
    demo_waits: tuple[int, ...]
    answer_rate: float


AGENTS = {
    "A01": "Anna Nowak",
    "A02": "Marek Lis",
    "A03": "Ewa Wójcik",
    "A04": "Piotr Kaczmarek",
    "A05": "Julia Mazur",
    "A06": "Tomasz Zając",
}
QUEUES = {
    "Q01": Queue("Zamówienia", ("A01", "A02", "A03"), (4, 8, 12, 17, 20), 0.92),
    "Q02": Queue("Dostawa", ("A02", "A03", "A04"), (6, 11, 16, 20, 21), 0.82),
    "Q03": Queue("Płatności", ("A03", "A04", "A05"), (5, 14, 19, 29, 46), 0.72),
    "Q04": Queue("Zwroty", ("A01", "A05", "A06"), (10, 20, 27, 38, 63), 0.58),
}
# Numery fikcyjne z puli NANPA 555-0100–555-0199. Pula jest stała między dniami.
CUSTOMERS = {
    f"C{area_code}-{number:04d}": f"+1{area_code}555{number:04d}"
    for area_code in (202, 212, 312, 415, 617)
    for number in range(100, 200)
}

SCHEMA = pa.schema([
    ("call_id", pa.string()),
    ("queue_id", pa.string()),
    ("started_at_utc", pa.timestamp("us", tz="UTC")),
    ("wait_seconds", pa.int64()),
    ("ended_at_utc", pa.timestamp("us", tz="UTC")),
    ("queue_name", pa.string()),
    ("agent_name", pa.string()),
    ("customer_phone_number", pa.string()),
])
BATCH_SIZE = 50_000
PROFILES = {"standard": (1_000, 40), "demo": (24, 4), "large": (50_000, 2_000)}
FIRST_DATE = date(2026, 12, 1)
INVALID_FIELDS = ({"agent_name": None}, {"customer_phone_number": None}, {"wait_seconds": -7})


def generate_file(
    output_dir: Path, day: date, profile: str, seed: int, total_rows: int, bad_rows: int
) -> None:
    rng = Random(f"{seed}:{day.isoformat()}:{profile}")
    prefix = f"CALL-{day:%Y%m%d}-{profile}"
    first_call = datetime.combine(day, time(8), tzinfo=UTC)
    demo_waits = [(queue_id, wait) for queue_id, queue in QUEUES.items() for wait in queue.demo_waits]
    clean_rows = total_rows - bad_rows
    use_demo_waits = profile == "demo" and clean_rows == len(demo_waits)
    queue_ids = tuple(QUEUES)
    phones = tuple(CUSTOMERS.values())
    if profile == "demo":
        phones = phones[:12]
    totals = Counter()
    within_target = Counter()

    output_dir.mkdir(parents=True, exist_ok=True)
    path = output_dir / f"calls_{day.isoformat()}.parquet"
    with TemporaryDirectory(dir=output_dir) as temporary_dir:
        temporary_path = Path(temporary_dir) / path.name
        with pq.ParquetWriter(temporary_path, SCHEMA, compression="snappy") as writer:
            for offset in range(0, clean_rows, BATCH_SIZE):
                rows = []
                batch_end = min(offset + BATCH_SIZE, clean_rows)
                for index in range(offset, batch_end):
                    if use_demo_waits:
                        queue_id, wait = demo_waits[index]
                    else:
                        queue_id = queue_ids[index] if index < len(queue_ids) else rng.choice(queue_ids)
                        if rng.random() < QUEUES[queue_id].answer_rate:
                            wait = rng.randint(1, 20)
                        else:
                            wait = int(rng.triangular(21, 240, 21))

                    queue = QUEUES[queue_id]
                    start_seconds = int(rng.triangular(0, 12 * 3600, 3 * 3600))
                    started_at = first_call + timedelta(seconds=start_seconds)
                    talk_seconds = int(rng.triangular(30, 360, 120))
                    rows.append({
                        "call_id": f"{prefix}-{index + 1:07d}",
                        "queue_id": queue_id,
                        "started_at_utc": started_at,
                        "wait_seconds": wait,
                        "ended_at_utc": started_at + timedelta(seconds=wait + talk_seconds),
                        "queue_name": queue.name,
                        "agent_name": AGENTS[rng.choice(queue.agent_ids)],
                        "customer_phone_number": rng.choice(phones),
                    })
                    totals[queue_id] += 1
                    within_target[queue_id] += wait <= 20

                # Rozłóż błędne wiersze proporcjonalnie między partie i zachowaj ich dokładną liczbę.
                first_bad = offset * bad_rows // clean_rows
                last_bad = batch_end * bad_rows // clean_rows
                for index in range(first_bad, last_bad):
                    original = rows[(index - first_bad) % (batch_end - offset)]
                    kind = index % (len(INVALID_FIELDS) + 1)
                    if kind == 0:
                        # Silver zachowa nowszą wersję połączenia o tym samym call_id.
                        older_start = original["started_at_utc"] - timedelta(seconds=1)
                        rows.append(dict(original, started_at_utc=older_start, wait_seconds=21))
                    else:
                        invalid_id = f"{prefix}-{clean_rows + index + 1:07d}"
                        rows.append(dict(original, call_id=invalid_id, **INVALID_FIELDS[kind - 1]))
                rng.shuffle(rows)
                writer.write_table(pa.Table.from_pylist(rows, schema=SCHEMA))
        path.hardlink_to(temporary_path)

    print(f"{path} | Bronze: {total_rows:,} | Silver: {clean_rows:,} (oczekiwane)")
    print("Oczekiwany Gold:")
    for queue_id, queue in QUEUES.items():
        count = totals[queue_id]
        hits = within_target[queue_id]
        status = "poniżej celu" if hits * 5 < count * 4 else "cel spełniony"
        print(f"  {queue_id} {queue.name}: {hits:,}/{count:,} w 20 s, "
              f"SLA {100 * hits / count:.2f}% ({status})")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--profile", choices=PROFILES, default="standard",
        help="standard (1000/40), demo (24/4) lub large (50000/2000), wiersze/błędy",
    )
    parser.add_argument("--files", type=int, default=1, help="liczba kolejnych dni (domyślnie 1)")
    parser.add_argument("--rows", type=int, help="łączna liczba wierszy w pliku, razem z błędnymi")
    parser.add_argument("--bad-rows", type=int, help="liczba błędnych wierszy w każdym pliku (co najmniej 4)")
    parser.add_argument(
        "--start-date", "--date", type=date.fromisoformat, help="pierwszy dzień UTC, w formacie RRRR-MM-DD"
    )
    parser.add_argument("--seed", type=int, default=42, help="ziarno losowania (domyślnie 42)")
    parser.add_argument("--output-dir", type=Path, default=Path("data"), help="katalog wyjściowy (domyślnie data)")
    args = parser.parse_args()

    default_rows, default_bad_rows = PROFILES[args.profile]
    total_rows = default_rows if args.rows is None else args.rows
    if args.rows is not None:
        default_bad_rows = max(4, total_rows * 4 // 100)
    bad_rows = default_bad_rows if args.bad_rows is None else args.bad_rows
    if args.files < 1:
        parser.error("--files musi wynosić co najmniej 1")
    if bad_rows < 4 or total_rows - bad_rows < len(QUEUES):
        parser.error(f"Każdy plik musi zawierać co najmniej 4 błędne i {len(QUEUES)} poprawne wiersze")

    existing_days = set()
    for path in args.output_dir.glob("calls_????-??-??*.parquet"):
        date_part = path.stem.removeprefix("calls_").split("_", 1)[0]
        try:
            existing_days.add(date.fromisoformat(date_part))
        except ValueError:
            continue

    try:
        first_day = args.start_date
        if first_day is None:
            first_day = max(existing_days) + timedelta(days=1) if existing_days else FIRST_DATE
        last_day = first_day + timedelta(days=args.files - 1)
    except OverflowError:
        parser.error("Zakres dat wykracza poza kalendarz")
    overlap = sorted(day for day in existing_days if first_day <= day <= last_day)
    if overlap:
        parser.error(f"W katalogu istnieje już plik dla dnia {overlap[0]}")

    for offset in range(args.files):
        day = first_day + timedelta(days=offset)
        try:
            generate_file(args.output_dir, day, args.profile, args.seed, total_rows, bad_rows)
        except FileExistsError:
            parser.error(f"W katalogu istnieje już plik dla dnia {day}")


if __name__ == "__main__":
    main()
