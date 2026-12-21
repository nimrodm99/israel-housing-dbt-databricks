"""Idempotent Bronze ingestion pipeline for Israeli real estate transactions.

Source: Adv. Guy Zomer — "Girsaot La'Am" (over.org.il)
Dataset: nadlan_gov_full (b9b9af70-aa1b-4e2f-9d42-76c687ddf223)

Workflow:
1. Resolves latest snapshot metadata from over.org.il public REST API.
2. Downloads raw UTF-8 CSV locally to data/raw/ (resumable/cached by exact byte size)
   and writes a clearly labeled 100-row example sample to data/sample/.
3. Computes full SHA-256 digest of the raw file for content-addressed idempotency.
4. Compresses raw CSV to .csv.gz (~5x smaller upload & Unity Catalog Volume footprint).
5. Bootstraps Unity Catalog Schema & Volume inside the workspace catalog.
6. Checks Bronze Delta table for existing _file_sha256:
   - If already present (and --force-reload not set), exits idempotently with 0 duplicates.
7. Uploads .csv.gz to Unity Catalog Volume via Databricks SDK Files API.
8. Loads all 39 raw source columns as immutable STRING columns + provenance metadata
   (_ingested_at, _source_file, _file_sha256, _batch_id, _source_name) into Delta Lake.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import os
import re
import shutil
import sys
import time
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path

from databricks import sql as dbsql
from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv

sys.stdout.reconfigure(encoding="utf-8")

REPO_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = REPO_ROOT / "data" / "raw"
SAMPLE_DIR = REPO_ROOT / "data" / "sample"

DEFAULT_DATASET_ID = "b9b9af70-aa1b-4e2f-9d42-76c687ddf223"
OVER_API_BASE = "https://www.over.org.il/api/v1/datasets"
BRONZE_TABLE_NAME = "bronze_property_transactions"

EXPECTED_RAW_COLUMNS = [
    "settlement_code",
    "locality",
    "gush",
    "chelka",
    "parcel_id",
    "parcel_num",
    "address",
    "neighborhood_name",
    "deal_date",
    "deal_amount",
    "price_sm",
    "room_num",
    "floor",
    "asset_area",
    "year_built",
    "building_floors",
    "deal_nature",
    "hok_hamecher",
    "trend_rate",
    "trend_years",
    "prev_deals",
    "legal_area_sqm",
    "area_sqm",
    "centroid_lat",
    "centroid_lon",
    "municipality",
    "status",
    "ownership",
    "meta_setl_name",
    "meta_neigh_name",
    "meta_base_level",
    "asset_id",
    "address_id",
    "polygon_id",
    "street_code",
    "settlment_id",
    "neighborhood_id",
    "row_id",
    "scraped_at",
]

SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def assert_safe_identifier(value: str, label: str) -> str:
    if not SAFE_IDENTIFIER_RE.match(value):
        raise ValueError(f"Unsafe SQL identifier for {label}: {value!r}")
    return value


def fetch_latest_version_metadata(dataset_id: str) -> dict:
    url = f"{OVER_API_BASE}/{dataset_id}/versions/latest"
    print(f"[1/7] Fetching dataset metadata from {url} ...", flush=True)
    req = urllib.request.Request(url, headers={"User-Agent": "israel-housing-dbt-databricks/1.0"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        meta = json.loads(resp.read().decode("utf-8"))

    resources = meta.get("resources") or []
    if not resources or not resources[0].get("download_url"):
        raise RuntimeError(f"No downloadable resource URL returned by {url}")

    download_url = resources[0]["download_url"]
    version_num = meta.get("version_number", 1)
    detected_at = (meta.get("detected_at") or "")[:10] or "unknown_date"
    expected_rows = (meta.get("change_summary") or {}).get("total_rows")

    print(
        f"      Resolved: nadlan_gov_full v{version_num} (detected_at={detected_at}, "
        f"expected_rows={expected_rows:,})" if expected_rows else f"      Resolved: v{version_num}",
        flush=True,
    )
    return {
        "dataset_id": dataset_id,
        "version_id": meta.get("id"),
        "version_number": version_num,
        "detected_date": detected_at,
        "expected_rows": expected_rows,
        "download_url": download_url,
        "source_name": f"girsaot_laam__nadlan_gov_full__v{version_num}__{detected_at}",
    }


def download_raw_csv(download_url: str, dest_csv: Path) -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    head_req = urllib.request.Request(download_url, method="HEAD", headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(head_req, timeout=15) as head_resp:
        remote_size = int(head_resp.headers.get("Content-Length") or 0)

    if dest_csv.exists() and remote_size > 0 and dest_csv.stat().st_size == remote_size:
        print(
            f"[2/7] Local raw CSV already cached ({remote_size / (1024 * 1024):.1f} MB): {dest_csv.name}",
            flush=True,
        )
        return

    print(
        f"[2/7] Downloading raw CSV ({remote_size / (1024 * 1024):.1f} MB) -> {dest_csv} ...",
        flush=True,
    )
    tmp_path = dest_csv.with_suffix(".csv.part")
    req = urllib.request.Request(download_url, headers={"User-Agent": "Mozilla/5.0"})
    downloaded = 0
    last_report = 0.0
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=60) as resp, open(tmp_path, "wb") as out:
        while True:
            chunk = resp.read(1024 * 1024)  # 1 MiB chunks
            if not chunk:
                break
            out.write(chunk)
            downloaded += len(chunk)
            now = time.time()
            if now - last_report >= 3.0:
                pct = (downloaded / remote_size * 100.0) if remote_size else 0.0
                mb = downloaded / (1024 * 1024)
                speed = mb / max(now - t0, 0.1)
                print(f"      Downloaded {mb:6.1f} MB ({pct:5.1f}%) @ {speed:.1f} MB/s", flush=True)
                last_report = now

    if remote_size and downloaded != remote_size:
        raise RuntimeError(f"Incomplete download: got {downloaded} bytes, expected {remote_size}")
    tmp_path.replace(dest_csv)
    print(f"      Download complete in {time.time() - t0:.1f}s ({downloaded:,} bytes).", flush=True)


def inspect_hash_and_compress(raw_csv: Path, gz_csv: Path, sample_csv: Path) -> tuple[str, list[str]]:
    print("[3/7] Computing SHA-256 checksum, validating header, and compressing to .csv.gz ...", flush=True)
    # Validate header & write 100-row sample
    SAMPLE_DIR.mkdir(parents=True, exist_ok=True)
    with open(raw_csv, "r", encoding="utf-8-sig", newline="") as f_in:
        reader = csv.reader(f_in)
        header = [c.strip() for c in next(reader)]
        if header != EXPECTED_RAW_COLUMNS:
            missing = set(EXPECTED_RAW_COLUMNS) - set(header)
            extra = set(header) - set(EXPECTED_RAW_COLUMNS)
            raise RuntimeError(f"CSV header mismatch! missing={missing}, extra={extra}")

        with open(sample_csv, "w", encoding="utf-8", newline="") as f_sample:
            writer = csv.writer(f_sample)
            writer.writerow(header)
            for idx, row in enumerate(reader):
                if idx >= 100:
                    break
                writer.writerow(row)

    # Compute SHA-256 on raw CSV and build .csv.gz if missing or stale
    sha = hashlib.sha256()
    need_gzip = not gz_csv.exists() or gz_csv.stat().st_mtime < raw_csv.stat().st_mtime
    if need_gzip:
        tmp_gz = gz_csv.with_suffix(".gz.part")
        with open(raw_csv, "rb") as f_in, gzip.open(tmp_gz, "wb", compresslevel=6) as f_gz:
            while True:
                buf = f_in.read(4 * 1024 * 1024)
                if not buf:
                    break
                sha.update(buf)
                f_gz.write(buf)
        tmp_gz.replace(gz_csv)
    else:
        with open(raw_csv, "rb") as f_in:
            while True:
                buf = f_in.read(4 * 1024 * 1024)
                if not buf:
                    break
                sha.update(buf)

    digest = sha.hexdigest()
    gz_mb = gz_csv.stat().st_size / (1024 * 1024)
    print(f"      SHA-256: {digest}", flush=True)
    print(f"      Compressed staging archive: {gz_csv.name} ({gz_mb:.1f} MB)", flush=True)
    sample_display = sample_csv.relative_to(REPO_ROOT) if sample_csv.is_relative_to(REPO_ROOT) else sample_csv
    print(f"      Updated 100-row example sample: {sample_display}", flush=True)
    return digest, header


def ensure_schema_volume_and_table(
    cursor,
    catalog: str,
    schema: str,
    volume: str,
    raw_columns: list[str],
) -> str:
    full_schema = f"{catalog}.{schema}"
    full_volume = f"{catalog}.{schema}.{volume}"
    full_table = f"{catalog}.{schema}.{BRONZE_TABLE_NAME}"

    print(f"[4/7] Ensuring Unity Catalog schema & volume exist ({full_volume}) ...", flush=True)
    cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {full_schema}")
    cursor.execute(f"CREATE VOLUME IF NOT EXISTS {full_volume}")

    col_defs = ",\n    ".join(f"{assert_safe_identifier(c, 'column')} STRING" for c in raw_columns)
    ddl = f"""
    CREATE TABLE IF NOT EXISTS {full_table} (
        {col_defs},
        _rescued_data STRING COMMENT 'Malformed/unexpected CSV fields captured by Databricks read_files',
        _ingested_at TIMESTAMP COMMENT 'UTC timestamp when this batch was loaded into Bronze',
        _source_file STRING COMMENT 'Staged file name in Unity Catalog Volume',
        _file_sha256 STRING COMMENT 'SHA-256 checksum of the raw uncompressed source CSV for idempotency',
        _batch_id STRING COMMENT 'Unique UUID of the ingestion execution batch',
        _source_name STRING COMMENT 'Archive provenance identifier (source, dataset, version, snapshot date)'
    )
    USING DELTA
    COMMENT 'Immutable Bronze landing table of Israeli real estate transactions from Adv. Guy Zomer (Girsaot LaAm / over.org.il)'
    """
    cursor.execute(ddl)
    return full_table


def check_existing_sha256(cursor, full_table: str, file_sha256: str) -> int:
    cursor.execute(
        f"SELECT COUNT(*) FROM {full_table} WHERE _file_sha256 = ?",
        [file_sha256],
    )
    row = cursor.fetchone()
    return int(row[0]) if row else 0


def upload_to_uc_volume(host: str, token: str, volume_file_path: str, local_gz: Path) -> None:
    print(f"[5/7] Uploading {local_gz.name} -> {volume_file_path} via Databricks Files API ...", flush=True)
    t0 = time.time()
    host_url = host if host.startswith("https://") else f"https://{host}"
    w = WorkspaceClient(host=host_url, token=token)
    with open(local_gz, "rb") as f_stream:
        w.files.upload(volume_file_path, f_stream, overwrite=True)
    print(f"      Upload complete in {time.time() - t0:.1f}s.", flush=True)


def load_volume_into_bronze(
    cursor,
    full_table: str,
    volume_file_path: str,
    raw_columns: list[str],
    source_file_name: str,
    file_sha256: str,
    source_name: str,
    force_reload: bool,
) -> tuple[str, int]:
    if force_reload:
        print(f"      --force-reload specified: deleting prior rows for sha256={file_sha256[:12]}...", flush=True)
        cursor.execute(f"DELETE FROM {full_table} WHERE _file_sha256 = ?", [file_sha256])

    batch_id = str(uuid.uuid4())
    ingested_at_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    read_schema = ", ".join(f"{c} STRING" for c in raw_columns) + ", _rescued_data STRING"
    select_cols = ",\n        ".join(f"src.{c}" for c in raw_columns)

    print(f"[6/7] Loading {volume_file_path} into Delta table {full_table} (batch_id={batch_id}) ...", flush=True)
    t0 = time.time()
    insert_sql = f"""
    INSERT INTO {full_table}
    SELECT
        {select_cols},
        src._rescued_data,
        CAST(? AS TIMESTAMP) AS _ingested_at,
        ? AS _source_file,
        ? AS _file_sha256,
        ? AS _batch_id,
        ? AS _source_name
    FROM read_files(
        '{volume_file_path}',
        format => 'csv',
        header => true,
        multiLine => true,
        quote => '"',
        escape => '"',
        schema => '{read_schema}'
    ) AS src
    WHERE NOT EXISTS (
        SELECT 1
        FROM {full_table} AS existing
        WHERE existing._file_sha256 = ?
    )
    """
    cursor.execute(
        insert_sql,
        [ingested_at_iso, source_file_name, file_sha256, batch_id, source_name, file_sha256],
    )
    elapsed = time.time() - t0

    cursor.execute(
        f"""
        SELECT
            COUNT(*) AS loaded_rows,
            SUM(CASE WHEN _rescued_data IS NOT NULL THEN 1 ELSE 0 END) AS rescued_rows,
            MIN(deal_date) AS min_deal_date,
            MAX(deal_date) AS max_deal_date
        FROM {full_table}
        WHERE _file_sha256 = ?
        """,
        [file_sha256],
    )
    stats = cursor.fetchone()
    loaded_rows = int(stats[0])
    rescued_rows = int(stats[1] or 0)
    print(
        f"[7/7] Bronze Delta load finished in {elapsed:.1f}s: "
        f"rows={loaded_rows:,}, rescued_rows={rescued_rows:,}, "
        f"deal_date_range=[{stats[2]} .. {stats[3]}]",
        flush=True,
    )
    return batch_id, loaded_rows


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Idempotent Bronze loader for Israeli housing transactions.")
    parser.add_argument("--dataset-id", default=DEFAULT_DATASET_ID, help="over.org.il dataset UUID")
    parser.add_argument("--local-file", type=Path, default=None, help="Optional pre-downloaded raw CSV path")
    parser.add_argument(
        "--force-reload",
        action="store_true",
        help="Replace existing rows for the same _file_sha256 instead of skipping idempotently",
    )
    return parser.parse_args()


def main() -> int:
    load_dotenv(REPO_ROOT / ".env", override=False)
    args = parse_args()

    host = (os.getenv("DATABRICKS_HOST") or "").strip().replace("https://", "").rstrip("/")
    http_path = (os.getenv("DATABRICKS_HTTP_PATH") or "").strip()
    token = (os.getenv("DATABRICKS_TOKEN") or "").strip()
    catalog = assert_safe_identifier((os.getenv("DATABRICKS_CATALOG") or "workspace").strip(), "catalog")
    schema = assert_safe_identifier((os.getenv("DATABRICKS_SCHEMA") or "israel_housing_dev").strip(), "schema")
    volume = assert_safe_identifier((os.getenv("DATABRICKS_VOLUME_NAME") or "raw_landing").strip(), "volume")

    if not host or not http_path or not token:
        print("ERROR: DATABRICKS_HOST, DATABRICKS_HTTP_PATH, and DATABRICKS_TOKEN must be set in .env", file=sys.stderr)
        return 1

    meta = fetch_latest_version_metadata(args.dataset_id)
    raw_csv = args.local_file or (
        RAW_DIR / f"nadlan_gov_full_v{meta['version_number']}_{meta['detected_date']}.csv"
    )
    if not args.local_file:
        download_raw_csv(meta["download_url"], raw_csv)

    gz_csv = raw_csv.with_suffix(".csv.gz")
    sample_csv = SAMPLE_DIR / "sample_nadlan_gov_100_EXAMPLE_ONLY.csv"
    file_sha256, raw_columns = inspect_hash_and_compress(raw_csv, gz_csv, sample_csv)

    with dbsql.connect(server_hostname=host, http_path=http_path, access_token=token) as conn:
        with conn.cursor() as cur:
            full_table = ensure_schema_volume_and_table(cur, catalog, schema, volume, raw_columns)
            existing_rows = check_existing_sha256(cur, full_table, file_sha256)

            if existing_rows > 0 and not args.force_reload:
                print(
                    f"[5/7] IDEMPOTENT SKIP: File '{gz_csv.name}' (sha256={file_sha256[:16]}...) "
                    f"is already loaded in {full_table} with {existing_rows:,} rows. "
                    "Zero duplicate rows inserted.",
                    flush=True,
                )
                return 0

            volume_file_path = f"/Volumes/{catalog}/{schema}/{volume}/{gz_csv.name}"
            if not re.match(r"^/Volumes/[A-Za-z0-9_/\.\-]+$", volume_file_path):
                raise ValueError(f"Invalid Unity Catalog Volume path: {volume_file_path}")

            upload_to_uc_volume(host, token, volume_file_path, gz_csv)
            load_volume_into_bronze(
                cursor=cur,
                full_table=full_table,
                volume_file_path=volume_file_path,
                raw_columns=raw_columns,
                source_file_name=gz_csv.name,
                file_sha256=file_sha256,
                source_name=meta["source_name"],
                force_reload=args.force_reload,
            )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
