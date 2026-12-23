"""Idempotent Bronze ingestion pipeline for Israeli real estate transactions.

Sources (Adv. Guy Zomer — "Girsaot La'Am" / over.org.il):
1. `nadlan_gov_full` (`b9b9af70-aa1b-4e2f-9d42-76c687ddf223`, ~1.33M rows, single CSV):
   Property-level enrichment from nadlan.gov.il (neighborhood, street address, floor,
   Sale Law / new-build flag `hok_hamecher`, parcel coordinates) -> `bronze_property_transactions`.
2. `taxes_nadlan_full` (`fd06f5ae-8a4f-4120-b275-8a514ad23499`, ~3.22M rows, 51 settlement CSVs):
   Near-complete historical national coverage (1998–2026) from Israel Tax Authority
   (nadlan.taxes.gov.il) including sold ownership share (`portion`) -> `bronze_taxes_transactions`.

Workflow per dataset:
1. Resolves latest snapshot metadata & Cloudflare R2 download URLs from over.org.il REST API.
2. Downloads raw UTF-8 CSV(s) locally to data/raw/ (parallel download for multi-file snapshots).
3. Validates every CSV header, writes a 100-row EXAMPLE_ONLY sample to data/sample/, computes a
   deterministic SHA-256 digest over the raw CSV payload, and compresses to a single .csv.gz.
4. Bootstraps Unity Catalog Schema, Volume, and immutable STRING-typed Bronze Delta table.
5. Enforces content-addressed idempotency via `_file_sha256` (both pre-upload check and SQL guard).
6. Uploads .csv.gz to Unity Catalog Volume and loads into Delta Lake via `read_files(...)`.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import csv
import gzip
import hashlib
import json
import os
import re
import sys
import time
import urllib.request
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from databricks import sql as dbsql
from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv

sys.stdout.reconfigure(encoding="utf-8")

REPO_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = REPO_ROOT / "data" / "raw"
SAMPLE_DIR = REPO_ROOT / "data" / "sample"
OVER_API_BASE = "https://www.over.org.il/api/v1/datasets"

NADLAN_GOV_COLUMNS = [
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

TAXES_FULL_COLUMNS = [
    "settlement_code",
    "settlement",
    "gush",
    "chelka",
    "sub_chelka",
    "deal_date",
    "deal_amount",
    "declared_amount",
    "deal_nature",
    "portion",
    "year_built",
    "asset_area",
    "room_num",
    "scraped_at",
]

# Backward-compatible export for unit tests
EXPECTED_RAW_COLUMNS = NADLAN_GOV_COLUMNS


@dataclass(frozen=True)
class DatasetSpec:
    key: str
    dataset_id: str
    bronze_table: str
    expected_columns: list[str]
    sample_filename: str
    table_comment: str


DATASET_SPECS: dict[str, DatasetSpec] = {
    "nadlan_gov": DatasetSpec(
        key="nadlan_gov",
        dataset_id="b9b9af70-aa1b-4e2f-9d42-76c687ddf223",
        bronze_table="bronze_property_transactions",
        expected_columns=NADLAN_GOV_COLUMNS,
        sample_filename="sample_nadlan_gov_100_EXAMPLE_ONLY.csv",
        table_comment=(
            "Immutable Bronze table of enriched Israeli real estate transactions from "
            "nadlan.gov.il via Adv. Guy Zomer (Girsaot LaAm / over.org.il)"
        ),
    ),
    "taxes_full": DatasetSpec(
        key="taxes_full",
        dataset_id="fd06f5ae-8a4f-4120-b275-8a514ad23499",
        bronze_table="bronze_taxes_transactions",
        expected_columns=TAXES_FULL_COLUMNS,
        sample_filename="sample_taxes_nadlan_100_EXAMPLE_ONLY.csv",
        table_comment=(
            "Immutable Bronze table of ~3.22M historical Israel Tax Authority real estate "
            "transactions (1998-2026) via Adv. Guy Zomer (Girsaot LaAm / over.org.il)"
        ),
    ),
}

SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def assert_safe_identifier(value: str, label: str) -> str:
    if not SAFE_IDENTIFIER_RE.match(value):
        raise ValueError(f"Unsafe SQL identifier for {label}: {value!r}")
    return value


def fetch_latest_version_metadata(spec: DatasetSpec) -> dict:
    url = f"{OVER_API_BASE}/{spec.dataset_id}/versions/latest"
    print(f"[{spec.key} 1/7] Fetching metadata from {url} ...", flush=True)
    req = urllib.request.Request(url, headers={"User-Agent": "israel-housing-dbt-databricks/1.0"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        meta = json.loads(resp.read().decode("utf-8"))

    resources = [r for r in (meta.get("resources") or []) if r.get("download_url")]
    if not resources:
        raise RuntimeError(f"No downloadable resource URLs returned by {url}")

    version_num = meta.get("version_number", 1)
    detected_at = (meta.get("detected_at") or "")[:10] or "unknown_date"
    expected_rows = (meta.get("change_summary") or {}).get("total_rows")

    rows_str = f", expected_rows={expected_rows:,}" if expected_rows else ""
    print(
        f"      Resolved: {spec.key} v{version_num} (detected_at={detected_at}, "
        f"files={len(resources)}{rows_str})",
        flush=True,
    )
    archive_prefix = "nadlan_gov_full" if spec.key == "nadlan_gov" else "taxes_nadlan_full"
    return {
        "dataset_id": spec.dataset_id,
        "version_id": meta.get("id"),
        "version_number": version_num,
        "detected_date": detected_at,
        "expected_rows": expected_rows,
        "resources": resources,
        "archive_prefix": archive_prefix,
        "source_name": f"girsaot_laam__{archive_prefix}__v{version_num}__{detected_at}",
    }


def _download_one_file(download_url: str, dest_path: Path, show_progress: bool = False) -> int:
    head_req = urllib.request.Request(download_url, method="HEAD", headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(head_req, timeout=15) as head_resp:
        remote_size = int(head_resp.headers.get("Content-Length") or 0)

    if dest_path.exists() and remote_size > 0 and dest_path.stat().st_size == remote_size:
        return remote_size

    dest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_path.with_suffix(dest_path.suffix + ".part")
    req = urllib.request.Request(download_url, headers={"User-Agent": "Mozilla/5.0"})
    downloaded = 0
    last_report = 0.0
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=60) as resp, open(tmp_path, "wb") as out:
        while True:
            chunk = resp.read(1024 * 1024)
            if not chunk:
                break
            out.write(chunk)
            downloaded += len(chunk)
            if show_progress:
                now = time.time()
                if now - last_report >= 3.0:
                    pct = (downloaded / remote_size * 100.0) if remote_size else 0.0
                    mb = downloaded / (1024 * 1024)
                    speed = mb / max(now - t0, 0.1)
                    print(f"      Downloaded {mb:6.1f} MB ({pct:5.1f}%) @ {speed:.1f} MB/s", flush=True)
                    last_report = now

    if remote_size and downloaded != remote_size:
        raise RuntimeError(f"Incomplete download for {dest_path.name}: got {downloaded}, expected {remote_size}")
    tmp_path.replace(dest_path)
    return downloaded


def download_dataset_files(spec: DatasetSpec, meta: dict) -> list[Path]:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    resources = meta["resources"]
    vnum = meta["version_number"]
    ddate = meta["detected_date"]

    prefix = meta["archive_prefix"]
    if len(resources) == 1:
        dest = RAW_DIR / f"{prefix}_v{vnum}_{ddate}.csv"
        print(f"[{spec.key} 2/7] Ensuring single raw CSV is cached -> {dest.name} ...", flush=True)
        size = _download_one_file(resources[0]["download_url"], dest, show_progress=True)
        print(f"      Ready ({size / (1024 * 1024):.1f} MB).", flush=True)
        return [dest]

    part_dir = RAW_DIR / f"{prefix}_v{vnum}_{ddate}_parts"
    part_dir.mkdir(parents=True, exist_ok=True)
    print(
        f"[{spec.key} 2/7] Downloading/verifying {len(resources)} settlement CSV partitions in parallel -> {part_dir.name}/ ...",
        flush=True,
    )
    t0 = time.time()
    tasks: list[tuple[str, Path]] = []
    # Sort deterministically by URL basename so combined SHA-256 is 100% reproducible
    sorted_resources = sorted(resources, key=lambda r: r["download_url"].rsplit("/", 1)[-1])
    for idx, res in enumerate(sorted_resources):
        fname = res["download_url"].rsplit("/", 1)[-1]
        safe_fname = re.sub(r"[^A-Za-z0-9_.\-]", "_", fname)
        tasks.append((res["download_url"], part_dir / f"{idx:03d}_{safe_fname}"))

    def worker(item: tuple[str, Path]) -> int:
        return _download_one_file(item[0], item[1], show_progress=False)

    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        sizes = list(pool.map(worker, tasks))

    total_mb = sum(sizes) / (1024 * 1024)
    print(
        f"      All {len(tasks)} CSV files ready ({total_mb:.1f} MB total) in {time.time() - t0:.1f}s.",
        flush=True,
    )
    return [p for _, p in tasks]


def inspect_hash_and_compress_multi(
    raw_csvs: list[Path],
    gz_csv: Path,
    sample_csv: Path,
    expected_columns: list[str],
    label: str = "dataset",
) -> tuple[str, list[str]]:
    print(f"[{label} 3/7] Validating headers, computing SHA-256, and building {gz_csv.name} ...", flush=True)
    SAMPLE_DIR.mkdir(parents=True, exist_ok=True)

    sample_rows: list[list[str]] = []
    for csv_path in raw_csvs:
        with open(csv_path, "r", encoding="utf-8-sig", newline="") as f_in:
            reader = csv.reader(f_in)
            header = [c.strip() for c in next(reader)]
            if header != expected_columns:
                missing = set(expected_columns) - set(header)
                extra = set(header) - set(expected_columns)
                raise RuntimeError(f"Header mismatch in {csv_path.name}! missing={missing}, extra={extra}")
            while len(sample_rows) < 100:
                try:
                    sample_rows.append(next(reader))
                except StopIteration:
                    break

    with open(sample_csv, "w", encoding="utf-8", newline="") as f_sample:
        writer = csv.writer(f_sample)
        writer.writerow(expected_columns)
        writer.writerows(sample_rows)

    latest_raw_mtime = max(p.stat().st_mtime for p in raw_csvs)
    need_gzip = not gz_csv.exists() or gz_csv.stat().st_mtime < latest_raw_mtime
    sha = hashlib.sha256()

    if need_gzip:
        tmp_gz = gz_csv.with_suffix(".gz.part")
        with gzip.open(tmp_gz, "wb", compresslevel=6) as f_gz:
            for file_idx, csv_path in enumerate(raw_csvs):
                with open(csv_path, "rb") as f_in:
                    raw_bytes = f_in.read()
                # Strip UTF-8 BOM if present
                if raw_bytes.startswith(b"\xef\xbb\xbf"):
                    raw_bytes = raw_bytes[3:]
                if file_idx > 0:
                    # Skip the header line on subsequent partitions
                    nl_pos = raw_bytes.find(b"\n")
                    raw_bytes = raw_bytes[nl_pos + 1 :] if nl_pos != -1 else b""
                if raw_bytes and not raw_bytes.endswith(b"\n"):
                    raw_bytes += b"\n"
                sha.update(raw_bytes)
                f_gz.write(raw_bytes)
        tmp_gz.replace(gz_csv)
    else:
        for file_idx, csv_path in enumerate(raw_csvs):
            with open(csv_path, "rb") as f_in:
                raw_bytes = f_in.read()
            if raw_bytes.startswith(b"\xef\xbb\xbf"):
                raw_bytes = raw_bytes[3:]
            if file_idx > 0:
                nl_pos = raw_bytes.find(b"\n")
                raw_bytes = raw_bytes[nl_pos + 1 :] if nl_pos != -1 else b""
            if raw_bytes and not raw_bytes.endswith(b"\n"):
                raw_bytes += b"\n"
            sha.update(raw_bytes)

    digest = sha.hexdigest()
    gz_mb = gz_csv.stat().st_size / (1024 * 1024)
    sample_display = sample_csv.relative_to(REPO_ROOT) if sample_csv.is_relative_to(REPO_ROOT) else sample_csv
    print(f"      SHA-256: {digest}", flush=True)
    print(f"      Compressed staging archive: {gz_csv.name} ({gz_mb:.1f} MB)", flush=True)
    print(f"      Updated 100-row example sample: {sample_display}", flush=True)
    return digest, list(expected_columns)


def inspect_hash_and_compress(raw_csv: Path, gz_csv: Path, sample_csv: Path) -> tuple[str, list[str]]:
    """Backward-compatible single-file helper (preserves exact byte SHA-256 for single CSVs)."""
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

    return sha.hexdigest(), header


def ensure_schema_volume_and_table(
    cursor,
    catalog: str,
    schema: str,
    volume: str,
    spec: DatasetSpec,
) -> str:
    full_schema = f"{catalog}.{schema}"
    full_volume = f"{catalog}.{schema}.{volume}"
    table_name = assert_safe_identifier(spec.bronze_table, "bronze_table")
    full_table = f"{catalog}.{schema}.{table_name}"

    print(f"[{spec.key} 4/7] Ensuring Unity Catalog schema, volume & table ({full_table}) ...", flush=True)
    cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {full_schema}")
    cursor.execute(f"CREATE VOLUME IF NOT EXISTS {full_volume}")

    col_defs = ",\n    ".join(f"{assert_safe_identifier(c, 'column')} STRING" for c in spec.expected_columns)
    safe_comment = spec.table_comment.replace("'", "")
    ddl = f"""
    CREATE TABLE IF NOT EXISTS {full_table} (
        {col_defs},
        _rescued_data STRING COMMENT 'Malformed/unexpected CSV fields captured by Databricks read_files',
        _ingested_at TIMESTAMP COMMENT 'UTC timestamp when this batch was loaded into Bronze',
        _source_file STRING COMMENT 'Staged file name in Unity Catalog Volume',
        _file_sha256 STRING COMMENT 'SHA-256 checksum of the raw uncompressed source CSV payload for idempotency',
        _batch_id STRING COMMENT 'Unique UUID of the ingestion execution batch',
        _source_name STRING COMMENT 'Archive provenance identifier (source, dataset, version, snapshot date)'
    )
    USING DELTA
    COMMENT '{safe_comment}'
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


def upload_to_uc_volume(host: str, token: str, volume_file_path: str, local_gz: Path, label: str) -> None:
    print(f"[{label} 5/7] Uploading {local_gz.name} -> {volume_file_path} via Databricks Files API ...", flush=True)
    t0 = time.time()
    host_url = host if host.startswith("https://") else f"https://{host}"
    w = WorkspaceClient(host=host_url, token=token)
    with open(local_gz, "rb") as f_stream:
        w.files.upload(volume_file_path, f_stream, overwrite=True)
    print(f"      Upload complete in {time.time() - t0:.1f}s.", flush=True)


def load_volume_into_bronze(
    cursor,
    spec: DatasetSpec,
    full_table: str,
    volume_file_path: str,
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
    read_schema = ", ".join(f"{c} STRING" for c in spec.expected_columns) + ", _rescued_data STRING"
    select_cols = ",\n        ".join(f"src.{c}" for c in spec.expected_columns)

    print(f"[{spec.key} 6/7] Loading {volume_file_path} into Delta table {full_table} (batch_id={batch_id}) ...", flush=True)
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
        f"[{spec.key} 7/7] Bronze Delta load finished in {elapsed:.1f}s: "
        f"rows={loaded_rows:,}, rescued_rows={rescued_rows:,}, "
        f"raw_deal_date_bounds=[{stats[2]} .. {stats[3]}]",
        flush=True,
    )
    return batch_id, loaded_rows


def ingest_one_dataset(
    spec: DatasetSpec,
    host: str,
    http_path: str,
    token: str,
    catalog: str,
    schema: str,
    volume: str,
    force_reload: bool,
) -> None:
    meta = fetch_latest_version_metadata(spec)
    raw_files = download_dataset_files(spec, meta)
    gz_csv = RAW_DIR / f"{meta['archive_prefix']}_v{meta['version_number']}_{meta['detected_date']}.csv.gz"
    sample_csv = SAMPLE_DIR / spec.sample_filename

    if len(raw_files) == 1 and spec.key == "nadlan_gov":
        # Preserve exact raw-file SHA-256 already stored in bronze_property_transactions
        file_sha256, _ = inspect_hash_and_compress(raw_files[0], gz_csv, sample_csv)
        print(f"[{spec.key} 3/7] Verified single-file SHA-256: {file_sha256}", flush=True)
    else:
        file_sha256, _ = inspect_hash_and_compress_multi(
            raw_files, gz_csv, sample_csv, spec.expected_columns, label=spec.key
        )

    with dbsql.connect(server_hostname=host, http_path=http_path, access_token=token) as conn:
        with conn.cursor() as cur:
            full_table = ensure_schema_volume_and_table(cur, catalog, schema, volume, spec)
            existing_rows = check_existing_sha256(cur, full_table, file_sha256)

            if existing_rows > 0 and not force_reload:
                print(
                    f"[{spec.key} 5/7] IDEMPOTENT SKIP: File '{gz_csv.name}' (sha256={file_sha256[:16]}...) "
                    f"is already loaded in {full_table} with {existing_rows:,} rows. "
                    "Zero duplicate rows inserted.",
                    flush=True,
                )
                return

            volume_file_path = f"/Volumes/{catalog}/{schema}/{volume}/{gz_csv.name}"
            if not re.match(r"^/Volumes/[A-Za-z0-9_/\.\-]+$", volume_file_path):
                raise ValueError(f"Invalid Unity Catalog Volume path: {volume_file_path}")

            upload_to_uc_volume(host, token, volume_file_path, gz_csv, label=spec.key)
            load_volume_into_bronze(
                cursor=cur,
                spec=spec,
                full_table=full_table,
                volume_file_path=volume_file_path,
                source_file_name=gz_csv.name,
                file_sha256=file_sha256,
                source_name=meta["source_name"],
                force_reload=force_reload,
            )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Idempotent Bronze loader for Israeli housing transactions.")
    parser.add_argument(
        "--dataset",
        choices=["all", "nadlan_gov", "taxes_full"],
        default="all",
        help="Which Girsaot La'Am dataset(s) to ingest into Bronze (default: all)",
    )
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

    keys = ["nadlan_gov", "taxes_full"] if args.dataset == "all" else [args.dataset]
    for key in keys:
        ingest_one_dataset(
            spec=DATASET_SPECS[key],
            host=host,
            http_path=http_path,
            token=token,
            catalog=catalog,
            schema=schema,
            volume=volume,
            force_reload=args.force_reload,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
