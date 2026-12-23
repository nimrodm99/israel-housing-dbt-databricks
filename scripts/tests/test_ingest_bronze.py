"""Unit tests for Bronze ingestion validation and multi-file idempotency helpers."""

from __future__ import annotations

import csv
import gzip
from pathlib import Path

import pytest

from scripts.ingest_bronze import (
    EXPECTED_RAW_COLUMNS,
    TAXES_FULL_COLUMNS,
    assert_safe_identifier,
    inspect_hash_and_compress,
    inspect_hash_and_compress_multi,
)


def test_assert_safe_identifier_accepts_valid_names() -> None:
    assert assert_safe_identifier("workspace", "catalog") == "workspace"
    assert assert_safe_identifier("israel_housing_dev", "schema") == "israel_housing_dev"
    assert assert_safe_identifier("bronze_taxes_transactions", "table") == "bronze_taxes_transactions"
    assert assert_safe_identifier("_ingested_at", "column") == "_ingested_at"


@pytest.mark.parametrize("bad_name", ["workspace; DROP TABLE x", "my-schema", "123abc", "cat.schema", ""])
def test_assert_safe_identifier_rejects_unsafe_names(bad_name: str) -> None:
    with pytest.raises(ValueError, match="Unsafe SQL identifier"):
        assert_safe_identifier(bad_name, "identifier")


def test_inspect_hash_and_compress_deterministic_sha256(tmp_path: Path) -> None:
    raw_csv = tmp_path / "raw.csv"
    gz_csv = tmp_path / "raw.csv.gz"
    sample_csv = tmp_path / "sample.csv"

    with open(raw_csv, "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(EXPECTED_RAW_COLUMNS)
        writer.writerow([f"val_{i}" for i in range(len(EXPECTED_RAW_COLUMNS))])

    sha1, cols1 = inspect_hash_and_compress(raw_csv, gz_csv, sample_csv)
    sha2, cols2 = inspect_hash_and_compress(raw_csv, gz_csv, sample_csv)

    assert sha1 == sha2
    assert len(sha1) == 64
    assert cols1 == EXPECTED_RAW_COLUMNS
    assert cols2 == EXPECTED_RAW_COLUMNS
    assert gz_csv.exists() and gz_csv.stat().st_size > 0
    assert sample_csv.exists()


def test_inspect_hash_and_compress_multi_strips_duplicate_headers(tmp_path: Path) -> None:
    part1 = tmp_path / "000_part1.csv"
    part2 = tmp_path / "001_part2.csv"
    gz_csv = tmp_path / "combined.csv.gz"
    sample_csv = tmp_path / "sample_taxes.csv"

    for p, city in [(part1, "תל אביב"), (part2, "ירושלים")]:
        with open(p, "w", encoding="utf-8-sig", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(TAXES_FULL_COLUMNS)
            writer.writerow(["5000", city, "100", "1", "001", "15/05/2024", "2500000", "2500000", "דירה", "1.000", "2010", "90", "4", "2026-07-05"])

    sha1, _ = inspect_hash_and_compress_multi([part1, part2], gz_csv, sample_csv, TAXES_FULL_COLUMNS, label="taxes_full")
    sha2, _ = inspect_hash_and_compress_multi([part1, part2], gz_csv, sample_csv, TAXES_FULL_COLUMNS, label="taxes_full")

    assert sha1 == sha2
    with gzip.open(gz_csv, "rt", encoding="utf-8", newline="") as f_gz:
        rows = list(csv.reader(f_gz))
    # Exactly 1 header row + 2 data rows across the 2 partitions
    assert len(rows) == 3
    assert rows[0] == TAXES_FULL_COLUMNS


def test_env_example_covers_all_referenced_env_vars() -> None:
    import re

    repo_root = Path(__file__).resolve().parent.parent.parent
    example_lines = (repo_root / ".env.example").read_text(encoding="utf-8").splitlines()
    example_keys = {
        line.split("=", 1)[0].strip()
        for line in example_lines
        if "=" in line and not line.strip().startswith("#")
    }
    referenced: set[str] = set()
    targets = [
        *list((repo_root / "scripts").rglob("*.py")),
        repo_root / "profiles.example.yml",
        repo_root / "models" / "staging" / "_sources.yml",
    ]
    for path in targets:
        text = path.read_text(encoding="utf-8")
        referenced |= set(re.findall(r"""getenv\(['"]([A-Z0-9_]+)['"]""", text))
        referenced |= set(re.findall(r"""env_var\(['"]([A-Z0-9_]+)['"]""", text))

    missing = referenced - example_keys
    assert not missing, f"Environment variables missing from .env.example: {sorted(missing)}"
