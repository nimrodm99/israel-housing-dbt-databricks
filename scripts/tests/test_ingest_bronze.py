"""Unit tests for Bronze ingestion validation and idempotency helpers."""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from scripts.ingest_bronze import (
    EXPECTED_RAW_COLUMNS,
    assert_safe_identifier,
    inspect_hash_and_compress,
)


def test_assert_safe_identifier_accepts_valid_names() -> None:
    assert assert_safe_identifier("workspace", "catalog") == "workspace"
    assert assert_safe_identifier("israel_housing_dev", "schema") == "israel_housing_dev"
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
