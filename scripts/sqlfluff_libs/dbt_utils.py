"""Offline Jinja mock of dbt_utils macros so SQLFluff can lint dbt SQL in CI without warehouse credentials."""

from __future__ import annotations


def generate_surrogate_key(field_list: list[str]) -> str:
    joined = ", ".join(f"coalesce(cast({col} as string), '')" for col in field_list)
    return f"md5(concat_ws('|', {joined}))"
