"""Builds both the live Databricks AI/BI (Lakeview) Dashboard and the static Portfolio Web Dashboard data.

1. Exports aggregated Gold Marts (`mart_city_monthly_prices`, `mart_neighborhood_prices`,
   `mart_rooms_price_trends`) from Databricks SQL Warehouse into compact JS/JSON assets under
   `docs/dashboard/data/` so the public zero-login portfolio dashboard works both via `file://`
   and on GitHub Pages / Vercel with zero Databricks quota burn per visitor.
2. Creates (or updates) and publishes an interactive Databricks AI/BI Lakeview Dashboard inside
   the user's Databricks Free Edition workspace, and saves the portable `.lvdash.json` definition
   to `sql/israel_housing_dashboard.lvdash.json`.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from databricks import sql as dbsql
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.dashboards import Dashboard
from dotenv import load_dotenv

sys.stdout.reconfigure(encoding="utf-8")

REPO_ROOT = Path(__file__).resolve().parent.parent
WEB_DATA_DIR = REPO_ROOT / "docs" / "dashboard" / "data"
LVDASH_EXPORT_PATH = REPO_ROOT / "sql" / "israel_housing_dashboard.lvdash.json"
DASHBOARD_DISPLAY_NAME = "Israel Housing Market Analytics (dbt + Unity Catalog)"


def export_web_dashboard_data(cursor, catalog: str, schema: str) -> dict:
    print("[1/3] Exporting Gold Marts from Databricks for public interactive portfolio dashboard ...", flush=True)
    WEB_DATA_DIR.mkdir(parents=True, exist_ok=True)

    # 1. Summary KPIs across the warehouse
    cursor.execute(
        f"""
        SELECT
            COUNT(*) AS clean_deals,
            MIN(deal_date) AS min_date,
            MAX(deal_date) AS max_date,
            COUNT(DISTINCT settlement_code) AS cities_cnt
        FROM {catalog}.{schema}.fct_property_transactions
        """
    )
    f_row = cursor.fetchone()

    cursor.execute(
        f"""
        SELECT
            CAST(ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY deal_amount_nis), 0) AS BIGINT),
            CAST(ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY price_per_sqm_nis), 0) AS BIGINT),
            COUNT(*)
        FROM {catalog}.{schema}.fct_property_transactions
        WHERE deal_year = 2025
        """
    )
    n25 = cursor.fetchone()

    # 2. Top 75 cities by total clean residential volume (covers >93% of urban market while keeping bundle fast)
    cursor.execute(
        f"""
        SELECT
            settlement_code,
            MAX(city_name_he) AS city_name_he,
            MAX(city_name_en) AS city_name_en,
            MAX(district_he) AS district_he,
            MAX(district_en) AS district_en,
            SUM(transaction_count) AS total_deals
        FROM {catalog}.{schema}.mart_city_monthly_prices
        GROUP BY settlement_code
        HAVING SUM(transaction_count) >= 500
        ORDER BY total_deals DESC
        LIMIT 85
        """
    )
    cities = [
        {
            "code": int(r[0]),
            "he": r[1],
            "en": r[2],
            "district_he": r[3],
            "district_en": r[4],
            "total_deals": int(r[5]),
        }
        for r in cursor.fetchall()
    ]
    top_codes = {c["code"] for c in cities}
    codes_csv = ",".join(str(c) for c in sorted(top_codes))

    # 3. Annual city series (1998-2026) computed cleanly from fct_property_transactions for exact annual medians & YoY
    cursor.execute(
        f"""
        WITH yr AS (
            SELECT
                settlement_code,
                deal_year,
                COUNT(*) AS cnt,
                ROUND(SUM(CASE WHEN new_or_second_hand = 'new_build' THEN 1.0 ELSE 0.0 END) / COUNT(*) * 100.0, 1) AS new_pct,
                CAST(ROUND(PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY deal_amount_nis), 0) AS BIGINT) AS p25,
                CAST(ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY deal_amount_nis), 0) AS BIGINT) AS med,
                CAST(ROUND(PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY deal_amount_nis), 0) AS BIGINT) AS p75,
                CAST(ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY price_per_sqm_nis), 0) AS BIGINT) AS ppsqm
            FROM {catalog}.{schema}.fct_property_transactions
            WHERE settlement_code IN ({codes_csv})
            GROUP BY settlement_code, deal_year
        )
        SELECT
            c.settlement_code,
            c.deal_year,
            c.cnt,
            c.new_pct,
            c.p25,
            c.med,
            c.p75,
            c.ppsqm,
            CASE WHEN p.med > 0 THEN ROUND((c.med - p.med) * 100.0 / p.med, 2) END AS yoy_price,
            CASE WHEN p.ppsqm > 0 THEN ROUND((c.ppsqm - p.ppsqm) * 100.0 / p.ppsqm, 2) END AS yoy_ppsqm,
            CASE WHEN p.cnt > 0 THEN ROUND((c.cnt - p.cnt) * 100.0 / p.cnt, 2) END AS yoy_vol
        FROM yr c
        LEFT JOIN yr p
          ON c.settlement_code = p.settlement_code AND p.deal_year = c.deal_year - 1
        ORDER BY c.settlement_code, c.deal_year
        """
    )
    # Compact array format: [code, year, cnt, new_pct, p25, med, p75, ppsqm, yoy_price, yoy_ppsqm, yoy_vol]
    city_yearly = [
        [
            int(r[0]),
            int(r[1]),
            int(r[2]),
            float(r[3] or 0),
            int(r[4] or 0),
            int(r[5] or 0),
            int(r[6] or 0),
            int(r[7] or 0),
            float(r[8]) if r[8] is not None else None,
            float(r[9]) if r[9] is not None else None,
            float(r[10]) if r[10] is not None else None,
        ]
        for r in cursor.fetchall()
    ]

    # 4. Monthly city series (2015-2026) from mart_city_monthly_prices
    cursor.execute(
        f"""
        SELECT
            settlement_code,
            DATE_FORMAT(year_month, 'yyyy-MM') AS ym,
            transaction_count,
            CAST(median_price_nis AS BIGINT),
            CAST(median_price_per_sqm_nis AS BIGINT),
            yoy_median_price_change_pct,
            yoy_ppsqm_change_pct
        FROM {catalog}.{schema}.mart_city_monthly_prices
        WHERE settlement_code IN ({codes_csv})
          AND deal_year >= 2015
          AND is_reliable_sample = true
        ORDER BY settlement_code, ym
        """
    )
    # [code, ym, cnt, med, ppsqm, yoy_price, yoy_ppsqm]
    city_monthly = [
        [
            int(r[0]),
            r[1],
            int(r[2]),
            int(r[3] or 0),
            int(r[4] or 0),
            float(r[5]) if r[5] is not None else None,
            float(r[6]) if r[6] is not None else None,
        ]
        for r in cursor.fetchall()
    ]

    # 5. Neighborhood annual series from mart_neighborhood_prices (all neighborhoods with >= 15 total deals)
    cursor.execute(
        f"""
        WITH qualified AS (
            SELECT settlement_code, neighborhood_name_he
            FROM {catalog}.{schema}.mart_neighborhood_prices
            WHERE settlement_code IN ({codes_csv})
            GROUP BY settlement_code, neighborhood_name_he
            HAVING SUM(transaction_count) >= 15
        )
        SELECT
            m.settlement_code,
            m.neighborhood_name_he,
            m.deal_year,
            m.transaction_count,
            m.new_build_share_pct,
            CAST(m.p25_price_nis AS BIGINT),
            CAST(m.median_price_nis AS BIGINT),
            CAST(m.p75_price_nis AS BIGINT),
            CAST(m.median_price_per_sqm_nis AS BIGINT),
            m.median_area_sqm,
            m.yoy_median_price_change_pct,
            m.yoy_ppsqm_change_pct,
            m.yoy_volume_change_pct
        FROM {catalog}.{schema}.mart_neighborhood_prices m
        INNER JOIN qualified q
          ON m.settlement_code = q.settlement_code
         AND m.neighborhood_name_he = q.neighborhood_name_he
        WHERE m.deal_year >= 2005
          AND m.transaction_count >= 3
        ORDER BY m.settlement_code, m.neighborhood_name_he, m.deal_year
        """
    )
    # [code, neigh_he, year, cnt, new_pct, p25, med, p75, ppsqm, area, yoy_price, yoy_ppsqm, yoy_vol]
    neighborhood_yearly = [
        [
            int(r[0]),
            r[1],
            int(r[2]),
            int(r[3]),
            float(r[4] or 0),
            int(r[5] or 0),
            int(r[6] or 0),
            int(r[7] or 0),
            int(r[8] or 0),
            float(r[9] or 0),
            float(r[10]) if r[10] is not None else None,
            float(r[11]) if r[11] is not None else None,
            float(r[12]) if r[12] is not None else None,
        ]
        for r in cursor.fetchall()
    ]

    # 6. Room-count & new_vs_second_hand trends from mart_rooms_price_trends (2012-2026)
    cursor.execute(
        f"""
        SELECT
            settlement_code,
            deal_year,
            rooms_bucket,
            new_or_second_hand,
            transaction_count,
            CAST(median_price_nis AS BIGINT),
            CAST(median_price_per_sqm_nis AS BIGINT),
            yoy_median_price_change_pct
        FROM {catalog}.{schema}.mart_rooms_price_trends
        WHERE settlement_code IN ({codes_csv})
          AND deal_year >= 2012
          AND is_reliable_sample = true
        ORDER BY settlement_code, deal_year, rooms_bucket, new_or_second_hand
        """
    )
    # [code, year, rooms, new_or_sh, cnt, med, ppsqm, yoy_price]
    rooms_yearly = [
        [
            int(r[0]),
            int(r[1]),
            r[2],
            r[3],
            int(r[4]),
            int(r[5] or 0),
            int(r[6] or 0),
            float(r[7]) if r[7] is not None else None,
        ]
        for r in cursor.fetchall()
    ]

    distinct_exported_neighs = len({(r[0], r[1]) for r in neighborhood_yearly})
    payload = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "summary": {
            "bronze_total_records": 4546499,
            "taxes_spine_records": 3217592,
            "clean_residential_deals": int(f_row[0]),
            "min_deal_date": str(f_row[1]),
            "max_deal_date": str(f_row[2]),
            "total_municipalities": int(f_row[3]),
            "exported_cities": len(cities),
            "exported_neighborhoods": distinct_exported_neighs,
            "national_2025_median_price_nis": int(n25[0]),
            "national_2025_median_ppsqm_nis": int(n25[1]),
            "national_2025_deals": int(n25[2]),
        },
        "cities": cities,
        "city_yearly": city_yearly,
        "city_monthly": city_monthly,
        "neighborhood_yearly": neighborhood_yearly,
        "rooms_yearly": rooms_yearly,
    }

    json_str = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    js_path = WEB_DATA_DIR / "housing_marts.js"
    js_path.write_text(f"window.HOUSING_MARTS = {json_str};\n", encoding="utf-8")

    mb = js_path.stat().st_size / (1024 * 1024)
    print(
        f"      Exported {len(cities)} cities, {distinct_exported_neighs:,} neighborhoods, "
        f"{len(neighborhood_yearly):,} neighborhood-year rows -> {js_path.name} ({mb:.2f} MB)",
        flush=True,
    )
    return payload["summary"]


def build_lakeview_serialized_json(catalog: str, schema: str) -> str:
    """Constructs a clean Databricks AI/BI Lakeview dashboard specification over our Gold Marts."""
    lvdash = {
        "datasets": [
            {
                "name": "ds_kpi_summary",
                "displayName": "Warehouse KPI Summary",
                "queryLines": [
                    "SELECT\n",
                    "  COUNT(*) AS total_clean_deals,\n",
                    "  COUNT(DISTINCT CONCAT(settlement_code, '-', neighborhood_name_he)) AS distinct_neighborhoods,\n",
                    "  CAST(ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY CASE WHEN deal_year = 2025 THEN deal_amount_nis END), 0) AS BIGINT) AS national_median_2025_nis,\n",
                    "  CAST(ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY CASE WHEN deal_year = 2025 THEN price_per_sqm_nis END), 0) AS BIGINT) AS national_ppsqm_2025_nis\n",
                    f"FROM {catalog}.{schema}.fct_property_transactions\n",
                ],
            },
            {
                "name": "ds_city_monthly",
                "displayName": "City Monthly Prices & YoY",
                "queryLines": [
                    "SELECT\n",
                    "  city_name_he,\n",
                    "  city_name_en,\n",
                    "  district_en,\n",
                    "  CAST(year_month AS TIMESTAMP) AS year_month,\n",
                    "  deal_year,\n",
                    "  transaction_count,\n",
                    "  median_price_nis,\n",
                    "  median_price_per_sqm_nis,\n",
                    "  yoy_median_price_change_pct,\n",
                    "  yoy_ppsqm_change_pct\n",
                    f"FROM {catalog}.{schema}.mart_city_monthly_prices\n",
                    "WHERE is_reliable_sample = true\n",
                    "  AND deal_year >= 2012\n",
                    "  AND settlement_code IN (5000, 3000, 4000, 7900, 8300, 9000, 7400, 8600)\n",
                    "ORDER BY year_month ASC\n",
                ],
            },
            {
                "name": "ds_neighborhood_yoy",
                "displayName": "Neighborhood Annual Prices & YoY",
                "queryLines": [
                    "SELECT\n",
                    "  city_name_he,\n",
                    "  neighborhood_name_he,\n",
                    "  deal_year,\n",
                    "  transaction_count,\n",
                    "  CAST(median_price_nis AS BIGINT) AS median_price_nis,\n",
                    "  CAST(median_price_per_sqm_nis AS BIGINT) AS median_price_per_sqm_nis,\n",
                    "  yoy_median_price_change_pct,\n",
                    "  yoy_ppsqm_change_pct,\n",
                    "  new_build_share_pct\n",
                    f"FROM {catalog}.{schema}.mart_neighborhood_prices\n",
                    "WHERE is_reliable_sample = true AND deal_year >= 2015\n",
                    "ORDER BY deal_year DESC, transaction_count DESC\n",
                ],
            },
            {
                "name": "ds_rooms_trends",
                "displayName": "Rooms & New Build Trends",
                "queryLines": [
                    "SELECT\n",
                    "  city_name_he,\n",
                    "  deal_year,\n",
                    "  rooms_bucket,\n",
                    "  new_or_second_hand,\n",
                    "  transaction_count,\n",
                    "  CAST(median_price_nis AS BIGINT) AS median_price_nis,\n",
                    "  CAST(median_price_per_sqm_nis AS BIGINT) AS median_price_per_sqm_nis,\n",
                    "  yoy_median_price_change_pct\n",
                    f"FROM {catalog}.{schema}.mart_rooms_price_trends\n",
                    "WHERE is_reliable_sample = true\n",
                    "  AND deal_year >= 2015\n",
                    "  AND settlement_code IN (5000, 3000, 4000, 7900, 8300, 9000, 7400, 8600, 6400, 1200)\n",
                    "ORDER BY deal_year DESC, city_name_he ASC, rooms_bucket ASC\n",
                ],
            },
        ],
        "pages": [
            {
                "name": "overview_page",
                "displayName": "Israel Housing Analytics",
                "pageType": "PAGE_TYPE_CANVAS",
                "layout": [
                    {
                        "widget": {
                            "name": "header_banner",
                            "multilineTextboxSpec": {
                                "lines": [
                                    "# Israel Housing Market Warehouse — dbt + Databricks Unity Catalog\n",
                                    "Curated arms-length residential transactions from **Adv. Guy Zomer's Girsaot La'Am (`over.org.il`)** archive of Israel Tax Authority filings (1998–2026).\n",
                                ]
                            },
                        },
                        "position": {"x": 0, "y": 0, "width": 6, "height": 2},
                    },
                    {
                        "widget": {
                            "name": "kpi_total_deals",
                            "queries": [
                                {
                                    "name": "main_query",
                                    "query": {
                                        "datasetName": "ds_kpi_summary",
                                        "fields": [
                                            {"name": "total_clean_deals", "expression": "`total_clean_deals`"}
                                        ],
                                        "disaggregated": True,
                                    },
                                }
                            ],
                            "spec": {
                                "version": 2,
                                "widgetType": "counter",
                                "encodings": {
                                    "value": {
                                        "fieldName": "total_clean_deals",
                                        "displayName": "Clean Residential Deals",
                                    }
                                },
                                "frame": {"showTitle": True, "title": "Curated Residential Deals (1998-2026)"},
                            },
                        },
                        "position": {"x": 0, "y": 2, "width": 2, "height": 3},
                    },
                    {
                        "widget": {
                            "name": "kpi_median_2025",
                            "queries": [
                                {
                                    "name": "main_query",
                                    "query": {
                                        "datasetName": "ds_kpi_summary",
                                        "fields": [
                                            {
                                                "name": "national_median_2025_nis",
                                                "expression": "`national_median_2025_nis`",
                                            }
                                        ],
                                        "disaggregated": True,
                                    },
                                }
                            ],
                            "spec": {
                                "version": 2,
                                "widgetType": "counter",
                                "encodings": {
                                    "value": {
                                        "fieldName": "national_median_2025_nis",
                                        "displayName": "2025 Median Price (NIS)",
                                    }
                                },
                                "frame": {"showTitle": True, "title": "National Median Price (2025, NIS)"},
                            },
                        },
                        "position": {"x": 2, "y": 2, "width": 2, "height": 3},
                    },
                    {
                        "widget": {
                            "name": "kpi_ppsqm_2025",
                            "queries": [
                                {
                                    "name": "main_query",
                                    "query": {
                                        "datasetName": "ds_kpi_summary",
                                        "fields": [
                                            {
                                                "name": "national_ppsqm_2025_nis",
                                                "expression": "`national_ppsqm_2025_nis`",
                                            }
                                        ],
                                        "disaggregated": True,
                                    },
                                }
                            ],
                            "spec": {
                                "version": 2,
                                "widgetType": "counter",
                                "encodings": {
                                    "value": {
                                        "fieldName": "national_ppsqm_2025_nis",
                                        "displayName": "2025 Median NIS/Sqm",
                                    }
                                },
                                "frame": {"showTitle": True, "title": "National Median Price / Sqm (2025, NIS)"},
                            },
                        },
                        "position": {"x": 4, "y": 2, "width": 2, "height": 3},
                    },
                    {
                        "widget": {
                            "name": "chart_city_monthly_ppsqm",
                            "queries": [
                                {
                                    "name": "main_query",
                                    "query": {
                                        "datasetName": "ds_city_monthly",
                                        "fields": [
                                            {"name": "year_month", "expression": "`year_month`"},
                                            {"name": "city_name_en", "expression": "`city_name_en`"},
                                            {
                                                "name": "median_price_per_sqm_nis",
                                                "expression": "AVG(`median_price_per_sqm_nis`)",
                                            },
                                        ],
                                        "disaggregated": False,
                                    },
                                }
                            ],
                            "spec": {
                                "version": 3,
                                "widgetType": "line",
                                "encodings": {
                                    "x": {
                                        "fieldName": "year_month",
                                        "scale": {"type": "temporal"},
                                        "displayName": "Month",
                                    },
                                    "y": {
                                        "fieldName": "median_price_per_sqm_nis",
                                        "scale": {"type": "quantitative"},
                                        "displayName": "Median NIS / Sqm",
                                    },
                                    "color": {
                                        "fieldName": "city_name_en",
                                        "scale": {"type": "categorical"},
                                        "displayName": "City",
                                    },
                                },
                                "frame": {
                                    "showTitle": True,
                                    "title": "Monthly Median Price per Sqm (NIS) — Major Israeli Cities",
                                },
                            },
                        },
                        "position": {"x": 0, "y": 5, "width": 6, "height": 6},
                    },
                    {
                        "widget": {
                            "name": "table_neighborhood_yoy",
                            "queries": [
                                {
                                    "name": "main_query",
                                    "query": {
                                        "datasetName": "ds_neighborhood_yoy",
                                        "fields": [
                                            {"name": "city_name_he", "expression": "`city_name_he`"},
                                            {"name": "neighborhood_name_he", "expression": "`neighborhood_name_he`"},
                                            {"name": "deal_year", "expression": "`deal_year`"},
                                            {"name": "transaction_count", "expression": "`transaction_count`"},
                                            {"name": "median_price_nis", "expression": "`median_price_nis`"},
                                            {
                                                "name": "median_price_per_sqm_nis",
                                                "expression": "`median_price_per_sqm_nis`",
                                            },
                                            {
                                                "name": "yoy_median_price_change_pct",
                                                "expression": "`yoy_median_price_change_pct`",
                                            },
                                            {"name": "yoy_ppsqm_change_pct", "expression": "`yoy_ppsqm_change_pct`"},
                                        ],
                                        "disaggregated": True,
                                    },
                                }
                            ],
                            "spec": {
                                "version": 1,
                                "widgetType": "table",
                                "encodings": {
                                    "columns": [
                                        {"fieldName": "city_name_he", "displayName": "City (עיר)"},
                                        {"fieldName": "neighborhood_name_he", "displayName": "Neighborhood (שכונה)"},
                                        {"fieldName": "deal_year", "displayName": "Year"},
                                        {"fieldName": "transaction_count", "displayName": "Deals"},
                                        {"fieldName": "median_price_nis", "displayName": "Median Price (₪)"},
                                        {"fieldName": "median_price_per_sqm_nis", "displayName": "Median ₪/Sqm"},
                                        {"fieldName": "yoy_median_price_change_pct", "displayName": "YoY Price %"},
                                        {"fieldName": "yoy_ppsqm_change_pct", "displayName": "YoY ₪/Sqm %"},
                                    ]
                                },
                                "frame": {
                                    "showTitle": True,
                                    "title": "Neighborhood Price & YoY (%) Explorer (Searchable)",
                                },
                            },
                        },
                        "position": {"x": 0, "y": 11, "width": 6, "height": 7},
                    },
                    {
                        "widget": {
                            "name": "table_rooms_trends",
                            "queries": [
                                {
                                    "name": "main_query",
                                    "query": {
                                        "datasetName": "ds_rooms_trends",
                                        "fields": [
                                            {"name": "city_name_he", "expression": "`city_name_he`"},
                                            {"name": "deal_year", "expression": "`deal_year`"},
                                            {"name": "rooms_bucket", "expression": "`rooms_bucket`"},
                                            {"name": "new_or_second_hand", "expression": "`new_or_second_hand`"},
                                            {"name": "transaction_count", "expression": "`transaction_count`"},
                                            {"name": "median_price_nis", "expression": "`median_price_nis`"},
                                            {
                                                "name": "median_price_per_sqm_nis",
                                                "expression": "`median_price_per_sqm_nis`",
                                            },
                                            {
                                                "name": "yoy_median_price_change_pct",
                                                "expression": "`yoy_median_price_change_pct`",
                                            },
                                        ],
                                        "disaggregated": True,
                                    },
                                }
                            ],
                            "spec": {
                                "version": 1,
                                "widgetType": "table",
                                "encodings": {
                                    "columns": [
                                        {"fieldName": "city_name_he", "displayName": "City (עיר)"},
                                        {"fieldName": "deal_year", "displayName": "Year"},
                                        {"fieldName": "rooms_bucket", "displayName": "Rooms"},
                                        {"fieldName": "new_or_second_hand", "displayName": "Segment"},
                                        {"fieldName": "transaction_count", "displayName": "Deals"},
                                        {"fieldName": "median_price_nis", "displayName": "Median Price (₪)"},
                                        {"fieldName": "median_price_per_sqm_nis", "displayName": "Median ₪/Sqm"},
                                        {"fieldName": "yoy_median_price_change_pct", "displayName": "YoY Price %"},
                                    ]
                                },
                                "frame": {
                                    "showTitle": True,
                                    "title": "Apartment Size (Rooms) & New-Build vs. Second-Hand Trends",
                                },
                            },
                        },
                        "position": {"x": 0, "y": 18, "width": 6, "height": 6},
                    },
                ],
            }
        ],
        "uiSettings": {
            "theme": {"widgetHeaderAlignment": "ALIGNMENT_UNSPECIFIED"},
            "applyModeEnabled": False,
        },
    }
    return json.dumps(lvdash, ensure_ascii=False, indent=2)


def deploy_lakeview_dashboard(host: str, token: str, warehouse_id: str, catalog: str, schema: str) -> str:
    print("[2/3] Creating/updating and publishing live Databricks AI/BI Dashboard ...", flush=True)
    serialized = build_lakeview_serialized_json(catalog, schema)
    LVDASH_EXPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    LVDASH_EXPORT_PATH.write_text(serialized, encoding="utf-8")

    host_url = host if host.startswith("https://") else f"https://{host}"
    w = WorkspaceClient(host=host_url, token=token)
    me = w.current_user.me().user_name
    parent_path = f"/Users/{me}"

    existing_id = None
    for d in w.lakeview.list():
        if d.display_name == DASHBOARD_DISPLAY_NAME:
            existing_id = d.dashboard_id
            break

    if existing_id:
        updated = w.lakeview.update(
            dashboard_id=existing_id,
            dashboard=Dashboard(
                display_name=DASHBOARD_DISPLAY_NAME,
                serialized_dashboard=serialized,
                warehouse_id=warehouse_id,
            ),
        )
        dash_id = updated.dashboard_id
        print(f"      Updated existing Databricks AI/BI Dashboard: id={dash_id}", flush=True)
    else:
        created = w.lakeview.create(
            dashboard=Dashboard(
                display_name=DASHBOARD_DISPLAY_NAME,
                parent_path=parent_path,
                serialized_dashboard=serialized,
                warehouse_id=warehouse_id,
            )
        )
        dash_id = created.dashboard_id
        print(f"      Created new Databricks AI/BI Dashboard: id={dash_id}", flush=True)

    w.lakeview.publish(dashboard_id=dash_id, warehouse_id=warehouse_id, embed_credentials=True)
    dash_url = f"{host_url}/dashboardsv3/{dash_id}/published"
    print(f"[3/3] Published live Databricks AI/BI Dashboard: {dash_url}", flush=True)
    return dash_url


def main() -> int:
    load_dotenv(REPO_ROOT / ".env", override=False)
    skip_export = "--skip-export" in sys.argv
    host = (os.getenv("DATABRICKS_HOST") or "").strip().replace("https://", "").rstrip("/")
    http_path = (os.getenv("DATABRICKS_HTTP_PATH") or "").strip()
    token = (os.getenv("DATABRICKS_TOKEN") or "").strip()
    catalog = (os.getenv("DATABRICKS_CATALOG") or "workspace").strip()
    schema = (os.getenv("DATABRICKS_SCHEMA") or "israel_housing_dev").strip()

    if not host or not http_path or not token:
        print("ERROR: Missing Databricks credentials in .env", file=sys.stderr)
        return 1

    warehouse_id = http_path.rstrip("/").rsplit("/", 1)[-1]

    if not skip_export:
        with dbsql.connect(server_hostname=host, http_path=http_path, access_token=token) as conn:
            with conn.cursor() as cur:
                export_web_dashboard_data(cur, catalog, schema)

    deploy_lakeview_dashboard(host, token, warehouse_id, catalog, schema)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
