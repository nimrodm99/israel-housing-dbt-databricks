# Israel Housing Transactions Data Warehouse (`dbt` + `Databricks`)

An end-to-end **batch** analytical data warehouse of historical Israeli real estate transactions (1998–2026) built on **Databricks Free Edition** (Serverless SQL Warehouse, Unity Catalog, Delta Lake) and **dbt Core** (`dbt-databricks`).

[![CI](https://github.com/nimrodm99/israel-housing-dbt-databricks/actions/workflows/ci.yml/badge.svg)](https://github.com/nimrodm99/israel-housing-dbt-databricks/actions/workflows/ci.yml)

---

## Key Highlights at a Glance

- **4.55M Raw Records → 1.77M Curated Residential Deals:** Ingests two complementary Israel Tax Authority snapshots preserved by **Adv. Guy Zomer's "Girsaot La'Am" (`over.org.il`)** into immutable Unity Catalog **Bronze** Delta tables with content-addressed (`SHA-256`) idempotency.
- **6.6x Neighborhood Coverage via Spatial Parcel Bridge:** Combines the 3.22M full historical transaction spine (`1998–2026`, including exact sold ownership share `portion`) with 1:1 deduplicated parcel-to-neighborhood and deal-level lookups from `nadlan.gov.il` (`1.33M` rows) — lifting verified neighborhood attribution from `167K` (`9.5%`) to **`1.10M` clean residential transactions (`62.1%`)** across **1,108 neighborhoods** with zero join fan-out.
- **Kimball Star Schema + SCD Type 2 + Incremental `MERGE`:** Models `fct_property_transactions` (`incremental` Delta `MERGE` on `transaction_id`), `dim_city` (`970` localities), `dim_date` (`1998–2027`), `dim_property` (`134` profiles), and `snap_city_districts` (`SCD Type 2`), feeding three analytical KPI marts (`mart_city_monthly_prices`, `mart_neighborhood_prices`, `mart_rooms_price_trends`).
- **90 Automated dbt Checks + Pytest + SQLFluff CI:** 88 dbt schema, relationship, and singular business-invariant tests + 2 dbt unit tests + 8 Python ingestion unit tests + GitHub Actions CI running offline without warehouse secrets.
- **Dual BI Serving Layer (`$0` Cost):** Publishes both a native **Databricks AI/BI (Lakeview) SQL Dashboard** inside the workspace and a zero-login **Static Interactive Web Dashboard** (`docs/dashboard/index.html`) for instant sub-second portfolio exploration without burning Free Edition compute quota.

---

## Architecture & dbt Lineage

This is an honest **batch** data warehouse (no artificial streaming components). Because **Databricks Free Edition** restricts outbound internet egress from serverless compute, raw snapshots are downloaded locally in Python, compressed (~8x smaller `.csv.gz`), staged into a **Unity Catalog Volume**, and loaded idempotently into **Bronze** Delta tables before **dbt** transforms them through **Silver**, **Gold**, and **Analytics Marts**.

```mermaid
flowchart LR
    subgraph Source["Public Open Archive (External)"]
        OVER["Adv. Guy Zomer — Girsaot La'Am<br/>(over.org.il / Cloudflare R2 CSVs)"]
    end

    subgraph Local["Local Runner & GitHub Actions CI"]
        ING["Python Ingestion CLI<br/>(Parallel Download + SHA-256 + Gzip)"]
        DBT["dbt Core 1.12 (dbt-databricks)<br/>+ Pytest + SQLFluff CI"]
    end

    subgraph Databricks["Databricks Free Edition (Unity Catalog: workspace)"]
        VOL["UC Volume<br/>/Volumes/workspace/.../raw_landing"]
        BRZ["Bronze (2 Immutable Delta Tables)<br/>bronze_taxes_transactions (3.22M rows)<br/>bronze_property_transactions (1.33M rows)"]
        SLV["Silver (dbt Staging & Intermediate)<br/>1:1 Parcel->Neighborhood bridge, Hebrew norm,<br/>deduplication, portion & outlier classification"]
        GLD["Gold Core (Star Schema + SCD2)<br/>fct_property_transactions (incremental MERGE)<br/>dim_city, dim_date, dim_property, snap_city_districts"]
        MRT["Gold Analytics Marts<br/>mart_city_monthly_prices<br/>mart_neighborhood_prices<br/>mart_rooms_price_trends"]
        AIBI["Databricks AI/BI Dashboard<br/>(2X-Small Serverless Warehouse)"]
    end

    subgraph Web["Public Portfolio Serving ($0)"]
        CDN["Interactive Web Dashboard<br/>(docs/dashboard/index.html • GitHub Pages)"]
    end

    OVER --> ING
    ING --> VOL
    VOL --> BRZ
    DBT --> SLV
    BRZ --> SLV
    SLV --> GLD
    GLD --> MRT
    MRT --> AIBI
    MRT --> CDN
```

### Verified `dbt` Lineage Graph (`Bronze → Silver → Gold → Marts`)
![dbt Lineage Graph](docs/images/dbt_lineage.png)

---

## Dashboards Preview

### 1. City & Market Cycle Overview (`Tel Aviv-Yafo` — Median Price, IQR, Volume & YoY %)
![Dashboard City Overview](docs/images/dashboard_overview.png)

### 2. Neighborhood-Level Drilldown & Annual YoY Explorer (1,100+ Neighborhoods)
![Dashboard Neighborhood View](docs/images/dashboard_neighborhood.png)

- **Native Databricks AI/BI Dashboard Spec:** [`sql/israel_housing_dashboard.lvdash.json`](sql/israel_housing_dashboard.lvdash.json) (deployed programmatically via [`scripts/build_dashboards.py`](scripts/build_dashboards.py) alongside the 4 saved SQL queries in [`sql/`](sql/)).
- **Zero-Login Portfolio Web Dashboard:** Open [`docs/dashboard/index.html`](docs/dashboard/index.html) locally or serve `/docs` via **GitHub Pages** (`https://<username>.github.io/israel-housing-dbt-databricks/dashboard/`).

---

## Data Source & Provenance

### Attribution & Credit
- **Archive Maintainer:** **[Adv. Guy Zomer](https://www.z-g.co.il/)** via the civic transparency platform **"Girsaot La'Am" (`גרסאות לעם`)** at **[https://www.over.org.il](https://www.over.org.il)**.
- **Original Underlying Source:** Statutory real estate transaction filings submitted to the **Israel Tax Authority — Land Taxation (`רשות המסים — מיסוי מקרקעין`)**, originally published via `nadlan.taxes.gov.il` and `nadlan.gov.il`.
- **Terms of Use:** `over.org.il` makes collected public government datasets freely available without usage restrictions or API keys. Full credit is given to **Adv. Guy Zomer (`גרסאות לעם` / `over.org.il`)** for preserving and hosting the open snapshots and to the **Israel Tax Authority** as the original reporting source.

### Why Not Pull Directly from the Israel Tax Authority or `data.gov.il`?
1. **Absent from `data.gov.il`:** Transaction-level real estate filings are not published on Israel's central open-data portal (`data.gov.il`).
2. **Systematic Access Blocked Upstream:** The Israel Tax Authority restricted bulk access to its real estate portals, imposing strict per-query caps, identification gates, and anti-scraping blocks.
3. **Engineering & Ethical Boundary:** This project never scrapes government portals or attempts to circumvent access restrictions. It operates strictly on the public static CSV snapshots archived by `over.org.il`.

### Dual-Snapshot Hybrid Design & Implications on Data Freshness
Exploratory Data Analysis (EDA) in Phase 1 uncovered a critical trade-off between the two real-estate snapshots archived on `over.org.il`:
1. **`taxes_nadlan_full` (`bronze_taxes_transactions`, 3,217,592 rows across 51 settlement CSVs, `1998-01-01` – `2026-09-17`):** Provides **near-complete (~90%–98%) national market coverage across every full year from 1998 through 2025** plus explicit sold ownership fraction (`portion`), but omits neighborhood, street address, floor, and Sale Law (`hok_hamecher`) attributes.
2. **`nadlan_gov_full` (`bronze_property_transactions`, 1,328,907 raw rows / ~640K unique deals, updated Dec 2026):** Includes neighborhood, street address, Hebrew floor descriptions, Sale Law (`hok_hamecher`), and coordinates, but contains ~52% overlapping scrape duplicates and recency-skewed partial coverage (~15% in 1998–2020 vs. ~54% in 2025).

**How We Combine Them Without Duplicates (`Spine + 1:1 Enrichment`):**
- We **never** `UNION` overlapping rows across the two scrapers. `bronze_taxes_transactions` acts as the single authoritative transaction spine, while `bronze_property_transactions` is collapsed via `ROW_NUMBER() = 1` (enforced by `unique` dbt tests) into two `1:1` lookup models (`int_nadlan_gov_deal_enrichment` and `int_parcel_neighborhood_lookup`) joined via `LEFT JOIN`.
- **Snapshot Freshness Semantics:** Because the upstream source is a frozen historical snapshot rather than a live feed, `dbt source freshness` in [`models/staging/_sources.yml`](models/staging/_sources.yml) checks pipeline load recency (`loaded_at_field: _ingested_at`) rather than `deal_date`, and trailing partial-year data (`2026`) is explicitly annotated in downstream analyses.

---

## Silver Cleansing & Outlier Classification Rules

All 3.22M deduplicated spine transactions are preserved in `int_property_transactions_cleansed` with an explicit `outlier_reason` before curating `fct_property_transactions` (`WHERE is_clean_residential_deal = true`):

| `outlier_reason` | `is_clean_residential_deal` | Measured Rows | Rule Definition |
| :--- | :---: | ---: | :--- |
| **`ok`** | **`true`** | **`1,767,769`** | Arms-length built residential transaction passing all checks below |
| `partial_ownership_transfer` | `false` | `704,976` | Fractional ownership transfer (`sold_portion` outside `[0.99, 1.01]`, e.g., inheritance/divorce) |
| `non_residential_property` | `false` | `427,634` | Commercial, office, industrial, storage, parking, or unbuilt land |
| `missing_or_implausible_area` | `false` | `193,647` | Reported `gross_area_sqm` missing/`0` or outside `[15, 1,000]` sqm |
| `missing_or_implausible_price` | `false` | `60,263` | `deal_amount_nis` missing or outside `[100,000, 150,000,000]` NIS |
| `missing_settlement_code` | `false` | `47,732` | Missing municipality CBS code |
| `implausible_price_per_sqm` | `false` | `15,571` | `price_per_sqm_nis` outside `[1,500, 250,000]` NIS/sqm |

---

## Repository Structure

```text
israel-housing-dbt-databricks/
├── .github/workflows/ci.yml # Offline CI: pytest, dbt deps/parse, SQLFluff lint
├── data/sample/             # 100-row EXAMPLE_ONLY CSV samples (full raw files gitignored)
├── docs/
│   ├── dashboard/           # Zero-login interactive portfolio web dashboard (HTML + ECharts + exported marts)
│   ├── images/              # Verified dbt lineage & dashboard PNG screenshots
│   ├── technical-documentation.pdf  # Full Hebrew RTL technical & development process documentation
│   └── development-notes.md # Hebrew development process notes, EDA findings & architecture trade-offs
├── macros/                  # normalize_hebrew_text, parse_hebrew_floor, calculate_price_per_sqm
├── models/
│   ├── staging/             # _sources.yml, stg_girsaot__taxes_transactions, stg_girsaot__nadlan_gov_transactions
│   ├── intermediate/        # 1:1 deal & parcel-neighborhood lookups + int_property_transactions_cleansed
│   └── marts/
│       ├── core/            # dim_date, dim_city, dim_property, fct_property_transactions (incremental MERGE)
│       └── analytics/       # mart_city_monthly_prices, mart_neighborhood_prices, mart_rooms_price_trends
├── scripts/                 # ingest_bronze.py, run_dbt.py, build_dashboards.py, capture_readme_assets.py + pytest
├── seeds/                   # seed_city_districts.csv (60 Israeli CBS municipalities -> districts & demand tiers)
├── snapshots/               # snap_city_districts.sql (SCD Type 2 dimension history)
├── sql/                     # 4 saved dashboard SQL queries + israel_housing_dashboard.lvdash.json
├── tests/                   # 4 singular business-invariant SQL tests + 2 dbt unit tests (tests/unit/)
├── .env.example             # Environment variable template (no secrets)
├── .sqlfluff                # SQLFluff linter config (Databricks dialect + dbt templater)
├── dbt_project.yml          # dbt project configuration
├── packages.yml             # dbt-labs/dbt_utils dependency
└── profiles.example.yml     # Template dbt profile (`dev` via env_var + offline `ci` target)
```

---

## Running from Scratch (Zero Cost)

### 1. Provision Databricks Free Edition
1. Create a free account at **[Databricks Free Edition](https://www.databricks.com/learn/free-edition)** (no credit card required).
2. Open **SQL Warehouses → Serverless Starter Warehouse (`2X-Small`) → Connection details** and copy:
   - **Server hostname** → `DATABRICKS_HOST`
   - **HTTP path** → `DATABRICKS_HTTP_PATH`
3. Open **Settings → User → Developer → Access tokens → Generate new token** and copy the PAT → `DATABRICKS_TOKEN`.

### 2. Configure Local Python & dbt Environment
Requires Python **3.12+** (tested on Python 3.12 and 3.14 with `dbt-core 1.12.8` and `dbt-databricks 1.13.2`):

```powershell
git clone https://github.com/nimrodm99/israel-housing-dbt-databricks.git
cd israel-housing-dbt-databricks

python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

Copy-Item .env.example .env
Copy-Item profiles.example.yml profiles.yml
# Edit .env and fill in DATABRICKS_HOST, DATABRICKS_HTTP_PATH, and DATABRICKS_TOKEN
```

### 3. Verify Connectivity, Ingest Bronze, Build Warehouse & Deploy Dashboards

```powershell
# 1. Install dbt packages & verify live Databricks SQL Warehouse connection
python scripts/run_dbt.py deps
python scripts/run_dbt.py debug

# 2. Download snapshots from over.org.il, stage .csv.gz to UC Volume & load Bronze Delta tables (idempotent)
python scripts/ingest_bronze.py --dataset all

# 3. Verify Bronze source freshness (checks _ingested_at)
python scripts/run_dbt.py source freshness

# 4. Run full dbt build (Seeds + Silver + SCD2 Snapshot + Gold Star Schema + Marts + 90 Tests)
python scripts/run_dbt.py build

# 5. Generate dbt documentation & lineage catalog
python scripts/run_dbt.py docs generate

# 6. Export Gold Marts to docs/dashboard/ and publish live Databricks AI/BI Dashboard
python scripts/build_dashboards.py
```

---

## Key Architectural Decisions & Known Limitations

- **Free Edition Compute & Fair-Usage Quotas:** Databricks Free Edition provides a single `2X-Small` Serverless SQL Warehouse under daily fair-usage limits. Materializing `int_property_transactions_cleansed` as a Delta table and `fct_property_transactions` incrementally via `MERGE` ensures the entire 90-test `dbt build` completes in ~2 minutes.
- **Unity Catalog Namespace:** Free Edition accounts do not grant metastore-level `CREATE CATALOG` privileges; all schemas, tables, and staging volumes are provisioned cleanly inside the default `workspace` catalog (`workspace.israel_housing_dev`).
- **Calendar-Exact YoY Joins vs. `LAG(12)`:** Sparse locality-months can omit rows when zero sales occur, causing window offsets like `LAG(median_price, 12)` to compare misaligned calendar months. All YoY marts use explicit calendar self-joins (`add_months(year_month, -12)` and `deal_year - 1`).
- **Known Source Coverage Gaps:** As documented in `over.org.il`'s public audit log, historic unmapped cadastral blocks lacking GIS parcel polygons (such as specific blocks in central Jerusalem) were absent from early scans prior to upstream portal restrictions, and `2026` reflects transactions up to the archive snapshot cutoff.
