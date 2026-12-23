# Israel Housing Transactions Data Warehouse (`dbt` + `Databricks`)

An end-to-end **batch** analytical data warehouse of historical Israeli real estate transactions built on **Databricks Free Edition** (Serverless SQL Warehouse, Unity Catalog, Delta Lake) and **dbt Core** (`dbt-databricks`).

> **Project Status:** Phase 0 (Repository skeleton & architecture specification). Ingestion pipeline, dbt models, tests, and Databricks SQL dashboard are scheduled for subsequent phases.

---

## Business Problem & Analytical Scope

Buying or analyzing residential real estate in Israel requires answering concrete longitudinal questions across cities, neighborhoods, and apartment sizes:
- How have **median transaction prices** and **median price per square meter (NIS/sqm)** evolved month-over-month and year-over-year (YoY) by city and neighborhood?
- How does **transaction volume** shift across market cycles and room-count segments (e.g., 3-room vs. 4-room vs. 5-room apartments, new developer sales vs. second-hand)?
- How do we separate genuine arms-length residential sales from **non-market records** (partial-ownership transfers, family transfers, commercial parcels, or data-entry typos) without silently deleting raw source history?

This project implements a reproducible **Medallion + Dimensional (Star Schema)** batch warehouse to answer those questions cleanly, with strict data contracts, automated dbt tests, and zero cloud spend.

---

## Architecture

This is a **classic batch data warehouse** (no artificial streaming components). Because **Databricks Free Edition** restricts outbound internet egress from serverless compute to a narrow developer allowlist, raw files are downloaded locally from the public archive, staged into a **Unity Catalog Volume**, and loaded idempotently into an immutable **Bronze** Delta table before **dbt** transforms them through **Silver**, **Gold (Star Schema)**, and **Analytics Marts**.

```mermaid
flowchart LR
    subgraph Source["Public Open Archive (External)"]
        OVER["Adv. Guy Zomer — Girsaot La'Am<br/>(over.org.il / Cloudflare R2 CSVs)"]
    end

    subgraph Local["Local Developer / Runner"]
        ING["Python Ingestion CLI<br/>(Download + Checksum + Upload)"]
        DBT["dbt Core (dbt-databricks)<br/>+ GitHub Actions CI"]
    end

    subgraph Databricks["Databricks Free Edition (Unity Catalog: workspace)"]
        VOL["UC Volume<br/>/Volumes/workspace/.../raw_landing"]
        BRZ["Bronze (2 Immutable Delta Tables)<br/>bronze_taxes_transactions (3.22M rows)<br/>bronze_property_transactions (1.33M rows)"]
        SLV["Silver (dbt Staging & Intermediate)<br/>Parcel->Neighborhood enrichment, Hebrew norm,<br/>deduplication, portion & outlier flagging"]
        GLD["Gold Core (Star Schema + SCD2)<br/>fct_property_transactions (incremental merge)<br/>dim_city, dim_date, dim_property, snapshots"]
        MRT["Analytics Marts<br/>mart_city_monthly_prices<br/>mart_neighborhood_prices<br/>mart_rooms_price_trends"]
        SQL["Databricks SQL Dashboard<br/>(2X-Small Serverless Warehouse)"]
    end

    OVER --> ING
    ING --> VOL
    VOL --> BRZ
    DBT --> SLV
    BRZ --> SLV
    SLV --> GLD
    GLD --> MRT
    MRT --> SQL
```

---

## Data Source & Provenance

### Attribution & Credit
- **Archive Maintainer:** [Adv. Guy Zomer](https://www.z-g.co.il/) via the civic transparency platform **"Girsaot La'Am" (`גרסאות לעם`)** at [https://www.over.org.il](https://www.over.org.il).
- **Original Underlying Source:** Real estate transaction reports submitted to the **Israel Tax Authority — Land Taxation (`רשות המסים — מיסוי מקרקעין`)**, originally published via `nadlan.taxes.gov.il` and the Government Real Estate portal (`nadlan.gov.il`).
- **License / Terms of Use:** `over.org.il` publishes collected public government datasets openly without usage restrictions or API keys. Full attribution is given here both to **Adv. Guy Zomer (`גרסאות לעם` / `over.org.il`)** for collecting, archiving, and hosting the open snapshots, and to the **Israel Tax Authority** as the original statutory reporting authority.

### Why Not Pull Directly from the Israel Tax Authority or `data.gov.il`?
1. **Not on `data.gov.il`:** Transaction-level real estate records are not published as an open dataset on Israel's central open-data portal (`data.gov.il`).
2. **Systematic Download Blocked at the Source:** The Israel Tax Authority restricted open bulk access to its transaction portals (`nadlan.taxes.gov.il` / `nadlan.gov.il`), enforcing per-query result caps, authentication/identification gates, and anti-scraping controls.
3. **Ethical & Engineering Boundary:** This project **never** scrapes government portals or attempts to bypass access controls. Instead, it consumes the static public CSV snapshots preserved by `over.org.il`.

### Dual-Snapshot Hybrid Architecture (`over.org.il`)
Exploratory Data Analysis (EDA) during Phase 1 revealed a classic real-world data engineering trade-off between the two open snapshots hosted on `over.org.il`:
1. **`taxes_nadlan_full` (`bronze_taxes_transactions`, ~3.22M rows across 51 settlement CSVs, 1998–Sept 2026):** Provides **near-complete (~90%–98%) national market coverage across every full year from 1998 to 2025** plus explicit sold ownership share (`portion` and `declared_amount`), but lacks neighborhood, street address, floor, and Sale Law (`hok_hamecher`) attributes.
2. **`nadlan_gov_full` (`bronze_property_transactions`, ~1.33M raw rows / ~640K unique deals, updated Dec 2026):** Contains rich property-level attributes (**neighborhood (`neighborhood_name`)**, **street address (`address`)**, **floor (`floor`)**, **Sale Law / new-build indicator (`hok_hamecher`)**, and coordinates), but contains ~52% overlapping scrape duplicates and recency-skewed partial coverage (~15% in 1998–2020 vs. ~54% in 2025).

**Our Solution:** Both snapshots are ingested idempotently into **Bronze**. In **Silver**, `taxes_nadlan_full` serves as the authoritative historical transaction spine (accurate volume trends & `portion` filtering), while `nadlan_gov_full` enriches transactions at two levels:
- **Parcel-level spatial bridge (`settlement_code + gush + chelka -> neighborhood_name`):** Assigns verified neighborhoods even to older historical transactions on the same cadastral parcel.
- **Deal-level enrichment:** Attaches street address, parsed floor number, and `hok_hamecher` where matching records exist, and unions any post-cutoff late-2026 transactions present only in `nadlan_gov_full`.

### Implications of a Historical Snapshot on Freshness
Because the upstream Tax Authority portal no longer exposes an open live feed, this warehouse models a **historical batch snapshot** rather than a real-time feed:
- **Source Freshness Checks:** `dbt source freshness` is configured against `_ingested_at` (pipeline load timestamp in Bronze) rather than expecting `MAX(deal_date)` to equal `CURRENT_DATE()`.
- **Point-in-Time Analytical Cutoff:** YoY and monthly trend marts explicitly account for incomplete trailing months near the snapshot cutoff date to avoid artificial end-of-series volume drops.

---

## Repository Structure

```text
israel-housing-dbt-databricks/
├── .github/workflows/       # CI pipeline (dbt parse/compile, unit tests, SQLFluff)
├── docs/                    # Architecture & Hebrew interview notes (docs/interview-notes.md)
├── macros/                  # Reusable Jinja/SQL macros (Hebrew normalization, price_per_sqm)
├── models/
│   ├── staging/             # Silver layer 1: 1:1 source views, English names, type casting
│   ├── intermediate/        # Silver layer 2: deduplication, outlier flagging, enrichment
│   └── marts/               # Gold layer: Star schema (fct_*, dim_*) & analytics marts (mart_*)
├── scripts/                 # Local download & Unity Catalog Volume -> Bronze ingestion scripts
├── seeds/                   # Small reference tables (e.g., settlement-to-district mapping)
├── snapshots/               # SCD Type 2 dbt snapshots
├── sql/                     # Saved Databricks SQL queries powering the analytical dashboard
├── tests/                   # Singular data quality tests & dbt unit tests
├── .env.example             # Required environment variable names (no secrets)
├── .sqlfluff                # SQLFluff linter configuration (Databricks dialect + dbt templater)
├── dbt_project.yml          # dbt project configuration
├── packages.yml             # dbt package dependencies
└── profiles.example.yml     # Template dbt profile reading credentials via env_var()
```

---

## Quickstart: Running from Scratch (Zero Cost)

### 1. Provision Databricks Free Edition
1. Sign up for **[Databricks Free Edition](https://www.databricks.com/learn/free-edition)** (no credit card required).
2. Confirm your pre-provisioned **Serverless Starter Warehouse** (`2X-Small`) under **SQL Warehouses** and copy:
   - **Server hostname** (`DATABRICKS_HOST`)
   - **HTTP path** (`DATABRICKS_HTTP_PATH`)
3. Generate a Personal Access Token (PAT) under **Settings → Developer → Access tokens** (`DATABRICKS_TOKEN`).
4. In **Catalog Explorer**, confirm the default `workspace` Unity Catalog exists. Our setup script will create the schema (`workspace.israel_housing_dev`) and staging Volume (`raw_landing`) inside `workspace`.

### 2. Local Environment Setup
Use Python **3.12+** (verified locally on **Python 3.14.7** with `dbt-core 1.12.8` and `dbt-databricks 1.13.2`):

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

Copy-Item .env.example .env
Copy-Item profiles.example.yml profiles.yml
# Fill in DATABRICKS_HOST, DATABRICKS_HTTP_PATH, and DATABRICKS_TOKEN in .env
```

### 3. Verify Connection & Build
```powershell
dbt deps
dbt debug --profiles-dir .
# After Bronze ingestion (Phase 1):
dbt build --profiles-dir .
dbt docs generate --profiles-dir .
```

---

## Architectural Decisions, Trade-offs & Known Limitations

| Topic | Decision / Trade-off | Rationale |
| :--- | :--- | :--- |
| **Compute & Cost** | Databricks Free Edition (`2X-Small` Serverless SQL Warehouse) | Zero-cost portfolio reproducibility; requires targeted `dbt build --select` runs during development to respect daily fair-usage quotas. |
| **Ingestion Pattern** | External Python download → Unity Catalog Volume → Bronze Delta | Free Edition blocks arbitrary outbound internet egress from workspace compute; staging via UC Volumes avoids deprecated root DBFS. |
| **Unity Catalog Namespace** | Schemas inside the default `workspace` catalog | Free Edition accounts do not grant metastore-admin `CREATE CATALOG` privileges; `workspace.<schema>.<object>` gives full UC 3-level namespace support. |
| **Outlier Handling** | Flag & filter between Silver and Gold rather than deleting in Bronze | Real Tax Authority data contains partial-share sales (`portion < 1`), family transfers, and typos (e.g., 150K NIS in central Tel Aviv). Bronze stays immutable; Silver documents every rule. |
| **Source Coverage Gaps** | Documented cadastral block gaps (e.g., unmapped historic blocks in central Jerusalem) | `over.org.il`'s audit log (`deals/log`) documents blocks lacking parcel GIS polygons that were omitted in early scans. |

---

## Lineage & Dashboard Previews

- **dbt Lineage Graph (`Bronze → Silver → Gold → Marts`):** *[Planned — will be added upon completion of dbt models & `dbt docs generate`]*
- **Databricks SQL Dashboard:** *[Planned — will be added upon completion of Gold analytics marts]*
