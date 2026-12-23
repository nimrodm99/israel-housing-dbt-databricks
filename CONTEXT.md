# CONTEXT.md — israel-housing-dbt-databricks

## 1. מטרת הפרויקט
פרויקט פורטפוליו מוכן להצגה של Senior Data Engineer: מחסן נתונים אנליטי (Batch Data Warehouse) של עסקאות נדל"ן היסטוריות בישראל (1998–2026) על גבי **Databricks Free Edition** (Unity Catalog + Delta Lake) ו-**dbt Core** (`dbt-databricks`), בעלות אפס.
מקור הנתונים הוא הארכיון הפתוח של עו"ד גיא זומר ("גרסאות לעם" — `over.org.il`), המבוסס על דיווחי עסקאות המקרקעין של רשות המסים.

## 2. ארכיטקטורה ומבנה קבצים
ארכיטקטורת Medallion + Kimball Star Schema + Dual Serving Layer:
- **Bronze** (`scripts/ingest_bronze.py` + Unity Catalog Volume `raw_landing`): טעינה אידמפוטנטית מבוססת `SHA-256` של שתי טבלאות Delta בלתי-משתנות (`STRING`):
  1. `bronze_taxes_transactions` (`3,217,592` שורות, 1998–2026) — שדרת העסקאות ההיסטורית המלאה עם `portion`.
  2. `bronze_property_transactions` (`1,328,907` שורות) — שכבת העשרה לשכונה, רחוב, קומה ו-`hok_hamecher`.
- **Silver** (`models/staging/`, `models/intermediate/`, `macros/`, `seeds/`): נרמול טקסט עברי ופרסור קומות, העשרה `1:1` ללא כפילויות (`int_parcel_neighborhood_lookup` שהעשיר 1.1M דירות בשם שכונה + `int_nadlan_gov_deal_enrichment`), וטבלת `int_property_transactions_cleansed` המסמנת חריגים ב-`outlier_reason` ו-`is_clean_residential_deal`.
- **Gold Core** (`models/marts/core/`, `snapshots/`): מודל כוכב עם `fct_property_transactions` (`1,767,769` עסקאות מגורים נקיות, `incremental` עם `merge`), `dim_city` (`970` יישובים), `dim_date` (`1998–2027`), `dim_property` (`134` פרופילים), ו-`snap_city_districts` (`SCD Type 2`).
- **Gold Analytics Marts & Dashboards** (`models/marts/analytics/`, `sql/`, `scripts/build_dashboards.py`, `docs/dashboard/`):
  - טבלאות `mart_city_monthly_prices`, `mart_neighborhood_prices` (`1,108` שכונות), ו-`mart_rooms_price_trends`.
  - דשבורד חי ב-Databricks AI/BI (`sql/israel_housing_dashboard.lvdash.json`) + דשבורד Web אינטראקטיבי ללא Login לפורטפוליו (`docs/dashboard/index.html`).
- **בדיקות, CI והכנה לראיון** (`tests/`, `.github/workflows/ci.yml`, `docs/interview-notes.md`, `docs/code-walkthrough-interview-guide.pdf`): 88 בדיקות Data + 2 בדיקות dbt Unit + 8 בדיקות Pytest + SQLFluff ב-CI.

## 3. הגדרות סביבה וכללים
- **עלות אפס קשיחה**: Databricks Free Edition (`2X-Small` Serverless SQL Warehouse).
- **אבטחת מידע ופרטיות**: `.env`, `profiles.yml`, `.user.yml` ו-`data/raw/` חסומים ב-`.gitignore` ולעולם אינם נשמרים בגיט.

## 4. הרצה ובדיקות
- בדיקת חיבור: `python scripts/run_dbt.py debug`
- טעינת Bronze אידמפוטנטית: `python scripts/ingest_bronze.py --dataset all`
- בדיקת רעננות מקור: `python scripts/run_dbt.py source freshness`
- בנייה מלאה ובדיקות (90 בדיקות): `python scripts/run_dbt.py build`
- תיעוד ו-Lineage: `python scripts/run_dbt.py docs generate`
- עדכון ופרסום שני הדשבורדים: `python scripts/build_dashboards.py`
- בדיקות יחידה ו-Lint מקומיות (כמו ב-CI): `pytest scripts/tests/ -v` ו-`sqlfluff lint models/`
