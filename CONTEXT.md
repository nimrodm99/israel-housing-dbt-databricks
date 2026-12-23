# CONTEXT.md — israel-housing-dbt-databricks

## 1. מטרת הפרויקט
פרויקט פורטפוליו של Senior Data Engineer: מחסן נתונים אנליטי (Batch Data Warehouse) של עסקאות נדל"ן היסטוריות בישראל על גבי **Databricks Free Edition** (Unity Catalog + Delta Lake) ו-**dbt Core** (`dbt-databricks`).
מקור הנתונים הוא המאגר הפתוח של עו"ד גיא זומר ("גרסאות לעם" — `over.org.il`), המבוסס על דיווחי עסקאות המקרקעין ההיסטוריים לפני חסימת ההורדה השיטתית באתר רשות המסים.

## 2. ארכיטקטורה ומבנה קבצים
ארכיטקטורת Medallion + Star Schema:
- **Bronze** (`scripts/ingest_bronze.py` + Unity Catalog Volume): טעינה אידמפוטנטית (מבוססת `SHA-256`) של שני מאגרי המקור משלימים מ-`over.org.il` לטבלאות Delta בלתי-משתנות:
  1. `bronze_taxes_transactions` (`taxes_nadlan_full`, כ-3.22M שורות, 1998–2026) — שדרת העסקאות ההיסטורית המלאה עם `portion`.
  2. `bronze_property_transactions` (`nadlan_gov_full`, כ-1.33M שורות) — שכבת העשרה לשכונה, רחוב, קומה ו-`hok_hamecher`.
- **Silver** (`models/staging/`, `models/intermediate/`): תרגום שמות שדות לאנגלית, המרת טיפוסים (`DD/MM/YYYY` ו-`YYYY-MM-DD`), נרמול שמות יישובים ושכונות בעברית, העשרת שכונה לפי גוש/חלקה והתאמת עסקה, דה-דופליקציה, חישוב `price_per_sqm` וסינון/סימון חריגים (`portion < 1`, העברות חלקיות וכו').
- **Gold Core** (`models/marts/core/`, `snapshots/`): מודל ממדי (Star Schema) הכולל `fct_property_transactions` (מודל `incremental` עם `merge`), `dim_city`, `dim_date`, `dim_property`, ו-dbt Snapshot (`SCD2`).
- **Gold Analytics / Marts** (`models/marts/analytics/`, `sql/`): טבלאות אנליטיות לדשבורד (`mart_city_monthly_prices`, `mart_neighborhood_prices`, `mart_rooms_price_trends`, ושינוי שנתי YoY).
- **תיעוד וראיונות** (`README.md`, `docs/interview-notes.md`): README טכני מלא באנגלית וסיכום החלטות לראיונות בעברית.

## 3. הגדרות סביבה וכללים
- **עלות אפס קשיחה**: שימוש אך ורק ב-Databricks Free Edition (Serverless SQL Warehouse יחיד בגודל `2X-Small`).
- **חיסכון במכסה יומית**: ריצות dbt ממוקדות (`--select`) במהלך פיתוח, והימנעות מ-`dbt build` מלא על כל שינוי קטן.
- **אבטחת מידע**: קובצי `.env` ו-`profiles.yml` לעולם אינם נשמרים בגיט. רק `.env.example` ו-`profiles.example.yml`.
- **אמינות נתונים**: נתונים אמיתיים בלבד מתוך המאגר הפתוח ב-`over.org.il` (ללא המצאת עסקאות וללא ניסיון לעקוף חסימות באתרים ממשלתיים).

## 4. הרצה ובדיקות
- בדיקת חיבור: `dbt debug`
- התקנת חבילות: `dbt deps`
- בנייה ובדיקות איכות: `dbt build` (או ממוקד: `dbt build --select <model_name>`)
- יצירת תיעוד ו-Lineage: `dbt docs generate && dbt docs serve`
- בדיקות CI (ללא חיבור ל-Warehouse): `dbt parse` ו-SQLFluff lint
