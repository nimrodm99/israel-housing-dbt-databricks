# Development Sample Notice (`EXAMPLE ONLY`)

The files in this folder contain the first **100 real records** extracted verbatim from Adv. Guy Zomer's **"Girsaot La'Am" (`over.org.il`)** snapshots:
- `sample_taxes_nadlan_100_EXAMPLE_ONLY.csv` (`taxes_nadlan_full`, 14 columns)
- `sample_nadlan_gov_100_EXAMPLE_ONLY.csv` (`nadlan_gov_full`, 39 columns)

- **Purpose:** Schema reference, local fixture inspection, and documentation examples ONLY.
- **Production / Warehouse Data:** The Databricks Bronze Delta tables (`bronze_taxes_transactions` with ~3.22M rows and `bronze_property_transactions` with ~1.33M rows) are loaded from the **full snapshots** staged in Unity Catalog Volumes — never from these 100-row samples.
