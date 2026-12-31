# Insurance Claims Medallion Lakehouse (Databricks | Unity Catalog | Delta Lake)

An end-to-end **Data Engineering Medallion Architecture** project built on **Databricks Free Edition** using **PySpark, Databricks SQL, Delta Lake, and Unity Catalog**.

The pipeline ingests multi-table messy insurance data (`customers`, `policies`, `claims`), enforces strict data quality and referential integrity with **quarantine routing**, produces **fan-out-safe business KPIs** (Loss Ratio, Rejection Rate, MoM Growth, Fraud Risk Tiers), and validates zero silent data loss through **reconciliation & fail-fast DQ audit checks**.

---

## Architecture

```mermaid
flowchart LR
    A["Raw CSVs (4,620 rows)<br/>customers | policies | claims<br/>UC Volume: raw.landing_files"] --> B["Bronze Layer<br/>insurance_lakehouse.bronze<br/>Raw strings + audit metadata"]
    B --> C["Silver Layer<br/>insurance_lakehouse.silver<br/>Dedup, ANSI-safe cast, standardize,<br/>soft DQ flags & enrichment"]
    B --> Q["Quarantine Tables<br/>policies_quarantine (103)<br/>claims_quarantine (375)"]
    C --> D["Gold Layer<br/>insurance_lakehouse.gold<br/>KPIs, MoM trends, Geo summary,<br/>Fraud Review & DQ Audit"]
```

### Unity Catalog Layout
* **Catalog:** `insurance_lakehouse`
* **Schemas:** `raw` (Volume: `landing_files`) → `bronze` → `silver` → `gold`

![Catalog Structure](docs/01_catalog_structure.png)

---

## Tech Stack
* **Platform:** Databricks Free Edition (Serverless Compute)
* **Governance:** Unity Catalog (3-level namespace + Volumes)
* **Storage:** Delta Lake (Managed Tables)
* **Processing:** PySpark & Databricks SQL
* **Data Quality:** `row_number()` deduplication, ANSI-safe `try_cast` / `try_to_date`, soft DQ flags, quarantine routing, reconciliation, and fail-fast audit gate

---

## Pipeline Layers & Key Engineering Decisions

### 1. Bronze Layer (`notebooks/ingest_bronze.ipynb`)
* Reads all 3 CSVs as **`STRING`** (`inferSchema = false`) so malformed values never break ingestion.
* Captures audit lineage with `_ingestion_ts` and **`_metadata.file_path`** (modern UC-safe replacement for deprecated `input_file_name()`).
* Raw row counts loaded: `customers` **825** | `policies` **1,235** | `claims` **2,560** (**4,620 total**).

### 2. Silver Layer (`notebooks/clean_silver.ipynb`)
* **Deduplication:** `row_number()` partitioned by primary key, ordered by `_ingestion_ts DESC`.
* **ANSI-Safe Parsing:** Uses `try_cast` and `try_to_date` so serverless ANSI mode handles bad values safely.
* **Soft DQ Flags vs. Hard Quarantine:**
  * `silver.customers` (**800** unique rows): Retains valid policyholders while flagging invalid emails, invalid phone numbers, and missing DOBs for CRM remediation.
  * `silver.policies` (**1,097** valid | **103** quarantined): Rejects negative/zero premiums, invalid date ranges (`end_date < start_date`), and orphan `customer_id`.
  * `silver.claims` (**2,125** valid | **375** quarantined): Rejects invalid/null claim amounts, orphan/invalid `policy_id`, and claims filed after policy expiry. Adds derived fields: `settlement_days`, `claim_to_sum_ratio`, and `is_exceeds_sum_insured`.

![Quarantine Reject Reasons](docs/02_quarantine_reasons.png)

#### Reconciliation Summary (Zero Silent Data Loss)
| Entity | Bronze Total | Duplicates Removed | Unique PK | Silver Valid | Quarantined | Unexplained Diff |
|---|---:|---:|---:|---:|---:|---:|
| `customers` | 825 | 25 | 800 | 800 | 0 | **0** |
| `policies` | 1,235 | 35 | 1,200 | 1,097 | 103 | **0** |
| `claims` | 2,560 | 60 | 2,500 | 2,125 | 375 | **0** |

### 3. Gold Layer (`notebooks/Final_gold.ipynb`)
All multi-table aggregations are **fan-out safe** (aggregating `policies` and `claims` in separate CTEs before joining to avoid double-counting premiums).

* **`gold.policy_type_performance`** — Policies, premiums, claims, approved payouts, Loss Ratio %, Rejection Rate %, average settlement days, suspected fraud count.
* **`gold.monthly_claims_trend`** — Monthly claims volume & payout with **MoM growth %** via `LAG()`.
* **`gold.state_city_risk_summary`** — Geographic portfolio performance and approval rate %.
* **`gold.high_risk_fraud_review`** — Prioritized fraud investigation table tiered into `Critical`, `High`, and `Medium` risk.

#### `gold.policy_type_performance` Output
| policy_type | total_policies | active_policies | total_premium | total_sum_insured | total_claims | total_claimed_amount | total_approved_amount | loss_ratio_pct | rejection_rate_pct | avg_settlement_days | suspected_fraud_claims |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Life | 204 | 111 | 11,067,525.56 | 922,500,000.00 | 404 | 488,622,369.76 | 131,595,140.62 | 1189.02 | 21.29 | 25.8 | 25 |
| Health | 210 | 104 | 5,388,676.29 | 170,100,000.00 | 400 | 80,113,981.58 | 22,357,366.02 | 414.90 | 18.75 | 21.7 | 14 |
| Home | 237 | 120 | 4,414,678.10 | 715,000,000.00 | 489 | 375,066,127.47 | 126,761,098.98 | 2871.36 | 21.27 | 24.7 | 26 |
| Motor | 226 | 109 | 3,674,197.06 | 151,950,000.00 | 421 | 66,515,233.56 | 19,608,478.77 | 533.68 | 22.09 | 25.0 | 21 |
| Travel | 220 | 114 | 1,148,173.24 | 59,550,000.00 | 411 | 32,238,379.59 | 7,255,136.09 | 631.89 | 21.65 | 23.7 | 34 |

> **Note on synthetic metrics:** Loss ratios exceed 100% (real-world healthy insurance portfolios are typically ~60%–85%) because the synthetic dataset intentionally simulates high claim frequency and high-severity fraud scenarios.

![Gold KPI Output](docs/03_gold_kpis.png)

### 4. Data Quality Audit & Fail-Fast Gate (`notebooks/final.ipynb`)
* Logs **8 automated SQL assertions** (PK uniqueness, null/negative checks, date-range checks, referential integrity) into `gold.dq_audit_results`.
* Fails the pipeline with a Python exception if any check reports `FAIL`.
* Latest run: **8 / 8 `PASS`** (`failed_count = 0`).

![DQ Audit Results](docs/04_dq_audit_pass.png)

---

## Repository Structure

```text
insurance-claims-medallion-lakehouse/
├── README.md
├── .gitignore
├── data_generator/
│   └── generate_insurance_data.py    # Generates synthetic messy CSV datasets
├── docs/
│   ├── 01_catalog_structure.png
│   ├── 02_quarantine_reasons.png
│   ├── 03_gold_kpis.png
│   └── 04_dq_audit_pass.png
└── notebooks/
    ├── ingest_bronze.ipynb
    ├── clean_silver.ipynb
    ├── Final_gold.ipynb
    └── final.ipynb
```

---

## How to Reproduce
1. Run `python data_generator/generate_insurance_data.py` to generate `customers.csv`, `policies.csv`, and `claims.csv`.
2. In Databricks, create catalog `insurance_lakehouse`, schemas `raw`, `bronze`, `silver`, `gold`, and volume `raw.landing_files`.
3. Upload the 3 CSVs to `/Volumes/insurance_lakehouse/raw/landing_files`.
4. Run notebooks in order: `ingest_bronze.ipynb` → `clean_silver.ipynb` → `Final_gold.ipynb` → `final.ipynb`.

---

## Next Enhancements (Roadmap)
* Incremental ingestion using Databricks Auto Loader (`cloudFiles`) and SCD Type 2 for `silver.customers` / `silver.policies`
* Orchestrate end-to-end DAG using Databricks Workflows / Lakeflow Jobs
* Add Power BI / Databricks AI/BI Dashboard on top of `insurance_lakehouse.gold`
* Add CI/CD notebook checks via GitHub Actions + Databricks Asset Bundles
