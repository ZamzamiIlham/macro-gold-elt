# End-to-End Macroeconomic ELT Pipeline: Gold, DXY & JISDOR Analytics

An automated, containerized **ELT (Extract, Load, Transform)** data engineering pipeline that integrates global macroeconomic indicators (**Global Gold Spot Prices** and **US Dollar Index / DXY**) with Indonesia's daily reference exchange rate (**Bank Indonesia JISDOR USD/IDR**).

Designed with a **Medallion Architecture** and **Star Schema** data warehouse, this project eliminates look-ahead bias across international time zones, handles asynchronous market holidays cleanly, and classifies daily macroeconomic conditions into actionable market regimes using dynamic rolling Z-scores for BI visualization in **Metabase**.

---

## 🎯 Project Objectives & Business Value

1. **Resilient Multi-Source Ingestion:** Eliminates manual collection of heterogeneous financial datasets from Yahoo Finance (`GC=F`, `DX-Y.NYB`) and Bank Indonesia (`JISDOR`) using HTTP sessions with exponential backoff retries, granular error handling, and fault-tolerant orchestration (`trigger_rule="all_done"`).
2. **Zero Look-Ahead Bias & Holiday Alignment:** Aligns Bank Indonesia's afternoon JISDOR fixing ($H$) with the latest settled US market close ($< H$) via `LEFT JOIN LATERAL`, preventing future data leakage and recalculating daily returns post-alignment so US market holidays accurately reflect `0.0000%` movement.
3. **Adaptive Macroeconomic Regime Classification:** Translates daily price fluctuations into 5 deterministic market regimes by combining medium-term trend positioning (`pct_above_ma180`) with volatility-adjusted **Rolling 30-Day Z-Scores** (`Z-Score > 1.0`).
4. **Analytics-Ready Data Mart:** Delivers pre-aggregated metrics including theoretical domestic gold valuation (`IDR/gram`), stationary daily-return rolling 30-day correlations (`rolling_30d_corr_gold_idr`, `rolling_30d_corr_dxy_idr`), standardized Z-scores, and regime interpretations ready for instant querying in Metabase.

---

## 🏗️ System Architecture & Data Flow

```text
┌───────────────────────────┐       ┌───────────────────────────┐
│   Yahoo Finance API       │       │  Bank Indonesia (Web)     │
│  (GC=F Gold & DX-Y.NYB)   │       │     (JISDOR USD/IDR)      │
└─────────────┬─────────────┘       └─────────────┬─────────────┘
              │                                   │
              └─────────────────┬─────────────────┘
                                │  Orchestrated via Apache Airflow
                                ▼  (Session Retry + Error Handling)
                 ┌─────────────────────────────┐
                 │  SeaweedFS (S3 Object Store)│  ◄── BRONZE LAYER (Raw JSON/XML)
                 └──────────────┬──────────────┘
                                │  Fault-Tolerant Load (all_done)
                                ▼
                 ┌─────────────────────────────┐
                 │   PostgreSQL (staging)      │  ◄── STAGING LAYER
                 └──────────────┬──────────────┘
                                │  dbt seed + dbt run + dbt test
                 ┌──────────────┴──────────────┐
                 ▼                             ▼
  ┌─────────────────────────────┐   ┌─────────────────────────────┐
  │    PostgreSQL (silver)      │   │     PostgreSQL (gold)       │
  │  (Materialized: Views)      │   │  (Materialized: Tables)     │
  │  • silver_gold_prices       │   │  • dim_date                 │
  │  • silver_dxy_index         │   │  • dim_asset (seed)         │
  │  • silver_jisdor_rates      │   │  • dim_market_regime (seed) │
  └─────────────────────────────┘   │  • fact_market_daily        │
                                    │  • mart_gold_macro_analytics│
                                    └──────────────┬──────────────┘
                                                   │
                                                   ▼
                                    ┌─────────────────────────────┐
                                    │   Metabase BI Dashboard     │
                                    └─────────────────────────────┘
```

### Tech Stack
* **Orchestration:** Apache Airflow
* **Data Lake / Object Storage:** SeaweedFS (S3-Compatible Storage)
* **Data Warehouse:** PostgreSQL
* **Data Transformation & Quality Testing:** dbt (`dbt-postgres`, `dbt_utils`)
* **Business Intelligence:** Metabase
* **Containerization:** Docker & Docker Compose
* **Language:** Python 3.11 & SQL

---

## 📊 Data Modeling & Business Logic

### 1. Star Schema Design (`gold` Layer)
* **`fact_market_daily` (Fact Table):** Unified daily time-series across all three assets (`GOLD_USD`, `DXY_INDEX`, `JISDOR_IDR`) containing `close_value`, `daily_pct_change`, and `ma_180_value` (180-trading-day moving average).
* **`dim_date` (Dimension):** Calendar dimension (`year`, `quarter`, `month`, `day_name`, `is_weekend`) spanning the active historical range.
* **`dim_asset` (Seed Dimension):** Reference metadata describing asset tickers, measurement units, and data sources.
* **`dim_market_regime` (Seed Dimension):** Lookup table mapping `regime_id` to human-readable labels and factual explanations of Rupiah impact.
* **`mart_gold_macro_analytics` (Analytics Mart):** Denormalized table at the grain of **one row per JISDOR trading day**, joining $H-1$ global market closes via `LEFT JOIN LATERAL`, recalculating post-forward-fill `pct_change` via `LAG()`, and computing:
  * `gold_local_idr_gram`: Theoretical spot gold price in IDR per gram ($\frac{\text{Gold USD/oz} \times \text{JISDOR}}{31.1034768}$).
  * `pct_above_ma180`: Percentage deviation of global gold price from its 180-day moving average.
  * `jisdor_z_score` & `dxy_z_score`: Rolling 30-trading-day Z-scores of daily percentage changes to detect statistically significant FX and USD volatility anomalies.
  * `rolling_30d_corr_gold_idr`: 30-trading-day Pearson correlation between global gold daily returns (`gold_usd_pct_change`) and JISDOR daily returns (`jisdor_pct_change`).
  * `rolling_30d_corr_dxy_idr`: 30-trading-day Pearson correlation between US Dollar Index daily returns (`dxy_pct_change`) and JISDOR daily returns (`jisdor_pct_change`).
  * `regime_id`: Dynamic statistical market regime classification.

### 2. Market Regime Classification Rules
The classification combines **medium-term trend positioning** (`pct_above_ma180` relative to `0%`) with **dynamic volatility-adjusted momentum filtering** using a **Rolling 30-Day Z-Score threshold (`> 1.0` standard deviation)** to isolate statistically significant currency/dollar moves from routine daily noise:

| `regime_id` | SQL Condition | Market Dynamics & Rupiah Impact |
| :--- | :--- | :--- |
| **`SAFE_HAVEN_RALLY`** | `pct_above_ma180 > 0` AND `jisdor_z_score > 1.0` | Global gold is in an uptrend above MA-180 while Rupiah weakens significantly (`Z-Score > 1.0`), amplifying domestic gold valuation through both global and FX channels. |
| **`GLOBAL_BULL_STABLE_FX`** | `pct_above_ma180 > 0` AND `ABS(jisdor_z_score) <= 1.0` | Global gold trends above MA-180 while daily JISDOR fluctuations remain within normal volatility bounds (`±1.0 SD`), isolating global commodity strength as the primary driver. |
| **`FX_DRIVEN_INFLATION`** | `pct_above_ma180 <= 0` AND `jisdor_z_score > 1.0` | Global gold trades at or below MA-180, yet statistically significant Rupiah depreciation (`Z-Score > 1.0`) cushions or elevates domestic IDR asset valuations. |
| **`DXY_PRESSURE_BEARISH`** | `pct_above_ma180 < 0` AND `dxy_z_score > 1.0` AND `ABS(jisdor_z_score) <= 1.0` | Significant US Dollar Index strengthening (`Z-Score > 1.0`) coincides with global gold trading below MA-180 while Rupiah remains within normal daily bounds (`±1.0 SD`), reflecting external USD pressure. |
| **`NEUTRAL_CONSOLIDATION`** | `ELSE` | Daily JISDOR and DXY fluctuations remain within normal 30-day volatility ranges (`±1.0 SD`), or market movements fall outside the four primary directional scenarios. |

---

## 🔄 Changelog & Key Engineering Improvements

1. **Dynamic Rolling Z-Score Regime Detection (Replacing Static `0.15%` Cutoff):**
   * Replaced the hardcoded `0.15%` daily return threshold with **30-trading-day rolling Z-scores (`> 1.0 SD`)** for both JISDOR and DXY (`jisdor_z_score`, `dxy_z_score`). This adapts automatically to changing market volatility regimes and prevents over-triggering during turbulent periods.
2. **Stationary Daily-Return Correlations (Avoiding Spurious Correlation):**
   * Upgraded correlation modeling from raw price levels to **daily percentage returns (`pct_change`)** and expanded coverage to track both **Gold vs. JISDOR (`rolling_30d_corr_gold_idr`)** and **DXY vs. JISDOR (`rolling_30d_corr_dxy_idr`)**.
3. **Holiday-Accurate Return Recalculation in Mart:**
   * Recomputed `LAG()` daily percentage changes *after* `LEFT JOIN LATERAL` alignment so that forward-filled US market holidays accurately record `0.0000%` daily change rather than duplicating prior trading day returns.
4. **Resilient API Extraction & Fault-Tolerant Orchestration:**
   * Added dedicated HTTP `Session` adapters with exponential backoff retries (`status_forcelist=[429, 500, 502, 503, 504]`) and granular `try...except` error logging (`fetch_json_with_handling` & `fetch_xml_with_handling`) across both Yahoo Finance and Bank Indonesia endpoints.
   * Configured `trigger_rule="all_done"` on downstream PostgreSQL loading so partial upstream API outages do not block available market data from flowing into the warehouse.

---

## 📁 Repository Structure

```text
macro-gold-elt/
├── dags/
│   ├── dag_ingestion_gold_macro.py   # Orchestrates resilient extraction & loading
│   └── dag_dbt_transform.py          # Runs dbt deps, seed, run, and test
├── dbt_project/
│   ├── models/
│   │   ├── silver/                   # Standardized views (gold, dxy, jisdor)
│   │   └── gold/                     # Star schema tables & mart_gold_macro_analytics
│   ├── seeds/
│   │   ├── dim_asset.csv             # Static asset metadata
│   │   └── dim_market_regime.csv     # Macroeconomic regime dictionary
│   ├── dbt_project.yml
│   ├── packages.yml
│   └── profiles.yml
├── scripts/
│   ├── extract_bronze.py             # Session-backed extraction with retry & error logging
│   └── load_postgres.py              # Bronze-to-Staging PostgreSQL loader
├── docker-compose.yml                # Multi-service infrastructure definition
├── Dockerfile                        # Custom Airflow image with dbt-postgres
└── README.md
```

---

## 🚀 Getting Started

### Prerequisites
* Docker & Docker Compose installed
* Minimum 4 GB RAM allocated to Docker

### 1. Clone & Start Services
```bash
git clone https://github.com/ZamzamiIlham/macro-gold-elt.git
cd macro-gold-elt
docker compose up -d --build
```

### 2. Access Web Interfaces
* **Apache Airflow:** `http://localhost:8080`
* **Metabase BI:** `http://localhost:3000`
* **SeaweedFS S3 Console:** `http://localhost:8888`

### 3. Trigger the Pipeline
1. Open the Airflow UI and unpause both `ingestion_gold_macro` and `dbt_transform`.
2. Trigger `ingestion_gold_macro` to extract raw data into SeaweedFS and load it into PostgreSQL `staging`.
3. Trigger `dbt_transform` to execute `dbt seed`, build `silver` views and `gold` tables (`dbt run`), and validate schema/data integrity (`dbt test`).

---

## ⚠️ Limitations & Future Improvements

* **Theoretical Spot Valuation:** `gold_local_idr_gram` represents raw global spot conversion (`USD/oz` to `IDR/gram`) and excludes domestic retail spreads, minting premiums, or taxes (e.g., Antam retail pricing).
* **Future Enhancements:** Integrate domestic retail gold prices (Antam/Pegadaian), central bank policy rates (BI-Rate & Fed Funds Rate), and automated Airflow alerting (Slack/Telegram) on pipeline failures or regime shifts.