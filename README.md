# End-to-End Macroeconomic ELT Pipeline: Gold, DXY & JISDOR Analytics

An automated, containerized **ELT (Extract, Load, Transform)** data engineering pipeline that integrates global macroeconomic indicators (**Global Gold Spot Prices** and **US Dollar Index / DXY**) with Indonesia's daily reference exchange rate (**Bank Indonesia JISDOR USD/IDR**).

Designed with a **Medallion Architecture** and **Star Schema** data warehouse, this project eliminates look-ahead bias across international time zones, standardizes market calendars, and classifies daily macroeconomic conditions into actionable market regimes for BI visualization in **Metabase**.

---

## 🎯 Project Objectives & Business Value

1. **Automated Multi-Source Ingestion:** Eliminates manual collection of heterogeneous financial datasets from Yahoo Finance (`GC=F`, `DX-Y.NYB`) and Bank Indonesia (`JISDOR`).
2. **Zero Look-Ahead Bias & Holiday Alignment:** Aligns Bank Indonesia's afternoon JISDOR fixing ($H$) with the latest settled US market close ($< H$) using lateral forward-filling, preventing future data leakage and handling asynchronous US/Indonesian market holidays seamlessly.
3. **Macroeconomic Regime Classification:** Translates raw daily price fluctuations into 5 deterministic market regimes by combining medium-term trend positioning (`pct_above_ma180`) with daily currency/dollar momentum thresholds (`> 0.15%`).
4. **Analytics-Ready Data Mart:** Delivers pre-aggregated metrics including theoretical domestic gold valuation (`IDR/gram`), rolling 30-day correlation (`rolling_30d_corr`), and regime interpretations ready for instant querying in Metabase.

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
                                ▼  (Python Extraction)
                 ┌─────────────────────────────┐
                 │  SeaweedFS (S3 Object Store)│  ◄── BRONZE LAYER (Raw JSON/CSV)
                 └──────────────┬──────────────┘
                                │  Load to Warehouse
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
* **`mart_gold_macro_analytics` (Analytics Mart):** Denormalized table at the grain of **one row per JISDOR trading day**, joining $H-1$ global market closes via `LEFT JOIN LATERAL` and computing:
  * `gold_local_idr_gram`: Theoretical spot gold price in IDR per gram ($\frac{\text{Gold USD/oz} \times \text{JISDOR}}{31.1034768}$).
  * `pct_above_ma180`: Percentage deviation of global gold price from its 180-day moving average.
  * `rolling_30d_corr`: 30-trading-day Pearson correlation between global gold (`USD/oz`) and `JISDOR (USD/IDR)`.
  * `regime_id`: Heuristic market regime classification.

### 2. Market Regime Classification Rules
The classification uses a multi-timeframe heuristic combining **medium-term trend positioning** (`pct_above_ma180` relative to `0%`) and **daily FX/DXY momentum filtering** (`0.15%` threshold to filter out routine daily market noise):

| `regime_id` | SQL Condition | Market Dynamics & Rupiah Impact |
| :--- | :--- | :--- |
| **`SAFE_HAVEN_RALLY`** | `pct_above_ma180 > 0` AND `jisdor_pct_change > 0.15` | Global gold is in an uptrend above MA-180 while Rupiah weakens significantly (`> 0.15%`), amplifying domestic gold valuation through both global and FX channels. |
| **`GLOBAL_BULL_STABLE_FX`** | `pct_above_ma180 > 0` AND `ABS(jisdor_pct_change) <= 0.15` | Global gold trends above MA-180 while daily JISDOR fluctuations remain stable (`<= 0.15%`), isolating global commodity strength as the primary driver. |
| **`FX_DRIVEN_INFLATION`** | `pct_above_ma180 <= 0` AND `jisdor_pct_change > 0.15` | Global gold trades at or below MA-180, yet daily Rupiah depreciation (`> 0.15%`) cushions or elevates domestic IDR asset valuations. |
| **`DXY_PRESSURE_BEARISH`** | `pct_above_ma180 < 0` AND `dxy_pct_change > 0.15` | Daily US Dollar Index strengthening (`> 0.15%`) coincides with global gold trading below MA-180, reflecting broad USD strength and external pressure on non-USD currencies. |
| **`NEUTRAL_CONSOLIDATION`** | `ELSE` | Daily JISDOR and DXY fluctuations remain within normal ranges (`<= 0.15%`), or market movements fall outside the four primary directional scenarios. |

---

## 📁 Repository Structure

```text
macro-gold-elt/
├── dags/
│   ├── dag_ingestion_gold_macro.py   # Extracts Yahoo Finance & BI JISDOR to SeaweedFS & Staging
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
├── scripts/                          # Python extraction & loading modules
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
* **Static Regime Thresholds:** The `0.15%` daily movement filter is a static heuristic; future iterations can implement dynamic volatility-adjusted thresholds using rolling Z-scores.
* **Future Enhancements:** Integrate domestic retail gold prices (Antam/Pegadaian), central bank policy rates (BI-Rate & Fed Funds Rate), and automated Airflow alerting (Slack/Telegram) on pipeline failures or regime shifts.