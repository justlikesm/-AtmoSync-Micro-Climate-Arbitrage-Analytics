# AtmoSync: Micro-Climate Arbitrage Analytics

**AtmoSync** is an end-to-end, real-time data engineering and analytics platform built on **Apache Kafka / Redpanda**, **Snowflake**, and **dbt Core**. It correlates wholesale agricultural commodity pricing (Mumbai APMC tomato markets) with live IoT shipping container micro-climate telemetry (temperature and humidity) to detect spoilage-driven price volatility, optimize supply chain rerouting, and surface cross-market arbitrage opportunities.

---

## 🏗️ Architecture Overview

AtmoSync implements a dual-pipeline **Medallion Architecture** (Bronze → Silver → Gold) on Snowflake:

1. **Real-Time IoT Streaming Pipeline (`src/` → Snowflake CDC → `atmosync_dbt`):**
   * Live JSON telemetry from tomato shipping containers (`src/producer.py`) and batch market records (`src/import csv.py`) are published to **Redpanda / Kafka** topics.
   * `src/consumer.py` ingests events into Snowflake Bronze landing tables (`ATMOSYNC_DB.RAW.IOT_TELEMETRY`).
   * An append-only Snowflake CDC Stream (`IOT_TELEMETRY_STREAM`) and automated 1-minute scheduled Task (`TASK_PROCESS_IOT_TELEMETRY`) parse semi-structured `VARIANT` payloads into typed Silver-layer telemetry (`ANALYTICS.IOT_MICROCLIMATE_CLEAN`).
2. **Historical Market Pricing Pipeline (`CSV` → Snowflake → `atmosync_dbt`):**
   * Historical Mumbai APMC wholesale tomato market records (`3,517` rows) are loaded into `ATMOSYNC_DB.RAW.TOMATO_PRICES` and transformed into `ANALYTICS.TOMATO_MARKET_DAILY` with daily price spreads and volatility metrics (`DAILY_PRICE_SPREAD`, `VOLATILITY_PCT`).
3. **Unified Arbitrage & Spoilage Modeling (`sql/` & `atmosync_dbt/models`):**
   * Staging and mart models (`stg_iot_telemetry`, `stg_tomato_prices`, `mart_spoilage_arbitage`) join real-time micro-climate anomalies with regional price spreads to flag `HIGH_HEAT_ARBITRAGE_RISK` and `HIGH_SPREAD_OPPORTUNITY` events.

---

## 📁 Project Structure

```text
-AtmoSync-Micro-Climate-Arbitrage-Analytics/
├── src/
│   ├── producer.py                                    # Live tomato container IoT sensor telemetry producer
│   ├── import csv.py                                  # CSV batch/record streamer to Redpanda topics
│   └── consumer.py                                    # Kafka/Redpanda consumer ingesting streams into Snowflake
├── sql/
│   ├── 01_database_setup.sql                          # Initializes COMPUTE_WH, ATMOSYNC_DB, RAW/ANALYTICS schemas & tables
│   ├── 02_transform_tomato_prices.sql                 # Cleans historical prices & computes daily spread/volatility
│   ├── 03_flatten_iot_telemetry.sql                   # Flattens semi-structured VARIANT JSON sensor payloads
│   ├── 04_market_arbitrage_view.sql                   # Joins market prices with sensor readings for arbitrage signals
│   └── 05_iot_stream_and_task.sql                     # Configures append-only CDC Stream & automated 1-minute Task
├── atmosync_dbt/
│   ├── models/
│   │   ├── stg_iot_telemetry                          # Staging model for IoT micro-climate & sensor telemetry
│   │   ├── stg_tomato_prices                          # Staging model for regional tomato market prices
│   │   └── mart_spoilage_arbitage                     # Mart model analyzing spoilage risk & price arbitrage
│   └── target/
│       ├── manifest.json                              # Full dbt project metadata, nodes, and lineage definitions
│       ├── graph.gpickle                              # Serialized DAG (directed acyclic graph) of model dependencies
│       ├── graph_summary.json                         # Lightweight summary of the model dependency graph
│       ├── run_result.json                            # Execution status and timing logs from dbt runs
│       ├── semnatic_manifest.json                     # Semantic layer definitions and metric configurations
│       ├── osi_document.json                          # Open Semantic Interface specification output
│       └── partial_parse.msgpack                      # Cached parsing state for faster incremental dbt runs
├── .gitignore                                         # Git ignore rules for Python virtual environments, secrets & caches
├── README.md                                          # Complete project documentation and setup guide
├── TOMATO DAILY MARKET PRICES MUMBAI (CSV File).csv   # Historical Mumbai APMC tomato market dataset (3,517 rows)
├── TOMATO DAILY MARKET PRICES MUMBAI.xlsx             # Initial commodity pricing dataset and Excel project workbook
└── requirements.txt                                   # Python dependencies (Kafka/Redpanda, Snowflake connector, etc.)
```

---

## ⚙️ Tech Stack

* **Streaming & Event Broker:** Apache Kafka / Redpanda (`Python`)
* **Cloud Data Warehouse:** Snowflake (Bronze/Silver/Gold Schemas, `VARIANT` JSON Parsing, CDC Streams, Automated Tasks)
* **Data Transformation & Lineage:** dbt Core (`atmosync_dbt`)
* **Languages:** Python, SQL

---

## 🚀 Setup & Execution Order

### 1. Clone the Repository & Install Dependencies
```bash
git clone [https://github.com/justlikesm/-AtmoSync-Micro-Climate-Arbitrage-Analytics.git](https://github.com/justlikesm/-AtmoSync-Micro-Climate-Arbitrage-Analytics.git)
cd -AtmoSync-Micro-Climate-Arbitrage-Analytics
pip install -r requirements.txt
```

### 2. Provision Snowflake Infrastructure (`sql/`)
Execute the SQL scripts in your Snowflake worksheet in strict numerical order:
1. **`sql/01_database_setup.sql`** — Creates `COMPUTE_WH`, `ATMOSYNC_DB`, `RAW` and `ANALYTICS` schemas, and landing tables.
2. **Load Historical CSV** — Ingest `TOMATO DAILY MARKET PRICES MUMBAI (CSV File).csv` into `ATMOSYNC_DB.RAW.TOMATO_PRICES`.
3. **`sql/02_transform_tomato_prices.sql`** — Populates `ANALYTICS.TOMATO_MARKET_DAILY`.
4. **`sql/03_flatten_iot_telemetry.sql`** — Creates `ANALYTICS.IOT_MICROCLIMATE_CLEAN`.
5. **`sql/04_market_arbitrage_view.sql`** — Builds the `ANALYTICS.MARKET_ARBITRAGE_MICROCLIMATE` analytical view.
6. **`sql/05_iot_stream_and_task.sql`** — Activates `IOT_TELEMETRY_STREAM` and resumes `TASK_PROCESS_IOT_TELEMETRY`.

### 3. Start Real-Time Streaming (`src/`)
```bash
# Terminal 1: Start the Snowflake consumer
python src/consumer.py

# Terminal 2: Stream live IoT container sensor telemetry
python src/producer.py
```

### 4. Run dbt Models & Tests (`atmosync_dbt/`)
```bash
cd atmosync_dbt
dbt debug   # Verify Snowflake profile connection
dbt run     # Build staging & mart models (stg_iot_telemetry, stg_tomato_prices, mart_spoilage_arbitage)
dbt test    # Validate data quality & schema constraints
```

---

## 📊 Key Components Reference

### Snowflake SQL Scripts (`sql/`)
* **`01_database_setup.sql`:** Provisions warehouse, database, schemas, and raw ingestion tables.
* **`02_transform_tomato_prices.sql`:** Standardizes historical Mumbai APMC prices and calculates `DAILY_PRICE_SPREAD` and `VOLATILITY_PCT`.
* **`03_flatten_iot_telemetry.sql`:** Extracts typed temperature, humidity, and container metadata from semi-structured `VARIANT` payloads.
* **`04_market_arbitrage_view.sql`:** Joins telemetry readings with market price movements to compute spoilage and arbitrage flags.
* **`05_iot_stream_and_task.sql`:** Automates incremental micro-batch processing every minute via Snowflake Streams and Tasks.

### dbt Models & Build Artifacts (`atmosync_dbt/`)
* **`models/stg_iot_telemetry`:** Cleans and standardizes raw IoT micro-climate sensor readings.
* **`models/stg_tomato_prices`:** Standardizes regional wholesale tomato market prices.
* **`models/mart_spoilage_arbitage`:** Quantifies transit/storage spoilage risk alongside cross-market price spreads.
* **`target/`:** Stores compiled dbt metadata and lineage artifacts (`manifest.json`, `graph.gpickle`, `graph_summary.json`, `run_result.json`, `semnatic_manifest.json`, `osi_document.json`, and `partial_parse.msgpack`).

### Datasets & Configuration
* **`TOMATO DAILY MARKET PRICES MUMBAI (CSV File).csv`:** Clean historical Mumbai APMC tomato pricing dataset (`3,517` records).
* **`TOMATO DAILY MARKET PRICES MUMBAI.xlsx`:** Source Excel workbook containing raw market data and exploratory analysis.
* **`requirements.txt` & `.gitignore`:** Dependency manifest and version-control exclusions for credentials and virtual environments.

---

## 👤 Author

* **Soham Vijay Mhatre** — [@justlikesm](https://github.com/justlikesm)
