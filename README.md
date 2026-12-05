<div align="center">

# SmartBuild HQ — Real-Time IoT Data Pipeline & Building Intelligence

**Enterprise Hybrid Lambda Architecture · DEPI Microsoft Data Engineer Graduation Project**

<p><img src="docs/badges/depi.svg" alt="DEPI" /> <img src="docs/badges/python.svg" alt="Python" /> <img src="docs/badges/sql.svg" alt="SQL Server" /> <img src="docs/badges/streamlit.svg" alt="Streamlit" /> <img src="docs/badges/tests.svg" alt="Tests" /> <img src="docs/badges/perf.svg" alt="Throughput" /></p>

</div>

---

## Executive Summary

**SmartBuild HQ** is a production-grade **Real-Time IoT Data Engineering & Observability Platform** built for the **Digital Egypt Pioneers Initiative (DEPI) — Microsoft Data Engineer Track**. It simulates **8 multi-telemetry IoT sensors** across **4 commercial building zones** every 5 seconds, ingests raw JSON/CSV streams into a **Medallion Architecture (Bronze → Silver → Gold)**, detects real-time SLA threshold breaches and idle energy waste, loads a **Star Schema Data Warehouse** in **Microsoft SQL Server / Azure SQL**, and serves a **6-page Industrial Command Center**.

---

## End-to-End Hybrid Lambda Architecture

<div align="center">
  <img src="docs/architecture/lambda_architecture.png" alt="End-to-End Lambda Architecture" width="92%" />
</div>

### Core Engineering Capabilities
- **Hybrid Cloud + Local Execution:** Runs seamlessly in **Local Mode** (SQLite + Microsoft SQL Server via SSMS + optional Docker Kafka/Redpanda) and **Microsoft Azure** (`Azure Event Hubs`, `ADLS Gen2`, `Azure Data Factory`, `Azure Stream Analytics`, `Azure SQL Database`).
- **Smart Building Multi-Zone SLAs:** Distinct thresholds per zone (`Server Room`, `Open Workspace`, `Conference Hall`, `HVAC Mechanical Room`) monitoring temperature (`°C`), humidity (`% RH`), indoor air quality (`CO₂ ppm`), power demand (`kW`), and occupancy.
- **Data Quality & Idempotency:** Strict JSON schema validation, Dead-Letter Queue (`DLQ`) routing, exponential backoff retries, zone-median null imputation, Z-score anomaly detection, and `UNIQUE INDEX` deduplication on `Fact_Alerts`.
- **6-Page Enterprise Command Center:** Interactive **Building Digital Twin SVG Floor Plan**, glowing **SLA Radial Gauges**, **Building Monitor & Device Diagnostics**, **Pipeline Observability (P50/P95 Latency)**, **Airflow-style Pipeline Runs History**, **Alerts Investigation Center**, and **Data Inspection & Quality Workbench**.

---

## Star Schema Data Warehouse (Microsoft SQL Server)

<div align="center">
  <img src="docs/architecture/star_schema_ssms.png" alt="Microsoft SQL Server Star Schema ER Diagram" width="88%" />
</div>

| Table | Role | Key Attributes & Purpose |
| :--- | :--- | :--- |
| `Dim_Zone` | Dimension | Building zones, floor mapping, and SLA criticality (`HIGH` / `MEDIUM`) |
| `Dim_Sensor` | Dimension | Connected IoT sensor registry linked to `Dim_Zone` |
| `Fact_Sensor_Readings` | Fact (Silver/Gold) | Cleaned telemetry readings, `temp_zscore`, `is_anomaly`, and `anomaly_reason` |
| `Fact_Zone_Hourly_Summary` | Fact (Gold KPIs) | Hourly zone aggregations (`avg_temp_c`, `max_temp_c`, `total_power_kw`, `anomaly_count`) |
| `Fact_Alerts` | Fact (Streaming) | Deduplicated real-time `CRITICAL` and `WARNING` SLA alerts |

> Production T-SQL analytical queries (CTEs, `DENSE_RANK()`, Rolling Moving Averages, SLA Compliance %, and Idle Energy Waste) are ready to execute in SSMS via `sql/analytics_queries.sql`.

---

## Performance & Scalability Benchmark

Measured via `scripts/benchmark_pipeline.py` (Bronze → Silver cleaning → Gold Star Schema → Real-time SLA evaluation):

| Scale (Events) | Total Time | Throughput | Avg Latency / Event | Peak RAM | Alerts Detected |
| :---: | :---: | :---: | :---: | :---: | :---: |
| **1,000** | `0.152 s` | `6,574.8 events/sec` | `0.152 ms` | `1.29 MB` | 95 |
| **5,000** | `0.461 s` | `10,845.3 events/sec` | `0.092 ms` | `6.04 MB` | 402 |
| **10,000** | **`0.897 s`** | **`11,153.6 events/sec`** | **`0.090 ms`** | **`12.07 MB`** | 872 |

## Quickstart Guide

```
git clone https://github.com/el-sayedsamir/real-time-iot-data-pipeline.git
cd real-time-iot-data-pipeline
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env

# 1. Generate & ingest telemetry (local or hybrid with Azure Event Hubs + ADLS Gen2)
python src/simulator/iot_simulator.py --cycles 25 --interval 1 --mode hybrid

# 2. Run Batch ETL (Bronze -> Silver -> Gold SQLite DW + ADLS Parquet)
python src/batch_etl/batch_etl.py

# 3. Run Real-Time Stream & Alert Processor
python src/streaming/stream_processor.py --mode local --replay

# 4. Launch 6-Page Streamlit Command Center
streamlit run src/dashboard/app.py
```

> **Active Gold Layer:** Uses local SQLite Star Schema (`data/gold/smart_building_dw.db`) + Azure Data Lake Storage Gen2 Parquet (`silver/` & `gold/`) out-of-the-box. Azure SQL / SQL Server loading (`src/batch_etl/load_sql_server.py`) is supported optionally when `AZURE_SQL_*` variables are configured in `.env`.

### Automated Tests & Performance Benchmark

```
python -m unittest discover -s tests -v
python scripts/benchmark_pipeline.py
```

### Microsoft Azure Cloud Activation

See `docs/azure_deployment_guide.md` for the 10-minute FinOps-safe setup of **Azure Event Hubs**, **ADLS Gen2**, **Azure Data Factory**, **Azure Stream Analytics**, and **Azure SQL Database**.

---

## DEPI Milestone Verification

| Milestone | Key Deliverables | Status | 
| ----- | ----- | ----- | 
| **Milestone 1: Simulation & Ingestion** | `iot_simulator.py`, `building_config.yaml`, `sample_iot_telemetry.csv` | ✅ Complete | 
| **Milestone 2: Batch ETL & SQL DW** | `batch_etl.py`, `schema_azure_sql.sql`, `load_sql_server.py`, `iot_batch_etl_pipeline.json` | ✅ Complete | 
| **Milestone 3: Streaming & Alerts** | `stream_processor.py`, `asa_streaming_alerts.sql`, `sample_alerts.log` | ✅ Complete | 
| **Milestone 4: Dashboard & Report** | 6-Page Streamlit Command Center & Final Technical PDF Report | ✅ Complete | 
