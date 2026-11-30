# SmartBuild HQ — Real-Time IoT Data Pipeline & Building Intelligence Platform

[https://img.shields.io/badge/DEPI-Microsoft%20Data%20Engineer-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white]
[https://img.shields.io/badge/Python-3.12+-3776AB?style=for-the-badge&logo=python&logoColor=white]
[https://img.shields.io/badge/Microsoft%20SQL%20Server-Star%20Schema-CC2927?style=for-the-badge&logo=microsoftsqlserver&logoColor=white]
[https://img.shields.io/badge/Streamlit-6--Page%20Command%20Center-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white]
[https://img.shields.io/badge/Unit%20Tests-7%2F7%20Passing-10B981?style=for-the-badge]

An end-to-end **Hybrid Lambda Architecture** data engineering platform built as a graduation project for the **Digital Egypt Pioneers Initiative (DEPI) — Microsoft Data Engineer Track**.

SmartBuild HQ simulates multi-zone industrial building IoT telemetry every 5 seconds, ingests events into a **Medallion Architecture (Bronze → Silver → Gold)**, detects real-time SLA breaches and idle energy waste, loads a **Star Schema Data Warehouse** in **Microsoft SQL Server / Azure SQL**, and serves a **6-page Industrial IoT Command Center**.

---

## End-to-End Architecture

[docs/architecture/lambda_architecture.png]

### Key Engineering Pillars
- **Smart Building Business Case:** Monitors **8 IoT sensors** across **4 zones** (`Server Room`, `Open Workspace`, `Conference Hall`, `HVAC Mechanical Room`) tracking temperature, humidity, CO₂, power load (kW), and occupancy.
- **Hybrid Cloud + Local Execution:** Seamlessly switches between **Local Mode** (SQLite + Microsoft SQL Server via SSMS + optional Docker Kafka) and **Microsoft Azure** (`Azure Event Hubs`, `ADLS Gen2`, `Azure Data Factory`, `Azure Stream Analytics`, `Azure SQL Database`).
- **Medallion Data Warehouse (Star Schema):** Enforces schema validation, dead-letter routing, null median imputation, Z-score outlier flagging, and idempotent deduplication (`UNIQUE INDEX` on `Fact_Alerts`).
- **6-Page Industrial Command Center:** Includes an interactive **Building Digital Twin SVG Floor Plan**, glowing **Radial SLA Gauges**, **Pipeline Observability (P50/P95 Latency)**, **Airflow-style Pipeline Runs History**, **Alerts Investigation Center**, and a **Data Inspection & Quality Workbench**.

---

## Data Warehouse Model (Microsoft SQL Server — Star Schema)

[docs/architecture/star_schema_ssms.png]

| Table | Type | Purpose |
| :--- | :--- | :--- |
| `Dim_Zone` | Dimension | Building zones, floor mapping, and SLA criticality (`HIGH` / `MEDIUM`) |
| `Dim_Sensor` | Dimension | Connected IoT sensor metadata linked to `Dim_Zone` |
| `Fact_Sensor_Readings` | Fact (Silver/Gold) | Cleaned telemetry readings, Z-scores, and anomaly classifications |
| `Fact_Zone_Hourly_Summary` | Fact (Gold KPIs) | Hourly zone aggregations (`avg_temp`, `max_temp`, `total_power_kw`, `anomaly_count`) |
| `Fact_Alerts` | Fact (Streaming) | Deduplicated real-time `CRITICAL` and `WARNING` SLA alerts |

Production T-SQL analytical queries (CTEs, Window Functions, SLA Compliance %, Idle Energy Waste) are available in [`sql/analytics_queries.sql`](sql/analytics_queries.sql).

---

## Performance & Scalability Benchmark

Measured via [`scripts/benchmark_pipeline.py`](scripts/benchmark_pipeline.py) across Silver cleaning, Gold Star Schema build, and real-time SLA evaluation:

| Events Processed | Total Elapsed Time | Throughput | Avg Per-Event Latency | Peak Memory | Alerts Detected |
| :---: | :---: | :---: | :---: | :---: | :---: |
| **1,000** | `0.152 s` | `6,574.8 events/sec` | `0.152 ms` | `1.29 MB` | 95 |
| **5,000** | `0.461 s` | `10,845.3 events/sec` | `0.092 ms` | `6.04 MB` | 402 |
| **10,000** | **`0.897 s`** | **`11,153.6 events/sec`** | **`0.090 ms`** | **`12.07 MB`** | 872 |

---

## Project Structure

```text
real-time-iot-data-pipeline/
├── config/
│   └── building_config.yaml          # Single source of truth for zones, sensors & SLA limits
├── src/
│   ├── common/validation.py          # JSON Schema enforcement, DLQ routing & retry backoff
│   ├── simulator/iot_simulator.py    # Milestone 1: 8-sensor IoT generator (Local + Event Hubs)
│   ├── batch_etl/batch_etl.py        # Milestone 2: Medallion ETL (Bronze -> Silver -> Gold)
│   ├── batch_etl/load_sql_server.py  # Automated loader to Microsoft SQL Server (SSMS)
│   ├── streaming/stream_processor.py # Milestone 3: Real-time threshold & composite alert engine
│   └── dashboard/                    # Milestone 4: 6-page Streamlit Command Center
├── sql/
│   ├── schema_azure_sql.sql          # Microsoft T-SQL Star Schema DDL
│   └── analytics_queries.sql         # Production T-SQL CTE & Window Function queries
├── azure/
│   ├── adf/iot_batch_etl_pipeline.json
│   └── stream_analytics/asa_streaming_alerts.sql
├── tests/test_pipeline.py            # 7 automated unit, idempotency & data quality tests
├── scripts/benchmark_pipeline.py     # Multi-scale throughput & memory benchmark
├── docs/
│   ├── architecture/                 # Architecture & SSMS Star Schema diagrams
│   ├── sample_data/                  # Sample Bronze, Gold, Alert & Benchmark artifacts
│   └── azure_deployment_guide.md     # 10-minute FinOps Azure activation guide
└── docker-compose.yml                # Optional local Kafka-compatible broker (Redpanda)