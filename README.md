<div align="center">

<img src="docs/assets/hero_banner.svg" alt="SmartBuild HQ — Real-Time IoT Data Pipeline" width="100%" />

<br />

<p>
  <img src="docs/badges/depi.svg" alt="DEPI" />
  <img src="docs/badges/python.svg" alt="Python" />
  <img src="docs/badges/sql.svg" alt="SQL Server" />
  <img src="docs/badges/streamlit.svg" alt="Streamlit" />
  <img src="docs/badges/tests.svg" alt="Tests" />
  <img src="docs/badges/perf.svg" alt="Throughput" />
</p>

<p>
  <a href="#end-to-end-hybrid-lambda-architecture">Architecture</a> •
  <a href="#dimensional-data-warehouse-microsoft-sql-server">Data Warehouse</a> •
  <a href="#performance--scalability-benchmark">Benchmark</a> •
  <a href="#quickstart-guide">Quickstart</a> •
  <a href="#depi-milestone-verification">Milestones</a>
</p>

</div>

---

## Executive Summary

**SmartBuild HQ** is a production-grade **Real-Time IoT Data Engineering & Observability Platform** built for the **Digital Egypt Pioneers Initiative (DEPI) — Microsoft Data Engineer Track**. It simulates **8 multi-telemetry IoT sensors** across **4 commercial building zones** every 5 seconds, ingests raw JSON/CSV streams into a **Medallion Architecture (Bronze → Silver → Gold)**, detects real-time SLA threshold breaches and idle energy waste, loads a **Dimensional Data Warehouse** in **Microsoft SQL Server / Azure SQL**, and serves a **6-page Industrial Command Center**.

<div align="center">
  <img src="docs/assets/pipeline_flow.svg" alt="Animated Medallion Data Flow" width="100%" />
</div>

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

<details>
<summary><b>View Building Zone SLA Thresholds (4 Zones · 8 Sensors)</b></summary>

| Zone ID | Zone Name | Floor | Criticality | Sensors | Temp (`°C`) | Humidity (`% RH`) | Max `CO₂` | Max Power |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `ZONE-SRV` | Server Room | 1 | `HIGH` | `SNS-SRV-01, 02` | `16.0 – 27.0` | `35 – 60%` | `1000 ppm` | `24.0 kW` |
| `ZONE-WRK` | Open Workspace | 2 | `MEDIUM` | `SNS-WRK-01, 02` | `18.0 – 28.0` | `30 – 65%` | `1100 ppm` | `16.0 kW` |
| `ZONE-CNF` | Conference Hall | 4 | `MEDIUM` | `SNS-CNF-01, 02` | `18.0 – 27.5` | `30 – 65%` | `1200 ppm` | `14.0 kW` |
| `ZONE-HVC` | HVAC Mechanical Room | 0 | `HIGH` | `SNS-HVC-01, 02` | `12.0 – 35.0` | `25 – 75%` | `1000 ppm` | `38.0 kW` |

</details>

---

## Dimensional Data Warehouse (Microsoft SQL Server)

<div align="center">
  <img src="docs/architecture/star_schema_ssms.png" alt="Microsoft SQL Server Dimensional Schema ER Diagram" width="88%" />
</div>

| Table | Role | Key Attributes & Purpose |
| :--- | :--- | :--- |
| `Dim_Zone` | Dimension | Building zones, floor mapping, and SLA criticality (`HIGH` / `MEDIUM`) |
| `Dim_Sensor` | Dimension | Connected IoT sensor registry linked to `Dim_Zone` |
| `Fact_Sensor_Readings` | Fact (Silver/Gold) | Cleaned telemetry readings, `temp_zscore`, `is_anomaly`, and `anomaly_reason` |
| `Fact_Zone_Hourly_Summary` | Fact (Gold KPIs) | Hourly zone aggregations (`avg_temp_c`, `max_temp_c`, `total_power_kw`, `anomaly_count`) |
| `Fact_Alerts` | Fact (Streaming) | Deduplicated real-time `CRITICAL` and `WARNING` SLA alerts |

> [!NOTE]
> Production T-SQL analytical queries (CTEs, `DENSE_RANK()`, Rolling Moving Averages, SLA Compliance %, and Idle Energy Waste) are ready to execute in SSMS via [`sql/analytics_queries.sql`](sql/analytics_queries.sql).

---

## Performance & Scalability Benchmark

Measured via [`scripts/benchmark_pipeline.py`](scripts/benchmark_pipeline.py) (Bronze → Silver cleaning → Gold Dimensional Schema → Real-time SLA evaluation):

| Scale (Events) | Total Time | Throughput | Avg Latency / Event | Peak RAM | Alerts Detected |
| :---: | :---: | :---: | :---: | :---: | :---: |
| **1,000** | `0.152 s` | `6,574.8 events/sec` | `0.152 ms` | `1.29 MB` | 95 |
| **5,000** | `0.461 s` | `10,845.3 events/sec` | `0.092 ms` | `6.04 MB` | 402 |
| **10,000** | **`0.897 s`** | **`11,153.6 events/sec`** | **`0.090 ms`** | **`12.07 MB`** | 872 |

---

## Quickstart Guide

### 1. Clone & Setup Environment
```powershell
git clone https://github.com/el-sayedsamir/real-time-iot-data-pipeline.git
cd real-time-iot-data-pipeline
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env
```

### 2. Run the End-to-End Pipeline
```powershell
# Step 1: Simulate & ingest telemetry (--mode local or --mode hybrid for Azure)
python src/simulator/iot_simulator.py --cycles 25 --interval 1 --mode local

# Step 2: Run Batch ETL (Bronze -> Silver Parquet -> Gold SQLite / ADLS Gen2)
python src/batch_etl/batch_etl.py

# Step 3: Run Real-Time Stream & Alert Processor
python src/streaming/stream_processor.py --mode local --replay

# Step 4: Launch the 6-Page Streamlit Command Center
streamlit run src/dashboard/app.py
```

> [!TIP]
> **Active Gold Layer:** Uses local SQLite (`data/gold/smart_building_dw.db`) + Azure Data Lake Storage Gen2 Parquet (`silver/` & `gold/`) out-of-the-box. Loading into **Microsoft SQL Server (SSMS)** or **Azure SQL Database** (`src/batch_etl/load_sql_server.py`) is supported when SQL connection settings are configured in `.env`.

### 3. Automated Tests & Performance Benchmark
```powershell
python -m unittest discover -s tests -v
python scripts/benchmark_pipeline.py
```

> [!IMPORTANT]
> **Microsoft Azure Cloud Activation (FinOps-Safe):** Follow [`docs/azure_deployment_guide.md`](docs/azure_deployment_guide.md) for the 10-minute setup of **Azure Event Hubs**, **ADLS Gen2**, **Azure Data Factory**, **Azure Stream Analytics**, and **Azure SQL Database**.

---

## DEPI Milestone Verification

| Milestone | Key Deliverables | Status |
| :--- | :--- | :---: |
| **Milestone 1: Simulation & Ingestion** | `iot_simulator.py`, `building_config.yaml`, `sample_iot_telemetry.csv` | ✅ Complete |
| **Milestone 2: Batch ETL & SQL DW** | `batch_etl.py`, `schema_azure_sql.sql`, `load_sql_server.py`, `iot_batch_etl_pipeline.json` | ✅ Complete |
| **Milestone 3: Streaming & Alerts** | `stream_processor.py`, `asa_streaming_alerts.sql`, `sample_alerts.log` | ✅ Complete |
| **Milestone 4: Dashboard & Report** | 6-Page Streamlit Command Center & Final Technical PDF Report | ✅ Complete |