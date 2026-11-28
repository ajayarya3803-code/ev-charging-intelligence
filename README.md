
# EV Charging & Fleet Intelligence Platform

An end-to-end data engineering and business intelligence project built using Microsoft Azure, Databricks, PySpark, Delta Lake, Azure Event Hubs, dbt, and Power BI.

## Project Overview

The platform processes EV charging and fleet data through batch and real-time data pipelines, transforming operational data into analytics-ready datasets.

The project processes five operational datasets:

- Customers
- Vehicles
- Charging Stations
- Charging Sessions
- Transactions

The source dataset contains 23,623 records across these five tables.

## Architecture

### Batch Processing

```text
Azure SQL Database
        |
        v
Azure Data Factory
        |
        v
ADLS Gen2
        |
        v
Databricks Bronze
        |
        v
Databricks Silver
        |
        v
Delta MERGE
        |
        v
SCD Type 2
        |
        v
dbt Gold Models
        |
        v
Power BI Dashboard
```

### Real-Time Processing

```text
Telemetry Producer
        |
        v
Azure Event Hubs
        |
        v
Spark Structured Streaming
```

## Implemented Components

| Component | Implementation |
|---|---|
| Azure Data Factory | Metadata-driven incremental ingestion |
| ADLS Gen2 | Data lake storage |
| Databricks Bronze | Raw data ingestion |
| Databricks Silver | Data cleansing and validation |
| Delta Lake | Incremental MERGE operations |
| SCD Type 2 | Customer historical tracking |
| Azure Event Hubs | Real-time telemetry ingestion |
| Structured Streaming | Streaming event processing |
| dbt | Staging and Gold analytical models |
| dbt Tests | 26 tests |
| dbt Snapshots | One snapshot |
| GitHub Actions | dbt dependency and parsing validation |
| Power BI | Interactive business intelligence dashboard |

## Databricks Notebooks

The project includes five Databricks notebooks:

1. `01_bronze_ingestion.py` – Bronze layer ingestion
2. `02_eventhub_streaming.py` – Real-time telemetry processing
3. `03_silver_transformations.py` – Data cleansing and validation
4. `04_delta_merge.py` – Incremental Delta MERGE operations
5. `05_scd_type2.py` – Customer historical tracking

## Power BI Dashboard

The Power BI dashboard provides business insights into EV charging operations and fleet performance.

Dashboard sections:

- **Executive Overview:** Total revenue, charging sessions, energy consumed, and customers.
- **Charging Station Analytics:** Station utilization and city-wise charging activity.
- **Customer & Vehicle Analytics:** Customer behavior and vehicle usage.
- **Revenue & Transactions:** Revenue trends, payment methods, and transaction status.

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python, SQL |
| Cloud Platform | Microsoft Azure |
| Data Ingestion | Azure Data Factory |
| Data Storage | Azure Data Lake Storage Gen2 |
| Data Processing | Azure Databricks, PySpark |
| Data Lakehouse | Delta Lake |
| Streaming | Azure Event Hubs, Spark Structured Streaming |
| Data Modeling | dbt |
| CI/CD | GitHub Actions |
| Visualization | Power BI |

## Repository Structure

```text
ev-charging-intelligence/
│
├── .github/
│   └── workflows/
│       └── dbt-ci.yml
│
├── databricks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_eventhub_streaming.py
│   ├── 03_silver_transformations.py
│   ├── 04_delta_merge.py
│   └── 05_scd_type2.py
│
├── dbt/
│   └── ev_charging_dbt/
│
├── docs/
│   ├── architecture.md
│   ├── data_dictionary.md
│   ├── data_pipeline.md
│   ├── setup_and_execution.md
│   ├── data_quality.md
│   └── project_summary.md
│
└── README.md
```

## Documentation

Detailed project documentation:

- [Architecture](docs/architecture.md)
- [Data Dictionary](docs/data_dictionary.md)
- [Data Pipeline](docs/data_pipeline.md)
- [Setup and Execution](docs/setup_and_execution.md)
- [Data Quality](docs/data_quality.md)
- [Project Summary](docs/project_summary.md)

## GitHub Repository

[EV Charging & Fleet Intelligence](https://github.com/ajayarya3803-code/ev-charging-intelligence)
