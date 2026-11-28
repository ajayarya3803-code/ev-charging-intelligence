
# Project Summary

## EV Charging & Fleet Intelligence Platform

An end-to-end data engineering project built using Azure, Databricks, Delta Lake, Event Hubs, dbt, and Power BI.

## Implemented Components

| Component | Implementation |
|---|---|
| Source Data | Azure SQL Database |
| Data Ingestion | Metadata-driven Azure Data Factory pipeline |
| Data Lake | Azure Data Lake Storage Gen2 |
| Bronze Layer | PySpark ingestion into Delta tables |
| Silver Layer | Data cleansing, standardization, and validation |
| Delta Lake | Incremental MERGE operations |
| SCD Type 2 | Customer historical data tracking |
| Real-Time Streaming | Azure Event Hubs and Spark Structured Streaming |
| Data Modeling | dbt staging and Gold models |
| Data Quality | 26 dbt tests |
| Snapshots | One dbt snapshot |
| CI/CD | GitHub Actions for dbt dependency and parsing validation |

## Source Tables

The project processes five source tables:

1. `customers`
2. `vehicles`
3. `charging_stations`
4. `charging_sessions`
5. `transactions`

The previously processed source dataset contained 23,623 records across these five tables.

## Databricks Notebooks

1. `01_bronze_ingestion.py`
2. `02_eventhub_streaming.py`
3. `03_silver_transformations.py`
4. `04_delta_merge.py`
5. `05_scd_type2.py`

## Data Processing Architecture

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
Delta MERGE and SCD Type 2
        |
        v
dbt Gold Models
        |
        v
Power BI
```

Real-time telemetry is processed separately:

```text
Telemetry Producer
        |
        v
Azure Event Hubs
        |
        v
Databricks Structured Streaming
```

## Repository

[EV Charging & Fleet Intelligence – GitHub](https://github.com/ajayarya3803-code/ev-charging-intelligence)
