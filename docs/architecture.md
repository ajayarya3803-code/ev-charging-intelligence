
# EV Charging & Fleet Intelligence Platform
## System Architecture

## 1. Project Overview

The EV Charging & Fleet Intelligence Platform is an end-to-end data engineering solution designed to process electric vehicle charging, fleet, customer, station, transaction and real-time telemetry data.

The platform combines batch and streaming data pipelines to deliver reliable, scalable and analytics-ready datasets.

It follows the Medallion Architecture (Bronze, Silver and Gold) using Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks, Delta Lake, Event Hubs, dbt and Power BI.

## 2. High-Level Architecture

```text
                 BATCH DATA PIPELINE
                 ------------------

                  Azure SQL Database
                          |
                          v
                 Azure Data Factory
                 (Incremental Loading)
                          |
                          v
                 Azure Data Lake Gen2
                    (Bronze Files)
                          |
                          v
                   Databricks
                  Bronze Layer
                          |
                          v
                  Databricks
                  Silver Layer
             (Cleaning and Validation)
                          |
                          v
                  Delta Lake MERGE
                          |
                          v
                   SCD Type 2
                          |
                          v
                    dbt Models
                    Gold Layer
                          |
                          v
                      Power BI
                   Dashboards


                 STREAMING PIPELINE
                 ------------------

                  EV Telemetry
                       |
                       v
                  Event Hubs
                       |
                       v
              Structured Streaming
                       |
                       v
                 Databricks
                       |
                       v
                 Delta Storage
                       |
                       v
                Analytics Layer
```

## 3. Technology Stack

| Component | Technology | Purpose |
|---|---|---|
| Source Database | Azure SQL Database | Operational EV data |
| Orchestration | Azure Data Factory | Metadata-driven ingestion |
| Data Lake | ADLS Gen2 | Centralized data storage |
| Batch Processing | Azure Databricks | Large-scale transformations |
| Storage Format | Delta Lake | ACID transactions and MERGE |
| Streaming | Azure Event Hubs | Real-time telemetry ingestion |
| Stream Processing | Spark Structured Streaming | Real-time event processing |
| Data Transformation | dbt | Analytics engineering |
| Data Warehouse Layer | Databricks Gold | Business-ready datasets |
| Visualization | Power BI | Business intelligence |
| Version Control | GitHub | Source code management |
| CI/CD | GitHub Actions | Automated dbt validation |

## 4. Source Data

The platform uses five operational source tables:

1. Customers
2. Vehicles
3. Charging Stations
4. Charging Sessions
5. Transactions

The source database contains 23,623 records across these five tables.

EV telemetry events are handled separately through Azure Event Hubs.

## 5. Batch Data Pipeline

### Step 1: Data Ingestion

Azure SQL Database acts as the primary source system.

Azure Data Factory orchestrates metadata-driven incremental ingestion.

The pipeline identifies changes in source data and loads records into ADLS Gen2.

### Step 2: Bronze Layer

Databricks reads ingested data from ADLS Gen2.

The Bronze layer maintains the ingested datasets in Delta format.

Purpose:
- Preserve source data.
- Maintain ingestion history where available.
- Support downstream processing.

Notebook:
`databricks/01_bronze_ingestion.py`

### Step 3: Silver Layer

The Silver layer performs data cleaning, standardization and validation.

Operations include:
- Column name standardization.
- Null handling.
- Duplicate removal.
- Data quality validation.
- Transformation timestamps.

Notebook:
`databricks/03_silver_transformations.py`

### Step 4: Delta MERGE

Delta Lake MERGE performs insert and update operations to maintain the Silver datasets.

It supports incremental upserts using business primary keys.

Notebook:
`databricks/04_delta_merge.py`

### Step 5: SCD Type 2

Customer historical changes are tracked using Slowly Changing Dimension Type 2.

The implementation maintains:
- Customer surrogate key.
- Business key.
- Effective start date.
- Effective end date.
- Current record indicator.

This preserves historical customer information.

Notebook:
`databricks/05_scd_type2.py`

## 6. Real-Time Streaming Pipeline

The streaming architecture processes EV telemetry independently from the batch pipeline.

### Event Ingestion

Azure Event Hubs receives EV telemetry events through the event producer.

Event Hub:
`ev-charging-telemetry`

Namespace:
`ev-charging-eventhub-dev`

### Stream Processing

Databricks Structured Streaming consumes telemetry events.

The streaming notebook handles:
- Event ingestion.
- JSON parsing.
- Schema application.
- Timestamp processing.
- Delta-based streaming output.

Notebook:
`databricks/02_eventhub_streaming.py`

## 7. Gold Layer - dbt

The Gold layer is developed using dbt on Databricks.

dbt performs business transformations and creates analytics-ready models.

The project includes:
- Staging models.
- Gold dimensional models.
- Gold fact models.
- Data quality tests.
- Customer historical snapshot.
- Generated dbt documentation.

The dbt project is maintained in:

`ev_charging_dbt/`

Previously completed dbt validation includes 26 tests and one snapshot.

## 8. Power BI Analytics

Power BI connects to the Gold layer to provide business insights.

Potential analytical areas include:

- Charging session trends.
- Revenue and transaction analysis.
- Charging station utilization.
- Vehicle fleet performance.
- Customer analysis.
- Energy consumption.
- Real-time EV telemetry monitoring.

## 9. GitHub Actions CI/CD

GitHub Actions automates dbt project validation.

The workflow is located at:

`.github/workflows/dbt-ci.yml`

It performs:
- Python environment setup.
- dbt adapter installation.
- dbt dependency installation.
- dbt project parsing.

The workflow does not require a live Azure connection for parsing and configuration validation.

## 10. Azure Configuration

| Configuration | Value |
|---|---|
| Databricks Catalog | dbw_ev_charging_dev |
| Bronze Schema | bronze |
| Silver Schema | silver |
| Gold Schema | gold |
| Storage Account | evchargingdatalake26 |
| ADLS Container | bronze |
| Secret Scope | ev-charging-secrets |
| Event Hub | ev-charging-telemetry |
| Event Hubs Namespace | ev-charging-eventhub-dev |

## 11. Data Engineering Concepts Demonstrated

- Metadata-driven ingestion.
- Incremental data loading.
- Azure Data Factory orchestration.
- Data Lake architecture.
- Medallion architecture.
- PySpark transformations.
- Delta Lake MERGE operations.
- Slowly Changing Dimension Type 2.
- Real-time event streaming.
- Spark Structured Streaming.
- dbt data modeling.
- Data quality testing.
- GitHub Actions CI/CD.

## 12. Project Status

The Azure-based data pipelines and dbt transformations were previously implemented and tested.

The GitHub repository is being organized to provide a complete, documented and version-controlled representation of the platform.

Azure execution requires an active Azure subscription.

---
**Project:** EV Charging & Fleet Intelligence Platform

**Architecture:** Azure Lakehouse + Real-Time Streaming

**Repository:** https://github.com/ajayarya3803-code/ev-charging-intelligence
