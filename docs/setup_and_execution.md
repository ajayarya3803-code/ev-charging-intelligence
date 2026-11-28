
# Setup and Execution Guide

## 1. Project Overview

This guide explains the prerequisites, configuration, and execution sequence for the EV Charging & Fleet Intelligence Platform.

The project uses Azure services, Databricks, Delta Lake, dbt, and GitHub Actions to implement batch and streaming data pipelines.

## 2. Technology Stack

| Technology | Purpose |
|---|---|
| Azure SQL Database | Operational source data |
| Azure Data Factory | Data ingestion and orchestration |
| Azure Data Lake Storage Gen2 | Data lake storage |
| Azure Databricks | Distributed data processing |
| Apache Spark | Batch and streaming transformations |
| Delta Lake | Reliable data storage and incremental processing |
| Azure Event Hubs | Real-time telemetry ingestion |
| dbt | Analytical data modeling |
| Power BI | Business intelligence and reporting |
| GitHub Actions | CI/CD validation |

## 3. Prerequisites

Before executing the project, ensure the following are available:

- An active Azure subscription
- Azure SQL Database
- Azure Data Factory
- Azure Data Lake Storage Gen2
- Azure Databricks workspace
- Azure Event Hubs namespace and event hub
- Python 3.11 or compatible version
- Git
- dbt Core with the Databricks adapter
- Power BI Desktop

## 4. Azure Configuration

The development environment uses the following configuration.

| Configuration | Value |
|---|---|
| Databricks catalog | `dbw_ev_charging_dev` |
| Bronze schema | `bronze` |
| Silver schema | `silver` |
| Gold schema | `gold` |
| Storage account | `evchargingdatalake26` |
| Storage container | `bronze` |
| Secret scope | `ev-charging-secrets` |
| Event Hubs namespace | `ev-charging-eventhub-dev` |
| Event Hub | `ev-charging-telemetry` |

These values represent the development configuration. Replace them with the appropriate values when deploying to another environment.

**Security:** Never commit passwords, connection strings, access keys, SAS tokens, or other credentials to GitHub. Use Databricks secret scopes and GitHub Actions secrets where appropriate.

## 5. Repository Structure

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
│       ├── models/
│       ├── snapshots/
│       ├── tests/
│       ├── dbt_project.yml
│       └── packages.yml
│
├── docs/
│   ├── architecture.md
│   ├── data_dictionary.md
│   ├── data_pipeline.md
│   └── setup_and_execution.md
│
└── README.md
```

## 6. Batch Pipeline Execution

Execute the batch pipeline in the following order.

### Step 1: Configure Source and Storage

- Configure Azure SQL Database connectivity.
- Configure ADF linked services and datasets.
- Configure ADLS Gen2 access.
- Set up the required Databricks catalog and schemas.
- Configure secrets securely.

### Step 2: Run Azure Data Factory

Execute the metadata-driven ingestion pipeline to extract data from:

- `customers`
- `vehicles`
- `charging_stations`
- `charging_sessions`
- `transactions`

Verify that the extracted files are available in ADLS Gen2.

### Step 3: Execute Databricks Notebooks

Run the notebooks in sequence:

| Order | Notebook | Purpose |
|---|---|---|
| 1 | `01_bronze_ingestion.py` | Ingest raw data into Bronze |
| 2 | `03_silver_transformations.py` | Clean and validate data |
| 3 | `04_delta_merge.py` | Perform incremental Delta MERGE |
| 4 | `05_scd_type2.py` | Maintain customer history |

Verify the resulting Delta tables after each processing stage.

## 7. Streaming Pipeline Execution

The streaming pipeline runs independently of the batch workflow.

1. Configure the Azure Event Hubs namespace.
2. Create or configure the `ev-charging-telemetry` event hub.
3. Configure authentication and connection settings.
4. Start the telemetry producer.
5. Execute `02_eventhub_streaming.py`.
6. Monitor incoming events and streaming query progress.

Ensure that credentials are stored securely rather than hardcoded in the notebook.

## 8. dbt Execution

Navigate to the dbt project directory:

```bash
cd dbt/ev_charging_dbt
```

Install dependencies:

```bash
dbt deps
```

Validate project configuration:

```bash
dbt parse
```

Run the dbt models:

```bash
dbt run
```

Execute data quality tests:

```bash
dbt test
```

Execute snapshots:

```bash
dbt snapshot
```

Generate documentation:

```bash
dbt docs generate
```

Serve the documentation locally:

```bash
dbt docs serve
```

The dbt execution commands require a correctly configured Databricks profile and an accessible Databricks environment.

## 9. GitHub Actions

The repository includes a GitHub Actions workflow:

`.github/workflows/dbt-ci.yml`

The workflow performs automated dbt project validation.

It checks:

- Python environment setup
- dbt dependency installation
- dbt project parsing

The current CI workflow does not execute transformations against a live Databricks workspace.

## 10. Validation Checklist

Before considering a pipeline execution successful, verify:

- [ ] Source data is available in Azure SQL Database.
- [ ] ADF ingestion completes successfully.
- [ ] Files are available in ADLS Gen2.
- [ ] Bronze Delta tables are created.
- [ ] Silver transformations complete successfully.
- [ ] Delta MERGE processes inserts and updates.
- [ ] SCD Type 2 maintains historical records.
- [ ] Event Hubs receives telemetry events.
- [ ] Structured Streaming processes incoming events.
- [ ] dbt models execute successfully.
- [ ] dbt tests pass.
- [ ] Gold datasets are available for reporting.

## 11. Important Notes

- Azure-dependent execution requires active Azure resources and valid credentials.
- Configuration values should be externalized when moving between environments.
- The batch and streaming pipelines are independent processing workflows.
- GitHub Actions currently validates dbt project configuration and parsing, not live Azure execution.
