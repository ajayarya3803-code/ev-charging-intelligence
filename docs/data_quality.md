
# Data Quality Framework

## 1. Overview

Data quality is an important part of the EV Charging & Fleet Intelligence Platform.

The platform applies validation at multiple stages to improve data accuracy, consistency, and reliability.

The framework covers:

- Source data validation
- Bronze layer checks
- Silver layer cleansing
- Delta Lake MERGE validation
- SCD Type 2 integrity
- dbt model testing

## 2. Data Quality Across Pipeline Layers

| Layer | Quality Focus |
|---|---|
| Azure SQL | Source data availability and consistency |
| Bronze | Ingestion completeness and source preservation |
| Silver | Cleansing, standardization, and duplicate handling |
| Delta Lake | Correct inserts and updates |
| SCD Type 2 | Historical record consistency |
| Gold | Business logic and analytical model validation |

## 3. Source Data Validation

The platform processes five primary source entities:

- `customers`
- `vehicles`
- `charging_stations`
- `charging_sessions`
- `transactions`

Important validation considerations:

- Primary key availability
- Expected column availability
- Valid data types
- Null values in critical fields
- Duplicate business records
- Consistent relationships between entities

## 4. Bronze Layer Validation

The Bronze layer preserves ingested source data.

Validation considerations:

- Confirm source files are available.
- Verify expected source entities are ingested.
- Check record counts against ingestion results.
- Preserve source values before applying business transformations.
- Identify missing or malformed input data.

## 5. Silver Layer Validation

The Silver transformation notebook applies cleansing and validation.

Notebook:

`databricks/03_silver_transformations.py`

Implemented transformation responsibilities include:

- Standardizing column names
- Trimming string values
- Removing records with null primary keys
- Handling duplicate records
- Adding processing metadata
- Checking primary key uniqueness
- Writing transformed Delta tables

The Silver layer provides a more consistent dataset for downstream processing.

## 6. Delta Lake MERGE Validation

Notebook:

`databricks/04_delta_merge.py`

Delta MERGE operations support incremental data processing.

Validation considerations:

- Match source and target records using primary keys.
- Insert records that do not exist in the target.
- Update records that already exist.
- Deduplicate source records before merging.
- Verify target record counts after processing.
- Check that repeated processing does not create duplicate primary keys.

## 7. SCD Type 2 Validation

Notebook:

`databricks/05_scd_type2.py`

The customer dimension maintains historical changes using Slowly Changing Dimension Type 2.

Tracked attributes:

- Customer name
- Email
- Phone
- City

Important validation rules:

| Validation | Expected Behavior |
|---|---|
| Customer identifier | Must be available |
| Current record | Only one current version per customer |
| Effective start date | Must be populated |
| Effective end date | Null for the current version |
| Historical record | Retained when tracked attributes change |
| Version history | Effective date ranges should not overlap |

The SCD Type 2 implementation uses:

- `customer_sk`
- `customer_id`
- `effective_start_date`
- `effective_end_date`
- `is_current`

## 8. dbt Data Quality Tests

The dbt project includes model-level and data-level validation.

The project contains 26 dbt tests covering the configured models and test definitions.

Common dbt test categories include:

| Test | Purpose |
|---|---|
| `not_null` | Checks mandatory fields |
| `unique` | Checks uniqueness of identifiers |
| `relationships` | Validates relationships between models |
| `accepted_values` | Validates permitted categorical values |

Run the tests using:

```bash
dbt test
```

A successful test run indicates that the configured dbt tests passed for the executed project state.

## 9. Streaming Data Quality

Notebook:

`databricks/02_eventhub_streaming.py`

Streaming telemetry requires additional validation considerations.

Typical checks include:

- Valid event payload structure
- Required vehicle and station identifiers
- Valid event timestamps
- Numeric telemetry values
- Malformed event handling
- Monitoring streaming query progress

These checks help identify invalid or unexpected telemetry events before downstream consumption.

## 10. Monitoring and Operational Considerations

The following operational checks are recommended when running the platform:

| Component | Monitoring Focus |
|---|---|
| Azure Data Factory | Pipeline status, activity failures, and ingestion duration |
| ADLS Gen2 | File availability and storage usage |
| Databricks | Notebook execution status and Spark job failures |
| Delta Lake | Table consistency and MERGE results |
| Event Hubs | Incoming events and consumer processing |
| Structured Streaming | Query progress and processing errors |
| dbt | Model execution and test results |
| GitHub Actions | CI workflow status |

## 11. Quality Improvement Opportunities

Future enhancements can include:

- Automated reconciliation between source and target record counts
- Configurable data quality thresholds
- Quarantine tables for invalid records
- Late-arriving event handling
- Schema evolution monitoring
- Automated pipeline failure notifications
- Centralized data quality reporting

## 12. Summary

The platform applies data quality practices throughout its batch and streaming architecture.

By combining PySpark validation, Delta Lake processing, SCD Type 2 history management, and dbt tests, the framework supports reliable data transformation and analytics.
