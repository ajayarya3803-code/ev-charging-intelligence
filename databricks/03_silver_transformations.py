
# ============================================================
# EV CHARGING INTELLIGENCE PLATFORM
# NOTEBOOK 03: SILVER TRANSFORMATIONS
# Technology: Azure Databricks + PySpark + Delta Lake
# ============================================================

# COMMAND ----------
# 1. IMPORT LIBRARIES

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from datetime import datetime
import logging

# COMMAND ----------
# 2. CONFIGURATION

CATALOG = "dbw_ev_charging_dev"

BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"

BRONZE_DATABASE = f"{CATALOG}.{BRONZE_SCHEMA}"
SILVER_DATABASE = f"{CATALOG}.{SILVER_SCHEMA}"

# COMMAND ----------
# 3. CREATE SILVER SCHEMA

spark.sql(f"""
CREATE SCHEMA IF NOT EXISTS {SILVER_DATABASE}
""")

print(f"Catalog: {CATALOG}")
print(f"Source: {BRONZE_DATABASE}")
print(f"Target: {SILVER_DATABASE}")

# COMMAND ----------
# 4. LOGGING CONFIGURATION

logging.basicConfig(level=logging.INFO)

logger = logging.getLogger("EV_SILVER_TRANSFORMATIONS")

# COMMAND ----------
# 5. PRIMARY KEY CONFIGURATION

PRIMARY_KEYS = {
    "customers": ["customer_id"],
    "vehicles": ["vehicle_id"],
    "charging_stations": ["station_id"],
    "stations": ["station_id"],
    "charging_sessions": ["session_id"],
    "sessions": ["session_id"],
    "transactions": ["transaction_id"],
    "telemetry": ["event_id"],
    "ev_telemetry": ["event_id"]
}

# COMMAND ----------
# 6. GET AVAILABLE BRONZE TABLES

bronze_tables = [
    table.name
    for table in spark.catalog.listTables(BRONZE_DATABASE)
    if not table.isTemporary
]

print("Available Bronze Tables:")

for table_name in bronze_tables:
    print(table_name)

if not bronze_tables:
    raise Exception(
        "No Bronze tables found. Execute Notebook 01 first."
    )

# COMMAND ----------
# 7. DATA CLEANING FUNCTION

def clean_dataframe(df):
    """
    Standardize column names and clean string values.
    """

    # Standardize column names
    for old_column in df.columns:

        new_column = (
            old_column.strip()
            .lower()
            .replace(" ", "_")
            .replace("-", "_")
        )

        if old_column != new_column:
            df = df.withColumnRenamed(
                old_column,
                new_column
            )

    # Trim string columns and convert empty strings to NULL
    for field in df.schema.fields:

        column_name = field.name

        if isinstance(field.dataType, T.StringType):

            df = df.withColumn(
                column_name,
                F.when(
                    F.trim(F.col(column_name)) == "",
                    None
                ).otherwise(
                    F.trim(F.col(column_name))
                )
            )

    return df


# COMMAND ----------
# 8. REMOVE DUPLICATES

def remove_duplicates(df, table_name):
    """
    Remove duplicate records using configured primary keys.
    """

    primary_keys = PRIMARY_KEYS.get(table_name.lower())

    if primary_keys:

        available_keys = [
            key for key in primary_keys
            if key in df.columns
        ]

        if available_keys:

            # Remove records without a primary key
            for key in available_keys:

                df = df.filter(
                    F.col(key).isNotNull()
                )

            df = df.dropDuplicates(available_keys)

        else:
            logger.warning(
                f"No configured primary key found in {table_name}. "
                "Using full-row deduplication."
            )

            df = df.dropDuplicates()

    else:

        # Fallback: full-row deduplication
        df = df.dropDuplicates()

    return df


# COMMAND ----------
# 9. DATA QUALITY VALIDATION

def validate_dataframe(df, table_name):
    """
    Perform basic data quality checks.
    """

    total_records = df.count()

    null_counts = {}

    for column_name in df.columns:

        null_count = df.filter(
            F.col(column_name).isNull()
        ).count()

        if null_count > 0:
            null_counts[column_name] = null_count

    print(f"\nData Quality Report: {table_name}")
    print("------------------------------------")
    print(f"Total Records: {total_records}")
    print(f"Total Columns: {len(df.columns)}")
    print(f"Columns with NULL values: {null_counts}")

    return total_records, null_counts


# COMMAND ----------
# 10. TRANSFORM BRONZE TO SILVER

def transform_to_silver(table_name):
    """
    Read Bronze Delta table, clean data,
    remove duplicates and write to Silver.
    """

    source_table = f"{BRONZE_DATABASE}.{table_name}"
    target_table = f"{SILVER_DATABASE}.{table_name}"

    logger.info(
        f"Starting transformation for {source_table}"
    )

    try:

        # Read Bronze data
        bronze_df = spark.table(source_table)

        bronze_count = bronze_df.count()

        print(
            f"\nProcessing Table: {table_name}"
        )

        print(
            f"Bronze Record Count: {bronze_count}"
        )

        # Clean data
        silver_df = clean_dataframe(bronze_df)

        # Remove duplicate records
        silver_df = remove_duplicates(
            silver_df,
            table_name
        )

        # Add processing metadata
        silver_df = silver_df.withColumn(
            "silver_processed_at",
            F.current_timestamp()
        )

        # Validate transformed data
        silver_count, null_counts = validate_dataframe(
            silver_df,
            table_name
        )

        # Write to Silver Delta table
        (
            silver_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target_table)
        )

        logger.info(
            f"Successfully written: {target_table}"
        )

        result = {
            "table_name": table_name,
            "bronze_records": bronze_count,
            "silver_records": silver_count,
            "records_removed": bronze_count - silver_count,
            "status": "SUCCESS"
        }

        return result

    except Exception as e:

        logger.exception(
            f"Transformation failed for {table_name}"
        )

        return {
            "table_name": table_name,
            "bronze_records": 0,
            "silver_records": 0,
            "records_removed": 0,
            "status": "FAILED",
            "error": str(e)
        }


# COMMAND ----------
# 11. EXECUTE TRANSFORMATIONS

transformation_results = []

for table_name in bronze_tables:

    result = transform_to_silver(table_name)

    transformation_results.append(result)


# COMMAND ----------
# 12. TRANSFORMATION SUMMARY

summary_df = spark.createDataFrame(
    transformation_results
)

display(summary_df)


# COMMAND ----------
# 13. SUCCESS AND FAILURE COUNTS

successful_tables = [
    result for result in transformation_results
    if result["status"] == "SUCCESS"
]

failed_tables = [
    result for result in transformation_results
    if result["status"] == "FAILED"
]

print("\n====================================")
print("SILVER TRANSFORMATION SUMMARY")
print("====================================")

print(
    f"Total Bronze Tables: {len(bronze_tables)}"
)

print(
    f"Successfully Processed: {len(successful_tables)}"
)

print(
    f"Failed Tables: {len(failed_tables)}"
)

print("====================================")


# COMMAND ----------
# 14. VERIFY SILVER TABLES

silver_tables = [
    table.name
    for table in spark.catalog.listTables(SILVER_DATABASE)
    if not table.isTemporary
]

print("\nAvailable Silver Tables:")

for table_name in silver_tables:
    print(table_name)


# COMMAND ----------
# 15. FINAL STATUS

if failed_tables:

    print(
        "\nWARNING: Some tables failed transformation."
    )

    for result in failed_tables:
        print(
            result["table_name"],
            result.get("error", "Unknown error")
        )

else:

    print(
        "\nSUCCESS: All Bronze tables transformed "
        "into Silver Delta tables."
    )

# ============================================================
# END OF NOTEBOOK 03
# ============================================================
