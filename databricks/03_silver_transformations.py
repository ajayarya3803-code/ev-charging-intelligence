
# ============================================================
# EV CHARGING & FLEET INTELLIGENCE PLATFORM
# Notebook: 03_silver_transformations.py
# Layer: Bronze -> Silver
# Platform: Azure Databricks
# Storage Format: Delta Lake
# ============================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StringType
from pyspark.sql.utils import AnalysisException
import re
from datetime import datetime, timezone


# ============================================================
# 1. CONFIGURATION
# ============================================================

CATALOG = "dbw_ev_charging_dev"

BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"

BRONZE_DATABASE = f"{CATALOG}.{BRONZE_SCHEMA}"
SILVER_DATABASE = f"{CATALOG}.{SILVER_SCHEMA}"

spark.sql(f"USE CATALOG `{CATALOG}`")

spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SILVER_SCHEMA}`
""")

print("Silver transformation started")
print(f"Source: {BRONZE_DATABASE}")
print(f"Target: {SILVER_DATABASE}")


# ============================================================
# 2. PRIMARY KEY CONFIGURATION
# ============================================================

PRIMARY_KEY_MAPPING = {
    "customers": "customer_id",
    "vehicles": "vehicle_id",
    "charging_stations": "station_id",
    "stations": "station_id",
    "charging_sessions": "session_id",
    "sessions": "session_id",
    "transactions": "transaction_id",
    "telemetry": "event_id",
    "ev_telemetry": "event_id"
}

# Columns used to identify the latest version of a record.
# The first available column is used for deduplication.

ORDERING_COLUMNS = [
    "updated_at",
    "event_timestamp",
    "ingestion_timestamp",
    "ingested_at",
    "_ingested_at",
    "created_at"
]


# ============================================================
# 3. STANDARDIZE TABLE AND COLUMN NAMES
# ============================================================

def normalize_name(name):

    name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)

    name = re.sub(r"[^a-zA-Z0-9]+", "_", name)

    name = re.sub(r"_+", "_", name)

    return name.strip("_").lower()


def normalize_dataframe_columns(df):

    original_columns = df.columns
    normalized_columns = [normalize_name(c) for c in original_columns]

    if len(normalized_columns) != len(set(normalized_columns)):
        raise ValueError(
            "Column normalization produced duplicate names. "
            f"Original columns: {original_columns}"
        )

    for old_name, new_name in zip(
        original_columns, normalized_columns
    ):
        if old_name != new_name:
            df = df.withColumnRenamed(old_name, new_name)

    return df


# ============================================================
# 4. CLEAN STRING COLUMNS
# ============================================================

def clean_string_columns(df):

    for field in df.schema.fields:

        if isinstance(field.dataType, StringType):

            df = df.withColumn(
                field.name,
                F.when(
                    F.trim(F.col(field.name)) == "",
                    F.lit(None)
                ).otherwise(F.trim(F.col(field.name)))
            )

    return df


# ============================================================
# 5. REMOVE RECORDS WITH NULL PRIMARY KEYS
# ============================================================

def remove_invalid_records(df, primary_key, table_name):

    before_count = df.count()

    df = df.filter(
        F.col(primary_key).isNotNull()
    )

    after_count = df.count()

    removed_count = before_count - after_count

    print(
        f"{table_name}: Removed {removed_count} "
        "records with null primary keys"
    )

    return df


# ============================================================
# 6. DEDUPLICATE RECORDS
# ============================================================

def deduplicate_records(df, primary_key, table_name):

    before_count = df.count()

    available_order_columns = [
        column
        for column in ORDERING_COLUMNS
        if column in df.columns
    ]

    if available_order_columns:

        order_column = available_order_columns[0]

        window_spec = (
            Window
            .partitionBy(primary_key)
            .orderBy(F.col(order_column).desc_nulls_last())
        )

        df = (
            df.withColumn(
                "_row_number",
                F.row_number().over(window_spec)
            )
            .filter(F.col("_row_number") == 1)
            .drop("_row_number")
        )

    else:

        df = df.dropDuplicates([primary_key])

    after_count = df.count()

    print(
        f"{table_name}: Removed {before_count - after_count} "
        "duplicate records"
    )

    return df


# ============================================================
# 7. DATA QUALITY VALIDATION
# ============================================================

def validate_silver_table(df, primary_key, table_name):

    total_records = df.count()

    null_key_count = (
        df.filter(F.col(primary_key).isNull()).count()
    )

    duplicate_key_count = (
        df.groupBy(primary_key)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    validation_status = (
        "PASSED"
        if null_key_count == 0 and duplicate_key_count == 0
        else "FAILED"
    )

    print("\n---------------- DATA QUALITY REPORT ----------------")

    print(f"Table             : {table_name}")
    print(f"Total Records     : {total_records}")
    print(f"Null Primary Keys : {null_key_count}")
    print(f"Duplicate Keys    : {duplicate_key_count}")
    print(f"Validation Status : {validation_status}")

    print("------------------------------------------------------\n")

    if validation_status == "FAILED":
        raise ValueError(
            f"Data quality validation failed for {table_name}"
        )

    return total_records


# ============================================================
# 8. DISCOVER BRONZE TABLES
# ============================================================

bronze_tables = (
    spark.sql(f"SHOW TABLES IN `{BRONZE_DATABASE}`")
    .select("tableName")
    .collect()
)

bronze_table_names = [
    row["tableName"]
    for row in bronze_tables
]

print("Bronze tables discovered:")

for table_name in bronze_table_names:
    print(f" - {table_name}")


# ============================================================
# 9. BRONZE TO SILVER TRANSFORMATION
# ============================================================

processing_results = []

for source_table in bronze_table_names:

    normalized_table = normalize_name(source_table)

    # Resolve the primary key using the agreed table mapping.

    primary_key = PRIMARY_KEY_MAPPING.get(normalized_table)

    if primary_key is None:

        print(
            f"Skipping {source_table}: "
            "No primary key configuration found."
        )

        continue

    source_full_name = (
        f"`{CATALOG}`.`{BRONZE_SCHEMA}`.`{source_table}`"
    )

    target_table = normalized_table

    target_full_name = (
        f"`{CATALOG}`.`{SILVER_SCHEMA}`.`{target_table}`"
    )

    print("\n======================================================")
    print(f"Processing table: {source_table}")
    print(f"Primary key      : {primary_key}")
    print(f"Target table     : {target_full_name}")
    print("======================================================")

    try:

        # Step 1: Read Bronze Delta table.

        df = spark.table(source_full_name)

        bronze_count = df.count()

        print(f"Bronze record count: {bronze_count}")

        # Step 2: Standardize column names.

        df = normalize_dataframe_columns(df)

        # Step 3: Verify primary key exists.

        if primary_key not in df.columns:

            raise ValueError(
                f"Primary key '{primary_key}' not found "
                f"in {source_table}. "
                f"Available columns: {df.columns}"
            )

        # Step 4: Clean string columns.

        df = clean_string_columns(df)

        # Step 5: Remove records with null primary keys.

        df = remove_invalid_records(
            df,
            primary_key,
            source_table
        )

        # Step 6: Remove duplicate records.

        df = deduplicate_records(
            df,
            primary_key,
            source_table
        )

        # Step 7: Add Silver processing timestamp.

        df = df.withColumn(
            "silver_processed_at",
            F.current_timestamp()
        )

        # Step 8: Validate transformed data.

        silver_count = validate_silver_table(
            df,
            primary_key,
            target_table
        )

        # Step 9: Write Silver Delta table.

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target_full_name)
        )

        print(
            f"Successfully written: {target_full_name}"
        )

        processing_results.append({
            "table_name": target_table,
            "bronze_count": bronze_count,
            "silver_count": silver_count,
            "status": "SUCCESS"
        })

    except Exception as error:

        print(
            f"ERROR processing {source_table}: {str(error)}"
        )

        processing_results.append({
            "table_name": target_table,
            "bronze_count": 0,
            "silver_count": 0,
            "status": "FAILED"
        })

        raise


# ============================================================
# 10. FINAL PROCESSING SUMMARY
# ============================================================

print("\n\n======================================================")
print("       SILVER TRANSFORMATION SUMMARY")
print("======================================================")

for result in processing_results:

    print(
        f"Table: {result['table_name']} | "
        f"Bronze: {result['bronze_count']} | "
        f"Silver: {result['silver_count']} | "
        f"Status: {result['status']}"
    )

successful_tables = sum(
    1 for result in processing_results
    if result["status"] == "SUCCESS"
)

failed_tables = sum(
    1 for result in processing_results
    if result["status"] == "FAILED"
)

print("------------------------------------------------------")
print(f"Successfully processed : {successful_tables}")
print(f"Failed tables          : {failed_tables}")
print("======================================================")

print("Bronze to Silver transformation completed.")
