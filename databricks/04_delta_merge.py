
# ============================================================
# EV CHARGING & FLEET INTELLIGENCE PLATFORM
# Notebook: 04_delta_merge.py
# Layer: Bronze -> Silver
# Technology: PySpark, Delta Lake MERGE
# ============================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
import re


# ============================================================
# 1. CONFIGURATION
# ============================================================

CATALOG = "dbw_ev_charging_dev"

BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"

BRONZE_DATABASE = f"{CATALOG}.{BRONZE_SCHEMA}"
SILVER_DATABASE = f"{CATALOG}.{SILVER_SCHEMA}"

spark.sql(f"USE CATALOG `{CATALOG}`")

TABLE_CONFIG = {
    "customers": "customer_id",
    "vehicles": "vehicle_id",
    "charging_stations": "station_id",
    "charging_sessions": "session_id",
    "transactions": "transaction_id"
}

ORDERING_COLUMNS = [
    "updated_at",
    "transaction_timestamp",
    "created_at",
    "ingestion_timestamp",
    "ingested_at",
    "_ingested_at"
]

print("Starting Delta MERGE processing")


# ============================================================
# 2. HELPER FUNCTIONS
# ============================================================

def normalize_name(name):

    name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)
    name = re.sub(r"[^a-zA-Z0-9]+", "_", name)
    name = re.sub(r"_+", "_", name)

    return name.strip("_").lower()


def deduplicate_source(df, primary_key):

    ordering_column = next(
        (
            column for column in ORDERING_COLUMNS
            if column in df.columns
        ),
        None
    )

    if ordering_column:

        window_spec = (
            Window
            .partitionBy(primary_key)
            .orderBy(
                F.col(ordering_column).desc_nulls_last()
            )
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

    return df


def get_merge_condition(primary_key):

    return f"target.`{primary_key}` = source.`{primary_key}`"


# ============================================================
# 3. PROCESS EACH OPERATIONAL TABLE
# ============================================================

merge_results = []

for table_name, primary_key in TABLE_CONFIG.items():

    print("\n==============================================")
    print(f"Processing: {table_name}")
    print("==============================================")

    source_table = f"{BRONZE_DATABASE}.{table_name}"
    target_table = f"{SILVER_DATABASE}.{table_name}"

    # --------------------------------------------------------
    # Step 1: Read Bronze source
    # --------------------------------------------------------

    source_df = spark.table(source_table)

    # --------------------------------------------------------
    # Step 2: Standardize column names
    # --------------------------------------------------------

    original_columns = source_df.columns
    normalized_columns = [
        normalize_name(column)
        for column in original_columns
    ]

    if len(normalized_columns) != len(set(normalized_columns)):
        raise ValueError(
            f"Duplicate columns after normalization: {table_name}"
        )

    for old_name, new_name in zip(
        original_columns, normalized_columns
    ):

        if old_name != new_name:
            source_df = source_df.withColumnRenamed(
                old_name, new_name
            )

    # --------------------------------------------------------
    # Step 3: Validate primary key
    # --------------------------------------------------------

    if primary_key not in source_df.columns:
        raise ValueError(
            f"Primary key {primary_key} missing in {table_name}"
        )

    source_df = source_df.filter(
        F.col(primary_key).isNotNull()
    )

    # --------------------------------------------------------
    # Step 4: Deduplicate source records
    # --------------------------------------------------------

    source_df = deduplicate_source(
        source_df,
        primary_key
    )

    source_df = source_df.withColumn(
        "silver_processed_at",
        F.current_timestamp()
    )

    source_count = source_df.count()

    # --------------------------------------------------------
    # Step 5: Initial load if Silver table does not exist
    # --------------------------------------------------------

    if not spark.catalog.tableExists(target_table):

        (
            source_df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(target_table)
        )

        print(
            f"Initial load completed for {table_name}: "
            f"{source_count} records"
        )

        merge_results.append(
            (table_name, source_count, "INITIAL_LOAD")
        )

        continue

    # --------------------------------------------------------
    # Step 6: Validate source and target schemas
    # --------------------------------------------------------

    target_df = spark.table(target_table)

    source_schema = {
        field.name: field.dataType
        for field in source_df.schema.fields
    }

    target_schema = {
        field.name: field.dataType
        for field in target_df.schema.fields
    }

    if source_schema != target_schema:

        raise ValueError(
            f"Schema mismatch for {table_name}. "
            "Source and target columns/types must match. "
            f"Source: {source_schema}. "
            f"Target: {target_schema}"
        )

    # --------------------------------------------------------
    # Step 7: Perform Delta MERGE
    # --------------------------------------------------------

    delta_table = DeltaTable.forName(
        spark,
        target_table
    )

    merge_condition = get_merge_condition(
        primary_key
    )

    (
        delta_table.alias("target")
        .merge(
            source_df.alias("source"),
            merge_condition
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    # --------------------------------------------------------
    # Step 8: Capture merge metrics
    # --------------------------------------------------------

    history = (
        delta_table.history(1)
        .select("operationMetrics")
        .first()
    )

    metrics = history["operationMetrics"] or {}

    inserted = int(
        metrics.get("numTargetRowsInserted", 0)
    )

    updated = int(
        metrics.get("numTargetRowsUpdated", 0)
    )

    print(f"Source records : {source_count}")
    print(f"Inserted       : {inserted}")
    print(f"Updated        : {updated}")

    merge_results.append(
        (
            table_name,
            source_count,
            f"MERGED - Inserted: {inserted}, Updated: {updated}"
        )
    )


# ============================================================
# 4. FINAL MERGE SUMMARY
# ============================================================

print("\n==============================================")
print("DELTA MERGE SUMMARY")
print("==============================================")

for table_name, count, status in merge_results:

    print(
        f"Table: {table_name} | "
        f"Source Records: {count} | "
        f"Status: {status}"
    )

print("==============================================")
print("Delta MERGE processing completed successfully.")

