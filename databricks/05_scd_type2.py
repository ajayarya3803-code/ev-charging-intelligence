
# ============================================================
# EV CHARGING & FLEET INTELLIGENCE PLATFORM
# Notebook: 05_scd_type2.py
# Purpose: Customer Historical Change Tracking
# Technology: PySpark, Delta Lake MERGE
# ============================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable


# ============================================================
# 1. CONFIGURATION
# ============================================================

CATALOG = "dbw_ev_charging_dev"

SILVER_SCHEMA = "silver"

SOURCE_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.customers"

TARGET_TABLE = (
    f"{CATALOG}.{SILVER_SCHEMA}.dim_customer_scd2"
)

PRIMARY_KEY = "customer_id"

TRACKED_COLUMNS = [
    "customer_name",
    "email",
    "phone",
    "city"
]

ORDERING_COLUMNS = [
    "updated_at",
    "created_at"
]

print("Starting Customer SCD Type 2 processing")


# ============================================================
# 2. READ SILVER CUSTOMER DATA
# ============================================================

source_df = spark.table(SOURCE_TABLE)

print(f"Source table: {SOURCE_TABLE}")

# Validate required columns.

required_columns = [
    PRIMARY_KEY
] + TRACKED_COLUMNS

missing_columns = [
    column
    for column in required_columns
    if column not in source_df.columns
]

if missing_columns:

    raise ValueError(
        f"Missing required customer columns: {missing_columns}"
    )

source_df = source_df.filter(
    F.col(PRIMARY_KEY).isNotNull()
)


# ============================================================
# 3. DEDUPLICATE CUSTOMER RECORDS
# ============================================================

ordering_column = next(
    (
        column for column in ORDERING_COLUMNS
        if column in source_df.columns
    ),
    None
)

if ordering_column:

    window_spec = (
        Window
        .partitionBy(PRIMARY_KEY)
        .orderBy(
            F.col(ordering_column).desc_nulls_last()
        )
    )

    source_df = (
        source_df
        .withColumn(
            "_row_number",
            F.row_number().over(window_spec)
        )
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

else:

    source_df = source_df.dropDuplicates(
        [PRIMARY_KEY]
    )


# ============================================================
# 4. PREPARE CUSTOMER SOURCE DATA
# ============================================================

source_df = source_df.select(
    *required_columns
)

source_df = (
    source_df
    .withColumn(
        "effective_start_date",
        F.current_timestamp()
    )
    .withColumn(
        "effective_end_date",
        F.lit(None).cast("timestamp")
    )
    .withColumn(
        "is_current",
        F.lit(True)
    )
)

# Generate a deterministic surrogate key for each version.

source_df = source_df.withColumn(
    "customer_sk",
    F.sha2(
        F.concat_ws(
            "||",
            F.col("customer_id").cast("string"),
            F.date_format(
                F.col("effective_start_date"),
                "yyyy-MM-dd HH:mm:ss.SSSSSS"
            )
        ),
        256
    )
)

print(
    f"Prepared customer records: {source_df.count()}"
)


# ============================================================
# 5. INITIALIZE SCD TYPE 2 TABLE
# ============================================================

if not spark.catalog.tableExists(TARGET_TABLE):

    (
        source_df.select(
            "customer_sk",
            "customer_id",
            "customer_name",
            "email",
            "phone",
            "city",
            "effective_start_date",
            "effective_end_date",
            "is_current"
        )
        .write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(TARGET_TABLE)
    )

    print(
        f"Initial SCD Type 2 table created: {TARGET_TABLE}"
    )

    print(
        f"Initial customer records loaded: {source_df.count()}"
    )

else:

    # ========================================================
    # 6. READ EXISTING CURRENT CUSTOMER RECORDS
    # ========================================================

    target_df = spark.table(TARGET_TABLE)

    current_df = (
        target_df
        .filter(F.col("is_current") == True)
        .select(
            "customer_id",
            *[
                F.col(column).alias(
                    f"target_{column}"
                )
                for column in TRACKED_COLUMNS
            ]
        )
    )

    print(
        f"Existing current customers: {current_df.count()}"
    )


    # ========================================================
    # 7. IDENTIFY NEW AND CHANGED CUSTOMERS
    # ========================================================

    comparison_df = source_df.alias("source").join(
        current_df.alias("target"),
        on=PRIMARY_KEY,
        how="left"
    )

    # Identify changes in tracked attributes.

    change_conditions = [
        ~F.col(column).eqNullSafe(
            F.col(f"target_{column}")
        )
        for column in TRACKED_COLUMNS
    ]

    any_change = change_conditions[0]

    for condition in change_conditions[1:]:

        any_change = any_change | condition

    changed_customers = (
        comparison_df
        .filter(
            F.col("target.target_customer_name").isNotNull()
            | F.col("target.target_email").isNotNull()
            | F.col("target.target_phone").isNotNull()
            | F.col("target.target_city").isNotNull()
        )
    )

    # Determine existing customer keys independently
    # so customers with all-null tracked attributes
    # are also handled correctly.

    current_keys = (
        target_df
        .filter(F.col("is_current") == True)
        .select("customer_id")
        .distinct()
    )

    comparison_df = source_df.alias("source").join(
        current_df.alias("target"),
        on=PRIMARY_KEY,
        how="left"
    ).join(
        current_keys.alias("keys"),
        on=PRIMARY_KEY,
        how="left"
    )

    # New customers have no current dimension record.

    new_customers = comparison_df.filter(
        F.col("keys.customer_id").isNull()
    )

    # Existing customers whose tracked attributes changed.

    changed_customers = comparison_df.filter(
        F.col("keys.customer_id").isNotNull()
        & any_change
    )

    print(
        f"New customers: {new_customers.count()}"
    )

    print(
        f"Changed customers: {changed_customers.count()}"
    )


    # ========================================================
    # 8. PREPARE RECORDS TO EXPIRE
    # ========================================================

    expire_records = (
        changed_customers
        .select(
            F.col("customer_id").alias("merge_key"),
            F.lit("EXPIRE").alias("action"),
            F.lit(None).cast("string").alias("customer_sk"),
            F.col("customer_id"),
            *[
                F.col(column)
                for column in TRACKED_COLUMNS
            ],
            F.col("effective_start_date"),
            F.col("effective_end_date"),
            F.col("is_current")
        )
    )


    # ========================================================
    # 9. PREPARE NEW CUSTOMER VERSIONS
    # ========================================================

    insert_records = (
        changed_customers
        .unionByName(
            new_customers,
            allowMissingColumns=False
        )
        .select(
            F.lit(None)
            .cast(source_df.schema[PRIMARY_KEY].dataType)
            .alias("merge_key"),

            F.lit("INSERT").alias("action"),

            "customer_sk",
            "customer_id",
            *TRACKED_COLUMNS,
            "effective_start_date",
            "effective_end_date",
            "is_current"
        )
    )

    # Each changed customer produces:
    # 1. An expiration record for the old version.
    # 2. An insertion record for the new version.
    #
    # New customers produce only an insertion record.

    staged_df = expire_records.unionByName(
        insert_records
    )

    print(
        f"Total staged SCD records: {staged_df.count()}"
    )


    # ========================================================
    # 10. EXECUTE SCD TYPE 2 DELTA MERGE
    # ========================================================

    delta_target = DeltaTable.forName(
        spark,
        TARGET_TABLE
    )

    (
        delta_target.alias("target")
        .merge(
            staged_df.alias("source"),
            """
            target.customer_id = source.merge_key
            AND target.is_current = true
            """
        )
        .whenMatchedUpdate(
            condition="source.action = 'EXPIRE'",
            set={
                "effective_end_date": "current_timestamp()",
                "is_current": "false"
            }
        )
        .whenNotMatchedInsert(
            condition="source.action = 'INSERT'",
            values={
                "customer_sk": "source.customer_sk",
                "customer_id": "source.customer_id",
                "customer_name": "source.customer_name",
                "email": "source.email",
                "phone": "source.phone",
                "city": "source.city",
                "effective_start_date": "source.effective_start_date",
                "effective_end_date": "source.effective_end_date",
                "is_current": "source.is_current"
            }
        )
        .execute()
    )


# ============================================================
# 11. SCD TYPE 2 DATA QUALITY VALIDATION
# ============================================================

scd_df = spark.table(TARGET_TABLE)

total_records = scd_df.count()

current_records = (
    scd_df
    .filter(F.col("is_current") == True)
    .count()
)

historical_records = (
    scd_df
    .filter(F.col("is_current") == False)
    .count()
)

duplicate_current_records = (
    scd_df
    .filter(F.col("is_current") == True)
    .groupBy("customer_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

invalid_date_records = (
    scd_df
    .filter(
        F.col("effective_end_date").isNotNull()
        & (
            F.col("effective_end_date")
            < F.col("effective_start_date")
        )
    )
    .count()
)

print("\n==============================================")
print("CUSTOMER SCD TYPE 2 VALIDATION")
print("==============================================")

print(f"Total records       : {total_records}")
print(f"Current records     : {current_records}")
print(f"Historical records  : {historical_records}")

print(
    f"Duplicate current keys: {duplicate_current_records}"
)

print(
    f"Invalid date records  : {invalid_date_records}"
)

if duplicate_current_records > 0:

    raise ValueError(
        "SCD Type 2 validation failed: "
        "Multiple current records found for a customer."
    )

if invalid_date_records > 0:

    raise ValueError(
        "SCD Type 2 validation failed: "
        "Invalid effective date ranges found."
    )


# ============================================================
# 12. DISPLAY CUSTOMER HISTORY
# ============================================================

print("\nCustomer historical records:")

(
    scd_df
    .orderBy(
        "customer_id",
        "effective_start_date"
    )
    .show(50, truncate=False)
)


# ============================================================
# 13. FINAL SUMMARY
# ============================================================

print("\n==============================================")
print("SCD TYPE 2 PROCESSING COMPLETED")
print("==============================================")

print(f"Source table : {SOURCE_TABLE}")
print(f"Target table : {TARGET_TABLE}")

print(f"Total records      : {total_records}")
print(f"Current versions   : {current_records}")
print(f"Historical versions: {historical_records}")

print("==============================================")

