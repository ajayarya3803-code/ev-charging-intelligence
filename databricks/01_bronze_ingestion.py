
from pyspark.sql.functions import current_timestamp, lit
from delta.tables import DeltaTable

# --------------------------------------------------
# 1. CONFIGURATION
# --------------------------------------------------

storage_account = "evchargingdatalake26"
container = "bronze"

catalog = "dbw_ev_charging_dev"
schema = "bronze"

secret_scope = "ev-charging-secrets"
secret_key = "ev-charging-sp-client-secret"

# Supply these as notebook parameters.
dbutils.widgets.text("tenant_id", "")
dbutils.widgets.text("client_id", "")

tenant_id = dbutils.widgets.get("tenant_id")
client_id = dbutils.widgets.get("client_id")

if not tenant_id or not client_id:
    raise ValueError("Please provide tenant_id and client_id notebook parameters.")

# Source tables
tables = [
    "customers",
    "vehicles",
    "charging_stations",
    "charging_sessions",
    "transactions"
]

# --------------------------------------------------
# 2. AZURE STORAGE AUTHENTICATION
# --------------------------------------------------

service_credential = dbutils.secrets.get(
    scope=secret_scope,
    key=secret_key
)

storage_endpoint = f"{storage_account}.dfs.core.windows.net"

spark.conf.set(
    f"fs.azure.account.auth.type.{storage_endpoint}",
    "OAuth"
)

spark.conf.set(
    f"fs.azure.account.oauth.provider.type.{storage_endpoint}",
    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
)

spark.conf.set(
    f"fs.azure.account.oauth2.client.id.{storage_endpoint}",
    client_id
)

spark.conf.set(
    f"fs.azure.account.oauth2.client.secret.{storage_endpoint}",
    service_credential
)

spark.conf.set(
    f"fs.azure.account.oauth2.client.endpoint.{storage_endpoint}",
    f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"
)

# --------------------------------------------------
# 3. SOURCE AND TARGET PATHS
# --------------------------------------------------

base_path = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
)

# Ensure the Bronze schema exists.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

# --------------------------------------------------
# 4. FIND LATEST SUCCESSFUL CSV FILE
# --------------------------------------------------

def get_latest_csv(table_name):

    table_path = f"{base_path}{table_name}/"

    files = dbutils.fs.ls(table_path)

    csv_files = [
        file for file in files
        if file.name.startswith(f"{table_name}_")
        and file.name.endswith(".csv")
        and file.size > 0
    ]

    if not csv_files:
        raise FileNotFoundError(
            f"No run-specific CSV files found for {table_name}"
        )

    latest_file = max(
        csv_files,
        key=lambda file: file.modificationTime
    )

    return latest_file.path

# --------------------------------------------------
# 5. READ CSV AND WRITE BRONZE DELTA TABLES
# --------------------------------------------------

def ingest_to_bronze(table_name):

    print(f"Starting ingestion for: {table_name}")

    source_file = get_latest_csv(table_name)

    print(f"Selected source file: {source_file}")

    df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .load(source_file)
    )

    # Add ingestion metadata.
    df = (
        df
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", lit(source_file))
    )

    target_table = f"{catalog}.{schema}.{table_name}"

    # Write as a permanent Delta table.
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    record_count = spark.table(target_table).count()

    print(
        f"Completed: {target_table} | "
        f"Records: {record_count}"
    )

    return record_count

# --------------------------------------------------
# 6. INGEST ALL SOURCE TABLES
# --------------------------------------------------

ingestion_summary = {}

for table in tables:

    count = ingest_to_bronze(table)

    ingestion_summary[table] = count

# --------------------------------------------------
# 7. DISPLAY INGESTION SUMMARY
# --------------------------------------------------

print("BRONZE INGESTION SUMMARY")

for table, count in ingestion_summary.items():

    print(f"{table}: {count} records")

total_records = sum(ingestion_summary.values())

print(f"Total records ingested: {total_records}")

# --------------------------------------------------
# 8. VERIFY BRONZE TABLES
# --------------------------------------------------

spark.sql(
    f"SHOW TABLES IN {catalog}.{schema}"
).show(truncate=False)
