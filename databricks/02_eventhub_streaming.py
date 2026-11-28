
from pyspark.sql.functions import (
    col,
    from_json,
    current_timestamp,
    lit
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    DoubleType,
    IntegerType
)

# --------------------------------------------------
# 1. CONFIGURATION
# --------------------------------------------------

eventhub_namespace = "ev-charging-eventhub-dev"
eventhub_name = "ev-charging-telemetry"
consumer_group = "databricks-consumer"

secret_scope = "ev-charging-secrets"
secret_key = "ev-eventhub-listen-connection"

catalog = "dbw_ev_charging_dev"
schema = "bronze"

storage_account = "evchargingdatalake26"
container = "bronze"

target_table = f"{catalog}.{schema}.ev_telemetry"

checkpoint_path = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
    "checkpoints/ev-telemetry-stream"
)

# --------------------------------------------------
# 2. GET EVENT HUB CONNECTION STRING
# --------------------------------------------------

eventhub_connection_string = dbutils.secrets.get(
    scope=secret_scope,
    key=secret_key
)

# --------------------------------------------------
# 3. KAFKA CONNECTION CONFIGURATION
# --------------------------------------------------

kafka_options = {
    "kafka.bootstrap.servers":
        f"{eventhub_namespace}.servicebus.windows.net:9093",

    "kafka.security.protocol": "SASL_SSL",

    "kafka.sasl.mechanism": "PLAIN",

    "kafka.sasl.jaas.config": (
        'kafkashaded.org.apache.kafka.common.security.plain.'
        'PlainLoginModule required '
        'username="$ConnectionString" '
        f'password="{eventhub_connection_string}";'
    ),

    "subscribe": eventhub_name,

    "kafka.group.id": consumer_group
}

# --------------------------------------------------
# 4. READ EVENT HUB STREAM
# --------------------------------------------------

eventhub_stream = (
    spark.readStream
    .format("kafka")
    .options(**kafka_options)
    .option("startingOffsets", "latest")
    .option("maxOffsetsPerTrigger", 1000)
    .load()
)

# --------------------------------------------------
# 5. DEFINE TELEMETRY JSON SCHEMA
# --------------------------------------------------

telemetry_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("station_id", StringType(), True),
    StructField("vehicle_id", StringType(), True),
    StructField("event_timestamp", TimestampType(), True),
    StructField("power_kw", DoubleType(), True),
    StructField("voltage", DoubleType(), True),
    StructField("current_amp", DoubleType(), True),
    StructField("energy_delivered_kwh", DoubleType(), True),
    StructField("battery_percentage", IntegerType(), True),
    StructField("charging_status", StringType(), True)
])

# --------------------------------------------------
# 6. CONVERT KAFKA MESSAGES INTO STRUCTURED DATA
# --------------------------------------------------

parsed_stream = (
    eventhub_stream
    .select(
        col("value").cast("string").alias("telemetry_json")
    )
    .withColumn(
        "values",
        from_json(col("telemetry_json"), telemetry_schema)
    )
    .select("values.*")
)

# --------------------------------------------------
# 7. ADD INGESTION METADATA
# --------------------------------------------------

bronze_stream = (
    parsed_stream
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source", lit("Azure Event Hubs"))
)

# --------------------------------------------------
# 8. WRITE STREAM TO DELTA BRONZE TABLE
# --------------------------------------------------

streaming_query = (
    bronze_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(processingTime="10 seconds")
    .toTable(target_table)
)

print(f"Streaming started. Target table: {target_table}")

# Keep the streaming query running.
streaming_query.awaitTermination()
