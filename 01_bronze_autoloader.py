# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze Layer Ingestion (Auto Loader)
# MAGIC
# MAGIC Incrementally ingests raw European football match JSONs, Open-Meteo daily weather JSONs, and geocoding metadata from Unity Catalog Volumes into Bronze Delta tables using Databricks Auto Loader (`cloudFiles`) with `trigger(availableNow=True)`.
# MAGIC
# MAGIC **Prerequisites:** Unity Catalog catalog `football_weather` and landing volume `football_weather.bronze.raw_landing` (containing `matches/`, `geocoding/`, and `weather/` subfolders).
# MAGIC **Outputs:** `bronze.raw_matches` (20 files), `bronze.raw_geocoding` (1 file), `bronze.raw_weather` (6,962 daily rows across 88 files).

# COMMAND ----------

# DBTITLE 1,Initialize Schemas & Checkpoint Volume
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS football_weather.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS football_weather.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS football_weather.gold;
# MAGIC CREATE VOLUME IF NOT EXISTS football_weather.bronze.checkpoints;

# COMMAND ----------

# DBTITLE 1,Configuration & Pre-Flight Check
from pyspark.sql.functions import col, current_timestamp
VOLUME_BASE = "/Volumes/football_weather/bronze/raw_landing"
CKPT_BASE = "/Volumes/football_weather/bronze/checkpoints"

for folder in ["matches", "geocoding", "weather"]:
    files = dbutils.fs.ls(f"{VOLUME_BASE}/{folder}")
    print(f"{folder}: {len(files)} files")

# COMMAND ----------

# MAGIC %md
# MAGIC Reads each season/league match JSON file as a single raw text row (wholetext=true) to preserve nested structures untouched for Silver parsing.

# COMMAND ----------

# DBTITLE 1,Ingest Raw Matches (JSON as Whole Text)
matches_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "text")
    .option("wholetext", "true")
    .option("cloudFiles.schemaLocation", f"{CKPT_BASE}/schemas/matches")
    .load(f"{VOLUME_BASE}/matches")
    .select(
        col("value").alias("raw_json"),
        col("_metadata.file_name").alias("_source_file"),
        col("_metadata.file_path").alias("_source_path"),
        current_timestamp().alias("_ingested_at"),
    )
)

q_matches = (
    matches_df.writeStream
    .option("checkpointLocation", f"{CKPT_BASE}/streams/matches")
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable("football_weather.bronze.raw_matches")
)
q_matches.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC Reads the single geocoding lookup JSON file as raw text alongside lineage metadata (_source_file, _source_path, _ingested_at).

# COMMAND ----------

# DBTITLE 1,Ingest Raw Geocoding (JSON as Whole Text)
geocoding_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "text")
    .option("wholetext", "true")
    .option("cloudFiles.schemaLocation", f"{CKPT_BASE}/schemas/geocoding")
    .load(f"{VOLUME_BASE}/geocoding")
    .select(
        col("value").alias("raw_json"),
        col("_metadata.file_name").alias("_source_file"),
        col("_metadata.file_path").alias("_source_path"),
        current_timestamp().alias("_ingested_at"),
    )
)

q_geocoding = (
    geocoding_df.writeStream
    .option("checkpointLocation", f"{CKPT_BASE}/streams/geocoding")
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable("football_weather.bronze.raw_geocoding")
)
q_geocoding.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC Reads multi-line daily weather JSONs directly into string columns (Bronze schema-on-read) while capturing unexpected fields in _rescued_data.

# COMMAND ----------

# DBTITLE 1,Ingest Raw Weather (Multi-line JSON)
weather_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiLine", "true")
    .option("cloudFiles.schemaLocation", f"{CKPT_BASE}/schemas/weather")
    .load(f"{VOLUME_BASE}/weather")
    .withColumn("_source_file", col("_metadata.file_name"))
    .withColumn("_source_path", col("_metadata.file_path"))
    .withColumn("_ingested_at", current_timestamp())
)

q_weather = (
    weather_df.writeStream
    .option("checkpointLocation", f"{CKPT_BASE}/streams/weather")
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable("football_weather.bronze.raw_weather")
)
q_weather.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC Reconciliation check confirming expected file/row counts landed in each Bronze Delta table.

# COMMAND ----------

# DBTITLE 1,Verify Bronze Row Counts
# MAGIC %sql
# MAGIC SELECT 'raw_matches' AS table_name, COUNT(*) AS row_count FROM football_weather.bronze.raw_matches
# MAGIC UNION ALL
# MAGIC SELECT 'raw_geocoding', COUNT(*) FROM football_weather.bronze.raw_geocoding
# MAGIC UNION ALL
# MAGIC SELECT 'raw_weather', COUNT(*) FROM football_weather.bronze.raw_weather;

# COMMAND ----------

# DBTITLE 1,Sample Output Preview (raw_weather)
# MAGIC %sql
# MAGIC SELECT * FROM football_weather.bronze.raw_weather LIMIT 5;