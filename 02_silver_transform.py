# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver Layer Transformations (Cleaning, Parsing & Deduplication)
# MAGIC
# MAGIC Parses nested raw JSON from Bronze Delta tables into typed, deduplicated Silver tables, normalizes URL-encoded city filenames (`%20` → space), derives deterministic SHA-256 `match_id` keys, and verifies 100% match-to-weather and coordinate coverage.
# MAGIC
# MAGIC **Inputs:** `bronze.raw_weather`, `bronze.raw_geocoding`, `bronze.raw_matches`, and `extraction/team_city_map.py`.
# MAGIC **Outputs:** `silver.weather` (6,962 rows / 88 cities), `silver.team_city_map` (106 clubs), `silver.geocoding` (88 cities), `silver.matches` (7,210 unique matches).

# COMMAND ----------

# DBTITLE 1,Spot-Check URL-Encoded Weather Filenames
# MAGIC %sql
# MAGIC SELECT DISTINCT _source_file
# MAGIC FROM football_weather.bronze.raw_weather
# MAGIC WHERE _source_file LIKE '%20%'
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC Normalizes filenames like La%20Spezia.json into "La Spezia" using REPLACE(..., '%20', ' '), recovering 380 matches that would otherwise fail the city join. Uses TRY_CAST so unexpected strings become NULL instead of crashing the batch.

# COMMAND ----------

# DBTITLE 1,Type-Cast Weather & Decode City Filenames
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW v_weather_typed AS
# MAGIC SELECT
# MAGIC     TRIM(REPLACE(REGEXP_REPLACE(_source_file, '\\.json$', ''), '%20', ' ')) AS city,
# MAGIC     TRY_CAST(date AS DATE) AS date,
# MAGIC     TRY_CAST(precipitation_hours AS DOUBLE) AS precipitation_hours,
# MAGIC     TRY_CAST(precipitation_sum AS DOUBLE) AS precipitation_sum,
# MAGIC     TRY_CAST(rain_sum AS DOUBLE) AS rain_sum,
# MAGIC     TRY_CAST(snowfall_sum AS DOUBLE) AS snowfall_sum,
# MAGIC     TRY_CAST(temperature_2m_max AS DOUBLE) AS temperature_2m_max,
# MAGIC     TRY_CAST(temperature_2m_min AS DOUBLE) AS temperature_2m_min,
# MAGIC     TRY_CAST(weather_code AS INT) AS weather_code,
# MAGIC     TRY_CAST(wind_gusts_10m_max AS DOUBLE) AS wind_gusts_10m_max,
# MAGIC     TRY_CAST(wind_speed_10m_max AS DOUBLE) AS wind_speed_10m_max,
# MAGIC     _source_file,
# MAGIC     _ingested_at
# MAGIC FROM football_weather.bronze.raw_weather;

# COMMAND ----------

# MAGIC %md
# MAGIC Computes daily avg_temp and flags is_rainy_day whenever rain_sum or precipitation_sum > 0. Because snowfall contributes to precipitation_sum, snowy days are flagged TRUE here and separated first in Gold.

# COMMAND ----------

# DBTITLE 1,Derive Weather Features (avg_temp & is_rainy_day)
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW v_weather_enriched AS
# MAGIC SELECT
# MAGIC     *,
# MAGIC     ROUND((temperature_2m_max + temperature_2m_min) / 2, 2) AS avg_temp,
# MAGIC     CASE
# MAGIC         WHEN COALESCE(rain_sum, 0) > 0
# MAGIC           OR COALESCE(precipitation_sum, 0) > 0
# MAGIC         THEN TRUE
# MAGIC         ELSE FALSE
# MAGIC     END AS is_rainy_day
# MAGIC FROM v_weather_typed;
# MAGIC
# MAGIC SELECT *
# MAGIC FROM v_weather_enriched
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC Drops null keys and keeps the latest ingested row per (city, date) using QUALIFY ROW_NUMBER().

# COMMAND ----------

# DBTITLE 1,Build Deduplicated silver.weather Table
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE football_weather.silver.weather AS
# MAGIC SELECT *
# MAGIC FROM v_weather_enriched
# MAGIC WHERE city IS NOT NULL
# MAGIC   AND date IS NOT NULL
# MAGIC QUALIFY ROW_NUMBER() OVER (
# MAGIC     PARTITION BY city, date
# MAGIC     ORDER BY _ingested_at DESC
# MAGIC ) = 1;

# COMMAND ----------

# DBTITLE 1,Verify silver.weather Counts
# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS silver_rows,
# MAGIC   COUNT(DISTINCT city) AS cities,
# MAGIC   SUM(CASE WHEN is_rainy_day THEN 1 ELSE 0 END) AS rainy_rows
# MAGIC FROM football_weather.silver.weather;

# COMMAND ----------

# DBTITLE 1,Load Team-to-City Mapping Table
import sys
from pathlib import Path

extraction_folder = Path.cwd().parent / "extraction"
sys.path.insert(0, str(extraction_folder))

from team_city_map import TEAM_CITY_MAP

rows = [(team.strip(), city.strip()) for team, city in TEAM_CITY_MAP.items()]
team_city_df = spark.createDataFrame(rows, schema=["team_name", "city"])

team_city_df.write.mode("overwrite").saveAsTable("football_weather.silver.team_city_map")


print(f"Loaded {len(rows)} team-to-city mappings")

# COMMAND ----------

# DBTITLE 1,Unpack Nested Geocoding JSON
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW v_geocoding_unpacked AS
# MAGIC SELECT
# MAGIC     TRIM(COALESCE(coord.city, city_key)) AS city,
# MAGIC     coord.latitude,
# MAGIC     coord.longitude,
# MAGIC     _source_file,
# MAGIC     _ingested_at
# MAGIC FROM football_weather.bronze.raw_geocoding
# MAGIC LATERAL VIEW EXPLODE(
# MAGIC     FROM_JSON(
# MAGIC         raw_json,
# MAGIC         'MAP<STRING, STRUCT<city: STRING, latitude: DOUBLE, longitude: DOUBLE>>'
# MAGIC     )
# MAGIC ) t AS city_key, coord;
# MAGIC
# MAGIC SELECT *
# MAGIC FROM v_geocoding_unpacked
# MAGIC LIMIT 5;

# COMMAND ----------

# DBTITLE 1,Build & Verify silver.geocoding
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE football_weather.silver.geocoding AS
# MAGIC SELECT *
# MAGIC FROM v_geocoding_unpacked
# MAGIC WHERE city IS NOT NULL
# MAGIC   AND latitude IS NOT NULL
# MAGIC   AND longitude IS NOT NULL
# MAGIC QUALIFY ROW_NUMBER() OVER (
# MAGIC     PARTITION BY city
# MAGIC     ORDER BY _ingested_at DESC
# MAGIC ) = 1;
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS city_count,
# MAGIC     COUNT(DISTINCT city) AS distinct_cities
# MAGIC FROM football_weather.silver.geocoding;

# COMMAND ----------

# MAGIC %md
# MAGIC Uses LATERAL VIEW EXPLODE with TRY_ELEMENT_AT (1-based in Spark SQL) so empty score arrays return NULL rather than failing.

# COMMAND ----------

# DBTITLE 1,Unpack Nested Match JSON Files
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW v_matches_unpacked AS
# MAGIC SELECT
# MAGIC     SPLIT_PART(`_source_file`, '_', 1) AS league_code,
# MAGIC     REGEXP_REPLACE(SPLIT_PART(_source_file, '_', 2), '\\.json$', '') AS season,
# MAGIC     TRIM(m.round) AS match_round,
# MAGIC     TRY_CAST(m.date AS DATE) AS match_date,
# MAGIC     NULLIF(TRIM(m.time), '') AS kickoff_time,
# MAGIC     TRIM(m.team1) AS home_team,
# MAGIC     TRIM(m.team2) AS away_team,
# MAGIC     TRY_ELEMENT_AT(m.score.ft, 1) AS home_goals,
# MAGIC     TRY_ELEMENT_AT(m.score.ft, 2) AS away_goals,
# MAGIC     _source_file,
# MAGIC     _ingested_at
# MAGIC FROM football_weather.bronze.raw_matches
# MAGIC LATERAL VIEW EXPLODE(
# MAGIC     FROM_JSON(
# MAGIC         raw_json,
# MAGIC         'STRUCT<matches: ARRAY<STRUCT<round: STRING, date: STRING, time: STRING, team1: STRING, team2: STRING, score: STRUCT<ft: ARRAY<INT>>>>>'
# MAGIC     ).matches
# MAGIC ) t AS m;
# MAGIC
# MAGIC SELECT *
# MAGIC FROM v_matches_unpacked
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %md
# MAGIC Builds a deterministic SHA-256 match_id with CONCAT_WS('|', ...), maps league codes to readable names, drops unplayed/null-score rows, and deduplicates per match key.

# COMMAND ----------

# DBTITLE 1,Standardize, Generate Match IDs & Deduplicate
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW v_matches_deduped AS
# MAGIC SELECT
# MAGIC     SHA2(CONCAT_WS('|', league_code, season, CAST(match_date AS STRING), home_team, away_team), 256) AS match_id,
# MAGIC     league_code,
# MAGIC     CASE league_code
# MAGIC         WHEN 'en.1' THEN 'Premier League'
# MAGIC         WHEN 'es.1' THEN 'La Liga'
# MAGIC         WHEN 'it.1' THEN 'Serie A'
# MAGIC         WHEN 'de.1' THEN 'Bundesliga'
# MAGIC         ELSE league_code
# MAGIC     END AS league_name,
# MAGIC     season,
# MAGIC     match_round,
# MAGIC     match_date,
# MAGIC     kickoff_time,
# MAGIC     home_team,
# MAGIC     away_team,
# MAGIC     home_goals,
# MAGIC     away_goals,
# MAGIC     (home_goals + away_goals) AS total_goals,
# MAGIC     CASE
# MAGIC         WHEN home_goals > away_goals THEN 'home'
# MAGIC         WHEN home_goals < away_goals THEN 'away'
# MAGIC         ELSE 'draw'
# MAGIC     END AS match_result,
# MAGIC     _source_file,
# MAGIC     _ingested_at
# MAGIC FROM v_matches_unpacked
# MAGIC WHERE match_date IS NOT NULL
# MAGIC     AND home_team IS NOT NULL
# MAGIC     AND away_team IS NOT NULL
# MAGIC     AND home_goals IS NOT NULL
# MAGIC     AND away_goals IS NOT NULL
# MAGIC QUALIFY ROW_NUMBER() OVER (
# MAGIC     PARTITION BY league_code, season, match_date, home_team, away_team
# MAGIC     ORDER BY _ingested_at DESC
# MAGIC ) = 1;
# MAGIC
# MAGIC SELECT
# MAGIC     match_id,
# MAGIC     league_code,
# MAGIC     league_name,
# MAGIC     season,
# MAGIC     match_date,
# MAGIC     home_team,
# MAGIC     away_team,
# MAGIC     total_goals,
# MAGIC     match_result
# MAGIC FROM v_matches_deduped
# MAGIC LIMIT 5;

# COMMAND ----------

# DBTITLE 1,Build silver.matches with Home City
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE football_weather.silver.matches AS
# MAGIC SELECT
# MAGIC     m.*,
# MAGIC     tc.city AS home_city
# MAGIC FROM v_matches_deduped m
# MAGIC LEFT JOIN football_weather.silver.team_city_map tc
# MAGIC     ON m.home_team = tc.team_name;

# COMMAND ----------

# DBTITLE 1,Silver Layer Join & Coverage Audit
# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_matches,
# MAGIC   COUNT(DISTINCT m.match_id) AS distinct_matches,
# MAGIC   SUM(CASE WHEN m.home_city IS NULL THEN 1 ELSE 0 END) AS missing_city,
# MAGIC   SUM(CASE WHEN w.date IS NULL THEN 1 ELSE 0 END) AS missing_weather,
# MAGIC   SUM(CASE WHEN g.city IS NULL THEN 1 ELSE 0 END) AS missing_coords
# MAGIC FROM football_weather.silver.matches m
# MAGIC LEFT JOIN football_weather.silver.weather w
# MAGIC   ON m.home_city = w.city
# MAGIC   AND m.match_date = w.date
# MAGIC LEFT JOIN football_weather.silver.geocoding g
# MAGIC   ON m.home_city = g.city;