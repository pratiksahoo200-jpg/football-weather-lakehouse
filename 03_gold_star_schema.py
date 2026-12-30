# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold Layer Star Schema & Analytics Marts
# MAGIC
# MAGIC Builds the Unity Catalog Star Schema (`dim_city`, `dim_team`, `dim_date`, and `fact_matches`) plus pre-aggregated summary tables (`agg_weather_impact` and `agg_league_weather`) for BI reporting.
# MAGIC
# MAGIC **Inputs:** `silver.matches`, `silver.weather`, `silver.geocoding`, `silver.team_city_map`.
# MAGIC **Outputs:** 3 dimension tables, `gold.fact_matches` (7,210 rows), and 2 summary tables.

# COMMAND ----------

# DBTITLE 1,Initialize Gold Schema
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS football_weather.gold;

# COMMAND ----------

# DBTITLE 1,Build dim_city
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE football_weather.gold.dim_city AS
# MAGIC SELECT
# MAGIC     city,
# MAGIC     latitude,
# MAGIC     longitude
# MAGIC FROM football_weather.silver.geocoding
# MAGIC ORDER BY city;

# COMMAND ----------

# DBTITLE 1,Build dim_team
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE football_weather.gold.dim_team AS
# MAGIC SELECT
# MAGIC     team_name,
# MAGIC     city AS home_city
# MAGIC FROM football_weather.silver.team_city_map
# MAGIC ORDER BY team_name;

# COMMAND ----------

# MAGIC %md
# MAGIC Creates an integer YYYYMMDD surrogate key (date_key) from match dates along with weekday/month/weekend attributes for time-based slicing.

# COMMAND ----------

# DBTITLE 1,Build dim_date
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE football_weather.gold.dim_date AS
# MAGIC SELECT DISTINCT
# MAGIC   CAST(DATE_FORMAT(match_date, 'yyyyMMdd') AS INT) AS date_key,
# MAGIC   match_date                                       AS date,
# MAGIC   DATE_FORMAT(match_date, 'E')                     AS day_of_week,
# MAGIC   MONTH(match_date)                                AS month,
# MAGIC   DATE_FORMAT(match_date, 'MMMM')                  AS month_name,
# MAGIC   YEAR(match_date)                                 AS year,
# MAGIC   DAYOFWEEK(match_date) IN (1, 7)                  AS is_weekend
# MAGIC FROM football_weather.silver.matches
# MAGIC ORDER BY date_key;

# COMMAND ----------

# DBTITLE 1,Verify Dimension Row Counts
# MAGIC %sql
# MAGIC SELECT 'dim_city' AS table_name, COUNT(*) AS row_count FROM football_weather.gold.dim_city
# MAGIC UNION ALL
# MAGIC SELECT 'dim_team' AS table_name, COUNT(*) AS row_count FROM football_weather.gold.dim_team
# MAGIC UNION ALL
# MAGIC SELECT 'dim_date' AS table_name, COUNT(*) AS row_count FROM football_weather.gold.dim_date;

# COMMAND ----------

# MAGIC %md
# MAGIC Joins matches to daily weather via LEFT JOIN so zero matches are dropped. Evaluates Snowy (snowfall_sum > 0) BEFORE Rainy so 328 snowy games are not absorbed into Rainy.

# COMMAND ----------

# DBTITLE 1,Build fact_matches & Weather Category
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE football_weather.gold.fact_matches AS
# MAGIC SELECT
# MAGIC     m.match_id,
# MAGIC     CAST(DATE_FORMAT(m.match_date, 'yyyyMMdd') AS INT) AS date_key,
# MAGIC     m.league_code,
# MAGIC     m.league_name,
# MAGIC     m.season,
# MAGIC     m.match_round,
# MAGIC     m.kickoff_time,
# MAGIC     m.home_team,
# MAGIC     m.away_team,
# MAGIC     m.home_city,
# MAGIC     m.home_goals,
# MAGIC     m.away_goals,
# MAGIC     m.total_goals,
# MAGIC     m.match_result,
# MAGIC     w.temperature_2m_max,
# MAGIC     w.temperature_2m_min,
# MAGIC     w.avg_temp,
# MAGIC     w.precipitation_sum,
# MAGIC     w.rain_sum,
# MAGIC     w.snowfall_sum,
# MAGIC     w.precipitation_hours,
# MAGIC     w.wind_speed_10m_max,
# MAGIC     w.wind_gusts_10m_max,
# MAGIC     w.weather_code,
# MAGIC     w.is_rainy_day,
# MAGIC     CASE
# MAGIC         WHEN w.date IS NULL THEN 'Unknown'
# MAGIC         WHEN COALESCE(w.snowfall_sum, 0) > 0 THEN 'Snowy'
# MAGIC         WHEN COALESCE(w.is_rainy_day, FALSE) THEN 'Rainy'
# MAGIC         ELSE 'Dry'
# MAGIC     END AS weather_category
# MAGIC FROM football_weather.silver.matches m
# MAGIC LEFT JOIN football_weather.silver.weather w
# MAGIC     ON m.home_city = w.city
# MAGIC     AND m.match_date = w.date;

# COMMAND ----------

# DBTITLE 1,Verify fact_matches Weather Split
# MAGIC %sql
# MAGIC SELECT
# MAGIC   weather_category,
# MAGIC   COUNT(*) AS matches
# MAGIC FROM football_weather.gold.fact_matches
# MAGIC GROUP BY weather_category
# MAGIC ORDER BY matches DESC;

# COMMAND ----------

# DBTITLE 1,Build Overall Summary (agg_weather_impact)
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE football_weather.gold.agg_weather_impact AS
# MAGIC SELECT
# MAGIC     weather_category,
# MAGIC     COUNT(*) AS total_matches,
# MAGIC     SUM(CASE WHEN match_result = 'home' THEN 1 ELSE 0 END) AS home_wins,
# MAGIC     SUM(CASE WHEN match_result = 'draw' THEN 1 ELSE 0 END) AS draws,
# MAGIC     SUM(CASE WHEN match_result = 'away' THEN 1 ELSE 0 END) AS away_wins,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN match_result = 'home' THEN 1 ELSE 0 END) / COUNT(*), 2) AS home_win_pct,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN match_result = 'draw' THEN 1 ELSE 0 END) / COUNT(*), 2) AS draw_pct,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN match_result = 'away' THEN 1 ELSE 0 END) / COUNT(*), 2) AS away_win_pct,
# MAGIC     ROUND(AVG(home_goals), 2) AS avg_home_goals,
# MAGIC     ROUND(AVG(away_goals), 2) AS avg_away_goals,
# MAGIC     ROUND(AVG(total_goals), 2) AS avg_total_goals,
# MAGIC     ROUND(AVG(avg_temp), 2) AS avg_temp_c
# MAGIC FROM football_weather.gold.fact_matches
# MAGIC GROUP BY weather_category
# MAGIC ORDER BY total_matches DESC;
# MAGIC
# MAGIC SELECT *
# MAGIC FROM football_weather.gold.agg_weather_impact
# MAGIC ORDER BY total_matches DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Breaks metrics down by league and weather to check for league-mix confounding (Simpson's paradox).

# COMMAND ----------

# DBTITLE 1,Build League × Weather Summary (agg_league_weather)
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE football_weather.gold.agg_league_weather AS
# MAGIC SELECT
# MAGIC   league_name,
# MAGIC   weather_category,
# MAGIC   COUNT(*) AS total_matches,
# MAGIC   SUM(CASE WHEN match_result = 'home' THEN 1 ELSE 0 END) AS home_wins,
# MAGIC   SUM(CASE WHEN match_result = 'draw' THEN 1 ELSE 0 END) AS draws,
# MAGIC   SUM(CASE WHEN match_result = 'away' THEN 1 ELSE 0 END) AS away_wins,
# MAGIC   ROUND(100.0 * SUM(CASE WHEN match_result = 'home' THEN 1 ELSE 0 END) / COUNT(*), 2) AS home_win_pct,
# MAGIC   ROUND(100.0 * SUM(CASE WHEN match_result = 'draw' THEN 1 ELSE 0 END) / COUNT(*), 2) AS draw_pct,
# MAGIC   ROUND(100.0 * SUM(CASE WHEN match_result = 'away' THEN 1 ELSE 0 END) / COUNT(*), 2) AS away_win_pct,
# MAGIC   ROUND(AVG(home_goals), 2) AS avg_home_goals,
# MAGIC   ROUND(AVG(away_goals), 2) AS avg_away_goals,
# MAGIC   ROUND(AVG(total_goals), 2) AS avg_total_goals,
# MAGIC   ROUND(AVG(avg_temp), 2) AS avg_temp_c
# MAGIC FROM football_weather.gold.fact_matches
# MAGIC GROUP BY league_name, weather_category
# MAGIC ORDER BY league_name, total_matches DESC;

# COMMAND ----------

# DBTITLE 1,Preview agg_league_weather
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM football_weather.gold.agg_league_weather
# MAGIC ORDER BY league_name, total_matches DESC;