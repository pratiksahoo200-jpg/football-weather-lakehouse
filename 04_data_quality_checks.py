# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Data Quality Checks (Pipeline Gate)
# MAGIC
# MAGIC Runs 7 dynamic PySpark and SQL invariants against Silver and Gold tables at the end of `football_weather_pipeline`. Raises an `AssertionError` to fail the Databricks Job loudly if any check breaks—preventing bad data from silently reaching the AI/BI Dashboard.
# MAGIC
# MAGIC **Inputs:** `silver.matches`, `gold.fact_matches`, `gold.dim_date`, `gold.agg_weather_impact`.
# MAGIC **Checks:** Non-empty fact table, Silver-to-Gold row parity, unique `match_id`, zero missing/`Unknown` weather rows, zero orphan `date_key` joins, valid lowercase `match_result` values, and summary mart reconciliation.

# COMMAND ----------

# 04_data_quality_checks — fail the Job loudly if any Gold invariant breaks
silver_matches = spark.table("football_weather.silver.matches").count()
gold_matches = spark.table("football_weather.gold.fact_matches").count()
distinct_ids = spark.sql(
    "SELECT COUNT(DISTINCT match_id) FROM football_weather.gold.fact_matches"
).collect()[0][0]
unknown_weather = spark.sql(
    "SELECT COUNT(*) FROM football_weather.gold.fact_matches "
    "WHERE weather_category IS NULL OR weather_category = 'Unknown'"
).collect()[0][0]
orphan_dates = spark.sql(
    "SELECT COUNT(*) FROM football_weather.gold.fact_matches f "
    "LEFT JOIN football_weather.gold.dim_date d ON f.date_key = d.date_key "
    "WHERE d.date_key IS NULL"
).collect()[0][0]
bad_results = spark.sql(
    "SELECT COUNT(*) FROM football_weather.gold.fact_matches "
    "WHERE match_result IS NULL OR match_result NOT IN ('home', 'draw', 'away')"
).collect()[0][0]
agg_total = spark.sql(
    "SELECT SUM(total_matches) FROM football_weather.gold.agg_weather_impact"
).collect()[0][0]

checks = {
    "gold_matches > 0": gold_matches > 0,
    "silver == gold row count": silver_matches == gold_matches,
    "no duplicate match_id": gold_matches == distinct_ids,
    "no missing weather": unknown_weather == 0,
    "no orphan date_key": orphan_dates == 0,
    "valid lowercase match_result": bad_results == 0,
    "agg_weather_impact matches fact_matches": agg_total == gold_matches,
}

for name, passed in checks.items():
    print(f"[{'PASS' if passed else 'FAIL'}] {name}")

failed = [name for name, passed in checks.items() if not passed]
assert not failed, f"Data quality checks failed: {failed}"
print(f"All checks passed across {gold_matches:,} matches.")