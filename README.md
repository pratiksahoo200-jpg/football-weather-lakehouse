# European Football & Weather Impact — Databricks Lakehouse Pipeline

An end-to-end **Databricks Medallion Architecture** data engineering project that extracts European football match results (`openfootball/football.json`) alongside Open-Meteo daily archive weather and geocoding data, uploads raw JSONs to Unity Catalog Volumes, processes them into a Unity Catalog Star Schema, validates invariants with automated data quality checks, and visualizes findings in a 3-page AI/BI Dashboard.

## Architecture

```mermaid
flowchart LR
    A[Local Extraction<br/>extraction/*.py<br/>OpenFootball + Open-Meteo] --> B[UC Volume Landing<br/>upload_to_volume.py]
    B --> C[Bronze Layer<br/>01_bronze_autoloader.py<br/>Auto Loader]
    C --> D[Silver Layer<br/>02_silver_transform.py<br/>Dedup, URL Decode, Type Cast]
    D --> E[Gold Star Schema<br/>03_gold_star_schema.py<br/>3 Dims + Fact + Aggs]
    E --> F[Quality Gate<br/>04_data_quality_checks.py<br/>7 Dynamic Assertions]
    F --> G[3-Page AI/BI Dashboard<br/>Overview · Deep Dive · Clubs]
```

All four Databricks notebooks are chained sequentially in the **`football_weather_pipeline`** Databricks Job on Serverless compute (total run duration: **2m 4s**, passing all automated checks: `bronze_ingest` 47s → `silver_transform` 38s → `gold_star_schema` 27s → `data_quality_checks` 9s).

![Databricks Job Pipeline DAG](images/pipeline_dag.jpg)

## Dataset Scope

| Layer | Table | Rows | Grain / Purpose |
| :--- | :--- | :---: | :--- |
| Bronze | `football_weather.bronze.raw_matches` | 20 | Raw whole-text league/season match JSON files (2020–21 to 2024–25) |
| Bronze | `football_weather.bronze.raw_geocoding` | 1 | Raw whole-text city coordinates JSON file |
| Bronze | `football_weather.bronze.raw_weather` | 6,962 | Multi-line daily weather JSON rows (88 city files) |
| Silver | `football_weather.silver.matches` | 7,210 | Deduplicated matches (4 leagues, 2020–21 to 2024–25) |
| Silver | `football_weather.silver.weather` | 6,962 | Daily host-city weather metrics (88 cities, 3,795 rainy days) |
| Silver | `football_weather.silver.geocoding` | 88 | Host-city latitude/longitude coordinates |
| Silver | `football_weather.silver.team_city_map` | 106 | Club-to-home-city lookup (loaded from `extraction/team_city_map.py`) |
| Gold | `football_weather.gold.dim_city` | 88 | Host-city dimension |
| Gold | `football_weather.gold.dim_team` | 106 | Club dimension |
| Gold | `football_weather.gold.dim_date` | 903 | Calendar dimension (`date_key` = `YYYYMMDD` integer) |
| Gold | `football_weather.gold.fact_matches` | 7,210 | Match facts + weather metrics + `weather_category` |
| Gold | `football_weather.gold.agg_weather_impact` | 3 | Overall outcome % and goal averages by condition |
| Gold | `football_weather.gold.agg_league_weather` | 12 | League × weather breakdown (confounding check) |

Leagues covered: **Bundesliga** (`de.1`), **La Liga** (`es.1`), **Premier League** (`en.1`), and **Serie A** (`it.1`) — average **2.82** goals/match overall; **54.4%** wet matches including rain and snow. *(Note: `extraction/extract_matches.py` also includes `2025-26` for future extraction; the ingested Bronze/Silver/Gold snapshot analyzed here covers the 5 completed seasons `2020-21` through `2024-25`.)*

## Key Engineering Decisions & Bugs Caught

* **Recovered 380 missing matches from URL-encoded `%20` city spaces:** Six weather files contained URL-encoded spaces (`La%20Spezia.json`, `Las%20Palmas.json`, `San%20Sebastián.json`, `West%20Bromwich.json`, `Palma%20de%20Mallorca.json`, `Newcastle%20upon%20Tyne.json`). Normalizing with `REPLACE(..., '%20', ' ')` closed the join gap from `380` missing weather rows to `0` without dropping any matches.
* **Ordered `Snowy` before `Rainy` in `CASE WHEN`:** Because snowfall contributes to `precipitation_sum` and sets `is_rainy_day = TRUE`, checking `Rainy` first would have absorbed all `328` snowy games. Evaluating `snowfall_sum > 0` first preserved `Snowy` as its own bucket (avg temperature **2.58°C** vs. **11.90°C** Rainy / **12.26°C** Dry).
* **Explicit geocoding overrides:** Hardcoded verified coordinates in `extraction/extract_geocoding.py` for 4 cities (`Venice`, `Palma de Mallorca`, `San Sebastián`, `Villarreal`) where the geocoding API returned mismatched locations.
* **Deterministic keys & safe JSON parsing:** Uses `TRY_CAST` and 1-based `TRY_ELEMENT_AT` in Spark SQL to handle malformed values or missing score arrays without crashing the batch, `SHA2(CONCAT_WS('|', ...), 256)` for reproducible `match_id` keys, and `QUALIFY ROW_NUMBER()` for deduplication.
* **Dynamic SQL data quality gate (`04_data_quality_checks.py`):** Fails the Job loudly via `AssertionError` if any of 7 invariants break—`gold_matches > 0`, `silver == gold` row count, unique `match_id`, zero `Unknown` weather rows, zero orphan `date_key` joins, valid lowercase `match_result` values (`'home'`, `'draw'`, `'away'`), and `agg_weather_impact` totals matching `fact_matches`.
* **Managed Unity Catalog Delta tables:** Kept all Bronze, Silver, and Gold tables inside Unity Catalog cloud storage instead of adding external S3 IAM plumbing, using Serverless compute across both ETL tasks and the BI warehouse.

## Key Analytical Findings

### Overall Weather Impact (`gold.agg_weather_impact`)

| Weather | Matches | Home Win % | Draw % | Away Win % | Avg Home Goals | Avg Away Goals | Avg Total Goals | Avg Temp (°C) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Rainy** | 3,596 | 43.38% | 24.33% | 32.29% | 1.58 | 1.31 | **2.90** | 11.90 |
| **Dry** | 3,286 | 42.42% | 26.75% | 30.83% | 1.49 | 1.23 | **2.72** | 12.26 |
| **Snowy** | 328 | 44.51% | 27.44% | 28.05% | 1.62 | 1.30 | **2.91** | 2.58 |

* **Bad weather did not reduce scoring:** Rainy games averaged **+0.18 more goals** than Dry games (`2.90` vs. `2.72`) with **2.42 pp fewer draws** (`24.33%` vs. `26.75%`). Splitting by league confirms the wet-weather scoring lift appears inside **Bundesliga** (`3.20` vs. `3.06`), **Premier League** (`2.97` vs. `2.82`), and **Serie A** (`2.86` vs. `2.61`), and stays roughly flat in **La Liga** (`2.55` vs. `2.57`).
* **Heat slowed matches more than rain or wind:** Across temperature brackets, **Warm (20°C+, 707 matches)** dropped to **2.68** avg goals—lower than Cold (`<5°C`, `2.84`), Cool (`5–12°C`, `2.82`), and Mild (`12–20°C`, `2.85`). Even **Heavy rain (10+ mm, 466 matches)** averaged **2.86** goals with **23.4%** draws.
* **Opposite league home-advantage swings:** Global home-field advantage (`Home Win % − Away Win %`) looks nearly identical on Dry and Rainy days because league effects cancel out—rain **increased** home advantage in **La Liga** and **Bundesliga**, while **reducing** it in the **Premier League** and **Serie A**.
* **Club-level weather splits (14,420 unpivoted team-match rows, 87 clubs with ≥25 Dry & ≥25 Rainy):** Among full-span clubs (~180+ matches), **Liverpool FC** (`+0.39` PPG; `1.81` → `2.31` goals/match in rain), **SS Lazio** (`+0.42`), **FC Barcelona** (`+0.36`), and **Manchester United FC** (`+0.36`) posted notable rainy-day jumps, while **Aston Villa FC**, **FC Augsburg**, **VfB Stuttgart**, **Tottenham Hotspur FC**, and **Juventus FC** led the fair-weather drops.

## Dashboard Preview

Global **League Name** and **Season** filters sync across pages (Page 3's ≥25-match club rankings stay on all seasons so selecting a single 38-game season never empties them).

### Page 1 — Overview
![Overview Dashboard](images/dashboard_overview.png)

### Page 2 — Weather Deep Dive
![Weather Deep Dive Dashboard](images/dashboard_weather_deep_dive.png)

### Page 3 — Clubs & Extreme Weather
![Clubs and Extreme Weather Dashboard](images/dashboard_clubs_extremes.png)

## Known Analytical Limitations

* **Daily city weather vs. kickoff hour:** Open-Meteo daily records flag precipitation occurring anytime that day in the host city, not strictly during the 90-minute match window.
* **Small sample sizes:** `Snowy` fixtures (`328` total—including just `24` in La Liga vs. `157` in Bundesliga, `100` in Premier League, and `47` in Serie A), late-season June fixtures, and shorter-stint clubs (`Arminia Bielefeld` 31/27, `Sheffield United FC` 28/42, `1. FC Heidenheim 1846` 34/26) carry wider sampling variance than full 5-season clubs.
* **Extreme weather ranking shortcut:** Sorting the top 15 storm matches by `precipitation_sum + wind_speed_10m_max` combines millimeters and km/h as a rough visual proxy rather than a physical storm index.

## Repository Structure

```text
├── 01_bronze_autoloader.py         # Incremental raw JSON ingestion (Bronze)
├── 02_silver_transform.py          # Deduplication, URL decoding, type normalization (Silver)
├── 03_gold_star_schema.py          # Star Schema dims, fact table & summary marts (Gold)
├── 04_data_quality_checks.py       # Dynamic PySpark/SQL assertions gating the pipeline
├── extraction/
│   ├── extract_matches.py          # Fetches OpenFootball JSONs by league & season
│   ├── extract_geocoding.py        # Builds host-city lat/lon lookup (with overrides)
│   ├── extract_weather.py          # Pulls Open-Meteo daily archive weather per city
│   ├── team_city_map.py            # 106 club-to-home-city mapping dictionary
│   └── upload_to_volume.py         # Uploads raw JSONs to Unity Catalog Volume
├── images/
│   ├── pipeline_dag.jpg
│   ├── dashboard_overview.png
│   ├── dashboard_weather_deep_dive.png
│   └── dashboard_clubs_extremes.png
├── .env.example                    # Placeholder Databricks environment variables
├── .gitignore
├── requirements.txt                # Local extraction dependencies
└── README.md
```

## How to Run

1. **Local extraction & upload:** Create a virtual environment, install dependencies (`pip install -r requirements.txt`), copy `.env.example` to `.env` with your Databricks workspace URL and token, and run the scripts inside `extraction/` (`extract_matches.py` → `extract_geocoding.py` → `extract_weather.py` → `upload_to_volume.py`) to populate `/Volumes/football_weather/bronze/raw_landing`.
2. **Import into Databricks:** Import the four `.py` notebooks and `extraction/team_city_map.py` (preserving the parent-folder layout so `02_silver_transform.py` finds `../extraction/team_city_map.py`) into a Databricks workspace with Unity Catalog enabled.
3. **Orchestrate the pipeline:** Create a Databricks Job (`football_weather_pipeline`) linking `01_bronze_autoloader` → `02_silver_transform` → `03_gold_star_schema` → `04_data_quality_checks` on Serverless compute and click **Run now** (`01` uses `trigger(availableNow=True)` so it terminates cleanly).
4. **Build the dashboard:** Point a Databricks AI/BI Dashboard at `football_weather.gold.*` to replicate the three pages.
