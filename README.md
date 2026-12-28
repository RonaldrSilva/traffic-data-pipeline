# Urban Mobility & Traffic Data Pipeline

An automated Data Engineering pipeline to extract, transform, load (ETL), and validate urban mobility data: traffic incidents, demographic estimates, and national vehicle fleet statistics.

## Tech Stack
- **Language:** Python (Pandas, NumPy, Selenium)
- **Orchestration:** Prefect
- **Database:** SQL Server (ODBC Driver 17, SQLAlchemy, PyODBC)
- **Techniques:** Idempotent Delta Loads, Resilient Bulk Ingestion (`fast_executemany` + safe batch + row-by-row fallback), File-Signature Isolated Checkpointing, External FK Management, Coordinate Standardization & Fallback.

## Pipeline Architecture

The workflow is orchestrated via Prefect (`prefect_orchestrator.py`) and runs monthly between days **14 and 22** (or anytime with `--force`).

### 1. Traffic Incidents
- `traffic_incidents_downloader.py`: Downloads public ZIP dataset, validates archive integrity, cleans raw numeric/text/coordinate fields, and filters São Paulo incidents (accent-insensitive).
- `traffic_db_loader.py`: Validates incident files before modifying the DB, drops external FK, runs single rolling backups, recreates staging tables (`incidents_data`, `vehicles_data`, `victims_data`) with strict typing from `INFORMATION_SCHEMA` (`TABLE_SCHEMA = 'dbo'`), loads with `fast_executemany` + safe batch + row-by-row fallback, and restores the external FK (`WITH NOCHECK`) after `incidents_data` succeeds.
- `traffic_enrichment.py`: Processes only new `id_sinistro` records in batches, uses file-signature-isolated Parquet checkpoints (loading all existing batches on resume and cleaning after success), maps complex roads with null-safe code cleaning, normalizes `latitude_geocode/longitude_geocode` -> `latitude/longitude`, removes Excel duplicate columns (`.1`, `.2`), falls back to `latitude_original/longitude_original`, and emits distinct skip signals (`ENRICHMENT_SKIPPED_NO_RAW` / `ENRICHMENT_SKIPPED_UP_TO_DATE`).
- `urban_mobility_loader.py`: Idempotent delta load into `Fact_Urban_Mobility_Processed`, ensuring FK exists (`ensure_fk_exists()`), deduplicating by `id_sinistro`, and validating against `incidents_data`. Supports `--full`.

### 2. Demographics
- `demographics_pipeline.py`: Fetches IBGE API data with retry session, prioritizes census over estimates on the same year using stable sorting (`mergesort`), and performs conditional upsert on partial API responses so census rows are preserved.

### 3. National Fleet
- `fleet_data_crawler.py`: Headless Selenium crawler, accent-insensitive municipality filter, exact `TOTAL` column lookup with formatted-string parsing, checks previous year in Jan/Feb, and deduplicates by `(year, month)`.
- `fleet_db_loader.py`: Parses `date_ref` with explicit `%m/%Y` (with ISO and `%d/%m/%Y` fallbacks), skips load if DataFrame is empty, and writes `dim_fleet_history`.

## Setup
1. Copy `.env.example` to `.env` in the **same directory as the scripts** (OS environment variables are also supported).
2. Install dependencies: `pip install -r requirements.txt` (requires ODBC Driver 17 for SQL Server and Chrome/ChromeDriver for Selenium).
3. Run individual scripts or `python prefect_orchestrator.py` (optionally `--force`).

## Roadmap
- Auxiliary spatial/geocoding modules (TF-IDF fallback, GeoPandas point-in-polygon validation, GeoServer enrichment) are being modularized into `auxiliares/` for the full version of the pipeline.
