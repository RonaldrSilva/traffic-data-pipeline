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
- `traffic_incidents_downloader.py`: Downloads public ZIP dataset, validates archive integrity, cleans raw numeric/text/coordinate fields, filters São Paulo incidents.
- `traffic_db_loader.py`: Drops external FK if needed, recreates staging tables (`incidents_data`, `vehicles_data`, `victims_data`) with strict typing from `INFORMATION_SCHEMA`, runs single rolling backups, and loads with `fast_executemany` + safe batch + row-by-row fallback (resuming from last committed batch).
- `traffic_enrichment.py`: Processes only new `id_sinistro` records in batches, uses file-signature-isolated checkpoints (loading ALL existing checkpoint batches on resume and cleaning after success), maps complex roads into `complex_road_name`/`is_complex`, normalizes `latitude_geocode/longitude_geocode` → `latitude/longitude`, removes Excel duplicate columns (`.1`, `.2`), and falls back to `latitude_original/longitude_original`.
- `urban_mobility_loader.py`: Idempotent delta load into `Fact_Urban_Mobility_Processed`, validating FK against `incidents_data` and preventing duplicates. Supports `--full`.

### 2. Demographics
- `demographics_pipeline.py`: Fetches IBGE API data with retry session, prioritizes census over estimates on the same year using stable sorting (`mergesort`), updates `dim_population`.

### 3. National Fleet
- `fleet_data_crawler.py`: Headless Selenium crawler, accent-insensitive municipality filter, flexible `TOTAL` column lookup, checks previous year in Jan/Feb, deduplicates by `(year, month)`.
- `fleet_db_loader.py`: Parses `date_ref` with explicit `%m/%Y`, skips load if DataFrame is empty, writes `dim_fleet_history`.

## Setup
1. Copy `.env.example` to `.env` in the **same directory as the scripts** (the scripts load it via `Path(__file__).parent / ".env"`).
2. Install dependencies: `pip install -r requirements.txt`.
3. Run individual scripts or `python prefect_orchestrator.py` (optionally `--force`).

## Roadmap
- Auxiliary spatial/geocoding modules (TF-IDF fallback, GeoPandas point-in-polygon validation, GeoServer enrichment) are being modularized into `auxiliares/` for the full version of the pipeline.
