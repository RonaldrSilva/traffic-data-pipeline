#  Urban Mobility & Traffic Data Pipeline

An automated, resilient Data Engineering pipeline designed to extract, transform, load (ETL), and enrich urban mobility data, traffic incidents, demographics, and vehicle fleet statistics.

## Tech Stack
- **Language:** Python (Pandas, NumPy, scikit-learn, Selenium)
- **Orchestration:** Prefect
- **Database:** SQL Server (ODBC Driver 17, SQLAlchemy, PyODBC)
- **Techniques:** Idempotent Delta Loads, Resilient Bulk Ingestion (`fast_executemany` + safe batch + row-by-row fallback), Isolated Checkpointing, Spatial Analysis, Address Geocoding with Coordinate Fallback.

---

## Pipeline Architecture

The ETL workflow is automated via Prefect (`prefect_orchestrator.py`) across three main data domains:

### 1. Traffic Incidents (Core Pipeline)
- **Extraction (`traffic_incidents_downloader.py`):** Downloads public ZIP datasets with retries, backoff, and archive integrity validation. Cleans numeric quantities, text flags, and coordinate decimals.
- **Staging Load (`traffic_db_loader.py`):** Recreates target staging tables with strict SQL typing, creates timestamped backups, and loads data using `fast_executemany`. If a batch fails, it degrades automatically to safe batches and row-by-row isolation.
- **Incremental Enrichment (`traffic_enrichment.py`):** Processes only new `id_sinistro` records in batches, using file-signature-isolated checkpoints that are automatically cleaned after success. Applies complex road mapping to both delta and consolidated master, standardizes `latitude_geocode/longitude_geocode` to `latitude/longitude`, removes Excel duplicate columns (`.1`, `.2`), and applies fallback to original coordinates (`latitude_original/longitude_original`) when geocoding is empty.
- **Warehouse Sync (`urban_mobility_loader.py`):** Executes idempotent delta loads into `Fact_Urban_Mobility_Processed`, validating Foreign Keys against parent incidents and avoiding duplicates. Supports `--full` reload when needed.

### 2. Demographics (API Integration)
- **API Consumer (`demographics_pipeline.py`):** Fetches historical and estimated population data from IBGE with retry session and updates `dim_population`.

### 3. National Fleet (Web Scraping)
- **Headless Crawler (`fleet_data_crawler.py`):** Uses Selenium headless mode to locate and download monthly national fleet files, filtering the target city and deduplicating by `(year, month)`.
- **Database Sync (`fleet_db_loader.py`):** Normalizes dates/types and loads `dim_fleet_history` with `fast_executemany`.
