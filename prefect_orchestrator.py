import subprocess
import sys
from datetime import datetime
from pathlib import Path

from prefect import flow, get_run_logger, task

BASE_DIR = Path(__file__).resolve().parent
STATUS_DIR = BASE_DIR / ".status"
STATUS_DIR.mkdir(exist_ok=True)


@task(name="Execute Python Script", retries=2, retry_delay_seconds=60)
def run_script(file_name: str) -> str:
    logger = get_run_logger()
    script_path = BASE_DIR / file_name
    if not script_path.exists():
        raise FileNotFoundError(f"Script not found: {script_path}")

    logger.info(f"Starting execution: {file_name}")
    result = subprocess.run(
        [sys.executable, "-X", "utf8", str(script_path)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        cwd=str(BASE_DIR),
    )

    if result.returncode == 0:
        logger.info(f"Successfully finished: {file_name}")
        return result.stdout
    raise Exception(f"Error in {file_name}:\n{result.stderr}")


@task(name="Check Source Status")
def is_already_processed(source_name: str) -> bool:
    current_month = datetime.now().strftime("%Y-%m")
    lock_file = STATUS_DIR / f".status_{source_name}.lock"
    if lock_file.exists():
        return lock_file.read_text(encoding="utf-8").strip() == current_month
    return False


@task(name="Register Source Success")
def register_success(source_name: str):
    current_month = datetime.now().strftime("%Y-%m")
    lock_file = STATUS_DIR / f".status_{source_name}.lock"
    lock_file.write_text(current_month, encoding="utf-8")


@flow(name="Urban Mobility Monthly ETL", timeout_seconds=7200)
def run_monthly_pipeline(force: bool = False):
    logger = get_run_logger()
    logger.info("Initializing main orchestrator flow.")

    # BLOCK 1: TRAFFIC INCIDENTS
    if force or not is_already_processed("incidents"):
        logger.info("Fetching raw incident data...")
        run_script("traffic_incidents_downloader.py")

        logger.info("Loading raw data into staging tables...")
        out_db = run_script("traffic_db_loader.py")

        if "DB_SYNC_COMPLETE" in out_db:
            logger.info("Running enrichment pipeline...")
            out_enrich = run_script("traffic_enrichment.py")

            if (
                "ENRICHMENT_COMPLETE" in out_enrich
                or "ENRICHMENT_SKIPPED_UP_TO_DATE" in out_enrich
            ):
                logger.info("Syncing enriched data and ensuring FK in analytical table...")
                out_final = run_script("urban_mobility_loader.py")
                if "MOBILITY_SYNC_COMPLETE" in out_final:
                    register_success("incidents")
                else:
                    logger.warning("Urban mobility loader did not confirm completion.")
            elif "ENRICHMENT_SKIPPED_NO_RAW" in out_enrich:
                logger.info("No raw files available for enrichment. Skipping final loader.")
            else:
                logger.warning("Enrichment did not confirm completion.")
        else:
            logger.info("No new incident data available yet. Will retry next run.")
    else:
        logger.info("Incidents pipeline already completed for this month.")

    # BLOCK 2: DEMOGRAPHICS
    if force or not is_already_processed("demographics"):
        logger.info("Fetching demographics data from IBGE API...")
        out_demo = run_script("demographics_pipeline.py")
        if "DEMOGRAPHICS_SYNC_COMPLETE" in out_demo:
            register_success("demographics")
        else:
            logger.warning("Demographics pipeline did not confirm completion.")
    else:
        logger.info("Demographics already completed for this month.")

    # BLOCK 3: FLEET DATA
    if force or not is_already_processed("fleet"):
        logger.info("Crawling government portal for fleet data...")
        out_fleet = run_script("fleet_data_crawler.py")

        if "FLEET_CRAWL_COMPLETE" in out_fleet:
            logger.info("Syncing fleet data to database...")
            out_fleet_db = run_script("fleet_db_loader.py")
            if "FLEET_DB_SYNC_COMPLETE" in out_fleet_db:
                register_success("fleet")
            else:
                logger.warning("Fleet DB loader did not confirm completion.")
        elif "FLEET_CRAWL_PENDING" in out_fleet:
            logger.info("No new fleet data available yet. Will retry next run.")
        else:
            logger.warning("Fleet crawler did not confirm completion.")
    else:
        logger.info("Fleet data already completed for this month.")


if __name__ == "__main__":
    force_flag = "--force" in sys.argv
    today = datetime.now()
    if force_flag or (14 <= today.day <= 22):
        run_monthly_pipeline(force=force_flag)
    else:
        print(
            f"Current day is {today.day}. Orchestrator runs between the 14th and 22nd "
            "(use --force to run now)."
        )
