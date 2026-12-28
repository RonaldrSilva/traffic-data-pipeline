import os
import urllib.parse
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import Date, Integer, create_engine

SCRIPT_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=SCRIPT_DIR / ".env")

SQL_SERVER = os.getenv("DB_SERVER")
DATABASE = os.getenv("DB_NAME")
USERNAME = os.getenv("DB_USER")
PASSWORD = os.getenv("DB_PASS")

SOURCE_FILE = SCRIPT_DIR.parent / "data_lake" / "fleet" / "national_fleet_history.xlsx"
TABLE_NAME = "dim_fleet_history"


def parse_date_ref(series: pd.Series) -> pd.Series:
    if pd.api.types.is_datetime64_any_dtype(series):
        return series.dt.date

    raw_dates = series.astype(str).str.strip()
    parsed = pd.to_datetime(raw_dates, format="%m/%Y", errors="coerce")
    iso_date = pd.to_datetime(raw_dates, format="%Y-%m-%d", errors="coerce")
    iso_datetime = pd.to_datetime(raw_dates, format="%Y-%m-%d %H:%M:%S", errors="coerce")
    br_date = pd.to_datetime(raw_dates, format="%d/%m/%Y", errors="coerce")

    return (
        parsed
        .fillna(iso_date)
        .fillna(iso_datetime)
        .fillna(br_date)
        .dt.date
    )


def load_fleet_to_db():
    if not SOURCE_FILE.exists():
        raise FileNotFoundError(f"Source file missing: {SOURCE_FILE}")

    df = pd.read_excel(SOURCE_FILE)
    if df.empty:
        print("FLEET_DB_SYNC_SKIPPED | Source dataframe is empty.")
        return

    if "date_ref" in df.columns:
        df["date_ref"] = parse_date_ref(df["date_ref"])

    for col in ["year", "month", "total_vehicles"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)

    params = urllib.parse.quote_plus(
        "DRIVER={ODBC Driver 17 for SQL Server};"
        f"SERVER={SQL_SERVER};DATABASE={DATABASE};UID={USERNAME};PWD={PASSWORD};"
        "TrustServerCertificate=yes;"
    )
    engine = create_engine(f"mssql+pyodbc:///?odbc_connect={params}", fast_executemany=True)

    print(f"Syncing {len(df)} fleet records to {TABLE_NAME}...")
    df.to_sql(
        TABLE_NAME,
        con=engine,
        if_exists="replace",
        index=False,
        dtype={
            "date_ref": Date(),
            "year": Integer(),
            "month": Integer(),
            "total_vehicles": Integer(),
        },
    )
    print("FLEET_DB_SYNC_COMPLETE")


if __name__ == "__main__":
    load_fleet_to_db()
