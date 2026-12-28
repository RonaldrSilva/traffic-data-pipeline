import pandas as pd
import os
import re
import sys
import urllib.parse
from sqlalchemy import create_engine, text
from pathlib import Path
from dotenv import load_dotenv

SCRIPT_DIR = Path(__file__).resolve().parent
ENV_PATH = SCRIPT_DIR / ".env"
if not ENV_PATH.exists():
    raise FileNotFoundError(f"Missing configuration file: {ENV_PATH}")

load_dotenv(dotenv_path=ENV_PATH)

SQL_SERVER = os.getenv("DB_SERVER")
DATABASE = os.getenv("DB_NAME")
USERNAME = os.getenv("DB_USER")
PASSWORD = os.getenv("DB_PASS")

BASE_DIR = SCRIPT_DIR.parent
DATA_DIR = BASE_DIR / "data" / "cet"
INPUT_FILE = DATA_DIR / "urban_mobility_pre_processed.xlsx"

params = urllib.parse.quote_plus(
    "DRIVER={ODBC Driver 17 for SQL Server};"
    f"SERVER={SQL_SERVER};DATABASE={DATABASE};UID={USERNAME};PWD={PASSWORD};TrustServerCertificate=yes;"
)
engine = create_engine(f"mssql+pyodbc:///?odbc_connect={params}", fast_executemany=True)


def ensure_target_table_exists():
    sql = """
    IF OBJECT_ID('dbo.Fact_Urban_Mobility_Processed', 'U') IS NULL
    BEGIN
        CREATE TABLE dbo.Fact_Urban_Mobility_Processed (
            id_sinistro INT NOT NULL,
            logradouro NVARCHAR(255),
            street_number NVARCHAR(50),
            latitude_original FLOAT,
            longitude_original FLOAT,
            latitude FLOAT,
            longitude FLOAT,
            road_code NVARCHAR(20),
            standardized_street_name NVARCHAR(255),
            traffic_department_id NVARCHAR(10),
            regional_group_id NVARCHAR(10),
            sub_prefecture_id NVARCHAR(10),
            district_name NVARCHAR(100),
            region_name NVARCHAR(50),
            road_classification NVARCHAR(50),
            similarity_score INT,
            distance_km FLOAT,
            outside_boundary VARCHAR(10),
            search_source NVARCHAR(50),
            complex_road_name NVARCHAR(255),
            is_complex_road NVARCHAR(10),
            CONSTRAINT fk_mobility_incidents_parent
                FOREIGN KEY (id_sinistro)
                REFERENCES sinistros_infosiga (id_sinistro)
                ON DELETE CASCADE
                ON UPDATE CASCADE
        );
    END
    """
    with engine.connect() as conn:
        conn.execution_options(isolation_level="AUTOCOMMIT").execute(text(sql))


def recreate_target_table():
    sql = """
    IF OBJECT_ID('dbo.Fact_Urban_Mobility_Processed', 'U') IS NOT NULL
        DROP TABLE dbo.Fact_Urban_Mobility_Processed;
    """
    with engine.connect() as conn:
        conn.execution_options(isolation_level="AUTOCOMMIT").execute(text(sql))
    ensure_target_table_exists()


def normalize_df(df: pd.DataFrame) -> pd.DataFrame:
    dups = [c for c in df.columns if re.match(r'^(latitude|longitude)\.\d+$', str(c))]
    if dups:
        df = df.drop(columns=dups)

    df = df.rename(columns={
        'latitude_geocode': 'latitude',
        'longitude_geocode': 'longitude'
    })

    for col in ['latitude_original', 'longitude_original', 'latitude', 'longitude']:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col].astype(str).str.replace(',', '.'), errors='coerce')

    if 'latitude' in df.columns and 'latitude_original' in df.columns:
        df['latitude'] = df['latitude'].where(df['latitude'].notna(), df['latitude_original'])
    if 'longitude' in df.columns and 'longitude_original' in df.columns:
        df['longitude'] = df['longitude'].where(df['longitude'].notna(), df['longitude_original'])

    if 'similarity_score' in df.columns:
        df['similarity_score'] = df['similarity_score'].fillna(0).astype(int)

    return df


def load_and_sync_data(full_reload: bool = False):
    if not INPUT_FILE.exists():
        raise FileNotFoundError(f"Source file not found: {INPUT_FILE}")

    print(f"Reading pre-processed data: {INPUT_FILE.name}")
    df = normalize_df(pd.read_excel(INPUT_FILE, engine='openpyxl'))

    if full_reload:
        print("Full reload requested. Recreating target table...")
        recreate_target_table()
        target_ids = set()
    else:
        ensure_target_table_exists()
        target_ids = set(
            pd.read_sql("SELECT DISTINCT id_sinistro FROM dbo.Fact_Urban_Mobility_Processed", engine)['id_sinistro']
        )

    parent_ids = set(
        pd.read_sql("SELECT DISTINCT id_sinistro FROM dbo.sinistros_infosiga", engine)['id_sinistro']
    )

    df_valid = df[df['id_sinistro'].isin(parent_ids)].copy()
    df_new = df_valid[~df_valid['id_sinistro'].isin(target_ids)].copy()

    print("Extraction summary:")
    print(f"  Total in source: {len(df)}")
    print(f"  Ignored (FK violations): {len(df) - len(df_valid)}")
    print(f"  Ignored (already in DB): {len(df_valid) - len(df_new)}")
    print(f"  Rows to insert: {len(df_new)}")

    if df_new.empty:
        print("MOBILITY_SYNC_COMPLETE | No new records.")
        return

    target_columns = [
        'id_sinistro', 'logradouro', 'street_number', 'latitude_original',
        'longitude_original', 'latitude', 'longitude', 'road_code',
        'standardized_street_name', 'traffic_department_id', 'regional_group_id',
        'sub_prefecture_id', 'district_name', 'region_name', 'road_classification',
        'similarity_score', 'distance_km', 'outside_boundary', 'search_source',
        'complex_road_name', 'is_complex_road'
    ]
    final_df = df_new[[c for c in target_columns if c in df_new.columns]]

    final_df.to_sql(
        'Fact_Urban_Mobility_Processed',
        engine,
        if_exists='append',
        index=False,
        chunksize=500
    )
    print(f"MOBILITY_SYNC_COMPLETE | Inserted: {len(final_df)}")


if __name__ == "__main__":
    full = "--full" in sys.argv
    print(f"Starting urban mobility loader (full_reload={full})...")
    load_and_sync_data(full_reload=full)
