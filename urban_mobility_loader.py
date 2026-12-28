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
PROCESSED_DIR = BASE_DIR / "data_lake" / "processed"
INPUT_FILE = PROCESSED_DIR / "master_mobility_data.xlsx"

PARENT_TABLE = "incidents_data"
TARGET_TABLE = "Fact_Urban_Mobility_Processed"

params = urllib.parse.quote_plus(
    "DRIVER={ODBC Driver 17 for SQL Server};"
    f"SERVER={SQL_SERVER};DATABASE={DATABASE};UID={USERNAME};PWD={PASSWORD};TrustServerCertificate=yes;"
)
engine = create_engine(f"mssql+pyodbc:///?odbc_connect={params}", fast_executemany=True)


def ensure_target_table_exists():
    sql = f"""
    IF OBJECT_ID('dbo.{TARGET_TABLE}', 'U') IS NULL
    BEGIN
        CREATE TABLE dbo.{TARGET_TABLE} (
            id_sinistro INT NOT NULL,
            logradouro NVARCHAR(255),
            numero_logradouro NVARCHAR(50),
            latitude_original FLOAT,
            longitude_original FLOAT,
            latitude FLOAT,
            longitude FLOAT,
            codlog NVARCHAR(20),
            logradouro_pmsp NVARCHAR(255),
            det NVARCHAR(10),
            get_sigla NVARCHAR(10),
            sub_sigla NVARCHAR(10),
            distrito_nome NVARCHAR(100),
            regiao_nome NVARCHAR(50),
            classificacao NVARCHAR(50),
            similaridade INT,
            distancia_km FLOAT,
            fora_circunscricao VARCHAR(10),
            fonte_busca NVARCHAR(50),
            complex_road_name NVARCHAR(255),
            is_complex NVARCHAR(10),

            CONSTRAINT fk_mobility_incidents_parent
                FOREIGN KEY (id_sinistro)
                REFERENCES dbo.{PARENT_TABLE} (id_sinistro)
                ON DELETE CASCADE
                ON UPDATE CASCADE
        );
    END
    """
    with engine.connect() as conn:
        conn.execution_options(isolation_level="AUTOCOMMIT").execute(text(sql))


def ensure_fk_exists():
    """Recria a FK caso tenha sido removida pelo staging loader."""
    sql = f"""
    IF OBJECT_ID('dbo.{TARGET_TABLE}', 'U') IS NOT NULL
       AND NOT EXISTS (
           SELECT 1 FROM sys.foreign_keys
           WHERE name = 'fk_mobility_incidents_parent'
       )
    BEGIN
        ALTER TABLE dbo.{TARGET_TABLE} WITH NOCHECK
        ADD CONSTRAINT fk_mobility_incidents_parent
            FOREIGN KEY (id_sinistro)
            REFERENCES dbo.{PARENT_TABLE} (id_sinistro)
            ON DELETE CASCADE
            ON UPDATE CASCADE;
    END
    """
    with engine.connect() as conn:
        conn.execution_options(isolation_level="AUTOCOMMIT").execute(text(sql))


def recreate_target_table():
    with engine.connect() as conn:
        conn.execution_options(isolation_level="AUTOCOMMIT").execute(
            text(f"IF OBJECT_ID('dbo.{TARGET_TABLE}', 'U') IS NOT NULL DROP TABLE dbo.{TARGET_TABLE};")
        )
    ensure_target_table_exists()


def normalize_df(df: pd.DataFrame) -> pd.DataFrame:
    dups = [c for c in df.columns if re.match(r"^(latitude|longitude)\.\d+$", str(c))]
    if dups:
        df = df.drop(columns=dups)

    df = df.rename(columns={
        "latitude_geocode": "latitude",
        "longitude_geocode": "longitude",
        "street_number": "numero_logradouro",
        "standardized_street_name": "logradouro_pmsp",
        "traffic_department_id": "get_sigla",
        "regional_group_id": "det",
        "sub_prefecture_id": "sub_sigla",
        "district_name": "distrito_nome",
        "region_name": "regiao_nome",
        "road_classification": "classificacao",
        "similarity_score": "similaridade",
        "outside_boundary": "fora_circunscricao",
        "search_source": "fonte_busca",
        "road_code": "codlog",
        "is_complex_road": "is_complex",
    })

    for col in ["latitude_original", "longitude_original", "latitude", "longitude"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col].astype(str).str.replace(",", "."), errors="coerce")

    if "latitude" in df.columns and "latitude_original" in df.columns:
        df["latitude"] = df["latitude"].where(df["latitude"].notna(), df["latitude_original"])
    if "longitude" in df.columns and "longitude_original" in df.columns:
        df["longitude"] = df["longitude"].where(df["longitude"].notna(), df["longitude_original"])

    if "similaridade" in df.columns:
        df["similaridade"] = pd.to_numeric(df["similaridade"], errors="coerce").fillna(0).astype(int)

    if "id_sinistro" in df.columns:
        df["id_sinistro"] = pd.to_numeric(df["id_sinistro"], errors="coerce").astype("Int64")

    return df


def load_and_sync_data(full_reload: bool = False):
    if not INPUT_FILE.exists():
        raise FileNotFoundError(f"Source file not found: {INPUT_FILE}")

    print(f"Reading pre-processed data: {INPUT_FILE.name}")
    df = normalize_df(pd.read_excel(INPUT_FILE, engine="openpyxl"))
    df = df.dropna(subset=["id_sinistro"])
    df["id_sinistro"] = df["id_sinistro"].astype(int)

    # Protege contra duplicatas vindas do Excel (tabela destino não tem PK)
    df = df.drop_duplicates(subset=["id_sinistro"], keep="first")

    if full_reload:
        print("Full reload requested. Recreating target table...")
        recreate_target_table()
        target_ids = set()
    else:
        ensure_target_table_exists()
        ensure_fk_exists()
        target_ids = set(
            pd.read_sql(
                f"SELECT DISTINCT id_sinistro FROM dbo.{TARGET_TABLE}", engine
            )["id_sinistro"].astype(int)
        )

    parent_ids = set(
        pd.read_sql(
            f"SELECT DISTINCT id_sinistro FROM dbo.{PARENT_TABLE}", engine
        )["id_sinistro"].astype(int)
    )

    df_valid = df[df["id_sinistro"].isin(parent_ids)].copy()
    df_new = df_valid[~df_valid["id_sinistro"].isin(target_ids)].copy()

    print("Extraction summary:")
    print(f"  Total in source: {len(df)}")
    print(f"  Ignored (FK violations): {len(df) - len(df_valid)}")
    print(f"  Ignored (already in DB): {len(df_valid) - len(df_new)}")
    print(f"  Rows to insert: {len(df_new)}")

    if df_new.empty:
        print("MOBILITY_SYNC_COMPLETE | No new records.")
        return

    target_columns = [
        "id_sinistro", "logradouro", "numero_logradouro",
        "latitude_original", "longitude_original",
        "latitude", "longitude",
        "codlog", "logradouro_pmsp", "det", "get_sigla", "sub_sigla",
        "distrito_nome", "regiao_nome", "classificacao",
        "similaridade", "distancia_km", "fora_circunscricao", "fonte_busca",
        "complex_road_name", "is_complex",
    ]

    final_df = df_new[[c for c in target_columns if c in df_new.columns]]

    final_df.to_sql(
        TARGET_TABLE,
        engine,
        if_exists="append",
        index=False,
        chunksize=500,
    )
    print(f"MOBILITY_SYNC_COMPLETE | Inserted: {len(final_df)}")


if __name__ == "__main__":
    full = "--full" in sys.argv
    print(f"Starting urban mobility loader (full_reload={full})...")
    load_and_sync_data(full_reload=full)
