import pandas as pd
import requests
import urllib.parse
import os
from pathlib import Path
from sqlalchemy import create_engine, types
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from dotenv import load_dotenv

SCRIPT_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=SCRIPT_DIR / ".env")

SQL_SERVER = os.getenv("DB_SERVER")
DATABASE = os.getenv("DB_NAME")
USERNAME = os.getenv("DB_USER")
PASSWORD = os.getenv("DB_PASS")
VERIFY_SSL = os.getenv("VERIFY_SSL", "true").lower() == "true"

def build_session():
    session = requests.Session()
    retry = Retry(connect=3, read=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "Mozilla/5.0"})
    return session


def fetch_ibge_data(session, url: str, source_name: str, priority: int) -> pd.DataFrame:
    try:
        resp = session.get(url, verify=VERIFY_SSL, timeout=60)
        resp.raise_for_status()
        payload = resp.json()
        series = payload[0]["resultados"][0]["series"][0]["serie"]
        df = pd.DataFrame(list(series.items()), columns=["year", "population"])
        df = df[df["population"] != "..."]
        df["population"] = pd.to_numeric(df["population"], errors="coerce")
        df["year"] = pd.to_numeric(df["year"], errors="coerce")
        df = df.dropna(subset=["population", "year"])
        df["population"] = df["population"].astype(int)
        df["year"] = df["year"].astype(int)
        df["source"] = source_name
        df["source_priority"] = priority
        return df
    except Exception as e:
        print(f"API fetch failed for {source_name}: {e}")
        return pd.DataFrame()


def run_demographics_sync():
    print("Initializing IBGE demographics sync...")
    session = build_session()

    url_est = "https://servicodados.ibge.gov.br/api/v3/agregados/6579/periodos/all/variaveis/9324?localidades=N6[3550308]"
    url_censo = "https://servicodados.ibge.gov.br/api/v3/agregados/631/periodos/all/variaveis/93?localidades=N6[3550308]"

    df_est = fetch_ibge_data(session, url_est, "estimativa", priority=1)
    df_cen = fetch_ibge_data(session, url_censo, "censo", priority=2)

    frames = [d for d in [df_est, df_cen] if not d.empty]
    if not frames:
        raise RuntimeError("No demographics data returned from IBGE API.")

    df_ibge = pd.concat(frames, ignore_index=True)
    df_ibge = (
        df_ibge
        .sort_values(by=["year", "source_priority"], kind="mergesort")
        .drop_duplicates(subset=["year"], keep="last")
        .drop(columns=["source_priority"])
    )

    params = urllib.parse.quote_plus(
        "DRIVER={ODBC Driver 17 for SQL Server};"
        f"SERVER={SQL_SERVER};DATABASE={DATABASE};UID={USERNAME};PWD={PASSWORD};TrustServerCertificate=yes;"
    )
    engine = create_engine(f"mssql+pyodbc:///?odbc_connect={params}", fast_executemany=True)

       df_ibge = (
        df_ibge
        .sort_values(by=["year", "source_priority"], kind="mergesort")
        .drop_duplicates(subset=["year"], keep="last")
        .drop(columns=["source_priority"])
    )

    # Se o censo falhou, não apaga anos históricos do censo que já estão no banco
    has_census = not df_cen.empty
    table_exists = pd.read_sql(
        "SELECT OBJECT_ID('dbo.dim_population', 'U') AS oid",
        engine
    ).iloc[0]["oid"] is not None

    params = urllib.parse.quote_plus(
        "DRIVER={ODBC Driver 17 for SQL Server};"
        f"SERVER={SQL_SERVER};DATABASE={DATABASE};UID={USERNAME};PWD={PASSWORD};TrustServerCertificate=yes;"
    )
    engine = create_engine(f"mssql+pyodbc:///?odbc_connect={params}", fast_executemany=True)

    if not table_exists or has_census:
        df_ibge.to_sql(
            "dim_population",
            engine,
            if_exists="replace",
            index=False,
            dtype={"year": types.Integer(), "population": types.Integer()},
        )
    else:
        # Upsert simples: insere se a tabela existir e atualiza anos presentes
        existing = pd.read_sql("SELECT year FROM dbo.dim_population", engine)
        existing_years = set(existing["year"].astype(int))
        new_rows = df_ibge[~df_ibge["year"].isin(existing_years)]
        if not new_rows.empty:
            new_rows.to_sql("dim_population", engine, if_exists="append", index=False)
        for _, r in df_ibge[df_ibge["year"].isin(existing_years)].iterrows():
            with engine.begin() as conn:
                conn.execute(
                    text("UPDATE dbo.dim_population SET population = :p, source = :s WHERE year = :y"),
                    {"p": int(r["population"]), "s": r["source"], "y": int(r["year"])}
                )

    print("DEMOGRAPHICS_SYNC_COMPLETE | Target table updated.")
