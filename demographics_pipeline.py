import pandas as pd
import requests
import urllib.parse
from sqlalchemy import create_engine, types
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import os
from dotenv import load_dotenv

load_dotenv()
SQL_SERVER = os.getenv("DB_SERVER")
DATABASE = os.getenv("DB_NAME")
USERNAME = os.getenv("DB_USER")
PASSWORD = os.getenv("DB_PASS")


def build_session():
    session = requests.Session()
    retry = Retry(connect=3, read=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "Mozilla/5.0"})
    return session


def fetch_ibge_data(session, url: str, source_name: str) -> pd.DataFrame:
    try:
        resp = session.get(url, verify=False, timeout=60)
        resp.raise_for_status()
        payload = resp.json()
        series = payload[0]['resultados'][0]['series'][0]['serie']
        df = pd.DataFrame(list(series.items()), columns=['year', 'population'])
        df = df[df['population'] != '...']
        df['population'] = pd.to_numeric(df['population'], errors='coerce')
        df['year'] = pd.to_numeric(df['year'], errors='coerce')
        df = df.dropna(subset=['population', 'year'])
        df['population'] = df['population'].astype(int)
        df['year'] = df['year'].astype(int)
        df['source'] = source_name
        return df
    except Exception as e:
        print(f"API fetch failed for {source_name}: {e}")
        return pd.DataFrame()


def run_demographics_sync():
    print("Initializing IBGE demographics sync...")
    session = build_session()

    # City code 3550308 = São Paulo
    url_est = "https://servicodados.ibge.gov.br/api/v3/agregados/6579/periodos/all/variaveis/9324?localidades=N6[3550308]"
    url_censo = "https://servicodados.ibge.gov.br/api/v3/agregados/631/periodos/all/variaveis/93?localidades=N6[3550308]"

    df_est = fetch_ibge_data(session, url_est, "estimativa")
    df_cen = fetch_ibge_data(session, url_censo, "censo")

    frames = [d for d in [df_est, df_cen] if not d.empty]
    if not frames:
        raise RuntimeError("No demographics data returned from IBGE API.")

    df_ibge = (
        pd.concat(frames, ignore_index=True)
        .sort_values(by='year')
        .drop_duplicates(subset=['year'], keep='last')
    )

    params = urllib.parse.quote_plus(
        "DRIVER={ODBC Driver 17 for SQL Server};"
        f"SERVER={SQL_SERVER};DATABASE={DATABASE};UID={USERNAME};PWD={PASSWORD};"
        "TrustServerCertificate=yes;"
    )
    engine = create_engine(f"mssql+pyodbc:///?odbc_connect={params}", fast_executemany=True)

    df_ibge.to_sql(
        'dim_population',
        engine,
        if_exists='replace',
        index=False,
        dtype={'year': types.Integer(), 'population': types.Integer()}
    )
    print("DEMOGRAPHICS_SYNC_COMPLETE | Target table updated.")


if __name__ == "__main__":
    run_demographics_sync()
