import os
import shutil
import unicodedata
import zipfile
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests
import urllib3
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

SCRIPT_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=SCRIPT_DIR / ".env")

RAW_DIR = SCRIPT_DIR.parent / "data_lake" / "raw"
INFOSIGA_URL = os.getenv(
    "INFOSIGA_URL",
    "https://infosiga.detran.sp.gov.br/painel/download/file/dados_infosiga.zip",
)
VERIFY_SSL = os.getenv("VERIFY_SSL", "true").lower() == "true"

if not VERIFY_SSL:
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


def strip_accents(text: str) -> str:
    if not isinstance(text, str):
        return ""
    return "".join(
        c for c in unicodedata.normalize("NFKD", text)
        if not unicodedata.combining(c)
    )


def fix_coordinates(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return df
    target_cols = [c for c in df.columns if "latitude" in c.lower() or "longitude" in c.lower()]
    for col in target_cols:
        df[col] = pd.to_numeric(df[col].astype(str).str.replace(",", "."), errors="coerce")
    return df


def clean_raw_data(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return df

    qty_cols = [c for c in df.columns if c.startswith("qtd_")]
    for col in qty_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)

    text_cols = df.select_dtypes(include=["object", "string"]).columns
    for col in text_cols:
        df[col] = df[col].replace({"S": "SIM", "s": "SIM", "Sim": "SIM", "sim": "SIM"})

    return df


def fetch_and_process_data():
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Starting data extraction...")
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    temp_path = RAW_DIR / "temp_extract"
    zip_file = RAW_DIR / "traffic_data.zip"

    if temp_path.exists():
        shutil.rmtree(temp_path, ignore_errors=True)
    temp_path.mkdir(parents=True, exist_ok=True)

    session = requests.Session()
    retry = Retry(connect=3, read=3, backoff_factor=2, status_forcelist=[500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))

    try:
        print("Downloading source ZIP...")
        with session.get(INFOSIGA_URL, stream=True, verify=VERIFY_SSL, timeout=180) as r:
            r.raise_for_status()
            total_size = int(r.headers.get("content-length", 0))
            downloaded = 0
            with open(zip_file, "wb") as f:
                for chunk in r.iter_content(chunk_size=1048576):
                    if chunk:
                        f.write(chunk)
                        downloaded += len(chunk)

            if total_size > 0 and downloaded < total_size:
                raise RuntimeError(f"Incomplete download: {downloaded}/{total_size}")
            if not zipfile.is_zipfile(zip_file):
                raise RuntimeError("Downloaded file is not a valid ZIP archive")

        print("Extracting files...")
        with zipfile.ZipFile(zip_file, "r") as zip_ref:
            zip_ref.extractall(temp_path)

        def load_and_filter(pattern: str) -> pd.DataFrame:
            files = list(temp_path.rglob(f"*{pattern}*.csv"))
            if not files:
                return pd.DataFrame()

            frames = []
            for f in files:
                try:
                    df_temp = pd.read_csv(f, sep=";", encoding="ISO-8859-1", low_memory=False)
                    df_temp.columns = [c.lower().strip() for c in df_temp.columns]
                    frames.append(df_temp)
                except Exception as e:
                    print(f"Failed reading {f.name}: {e}")

            if not frames:
                return pd.DataFrame()

            df_final = pd.concat(frames, ignore_index=True)
            return fix_coordinates(clean_raw_data(df_final))

        print("Processing incidents...")
        df_incidents = load_and_filter("sinistros")
        if df_incidents.empty:
            raise RuntimeError("No incident records found in source archive.")

        if "municipio" in df_incidents.columns:
            mun = df_incidents["municipio"].astype(str).apply(strip_accents).str.upper().str.strip()
            df_incidents = df_incidents[mun == "SAO PAULO"]

        if "tipo_registro" in df_incidents.columns:
            tipo = (
                df_incidents["tipo_registro"]
                .astype(str)
                .apply(strip_accents)
                .str.upper()
                .str.strip()
            )
            df_incidents = df_incidents[tipo.isin(["SINISTRO FATAL", "SINISTRO NAO FATAL"])]

        if all(
            c in df_incidents.columns
            for c in [
                "qtd_gravidade_leve",
                "qtd_gravidade_grave",
                "qtd_gravidade_fatal",
                "qtd_gravidade_nao_disponivel",
                "qtd_gravidade_ileso",
            ]
        ):
            somente_ilesos = (
                (df_incidents["qtd_gravidade_leve"] == 0)
                & (df_incidents["qtd_gravidade_grave"] == 0)
                & (df_incidents["qtd_gravidade_fatal"] == 0)
                & (df_incidents["qtd_gravidade_nao_disponivel"] == 0)
                & (df_incidents["qtd_gravidade_ileso"] >= 0)
            )
            df_incidents = df_incidents[~somente_ilesos]

        valid_ids = (
            df_incidents["id_sinistro"].unique() if "id_sinistro" in df_incidents.columns else []
        )

        print("Processing victims and vehicles...")
        df_people = load_and_filter("pessoas")
        if not df_people.empty and "id_sinistro" in df_people.columns:
            df_people = df_people[df_people["id_sinistro"].isin(valid_ids)]
            if "gravidade_lesao" in df_people.columns:
                grav = (
                    df_people["gravidade_lesao"]
                    .astype(str)
                    .apply(strip_accents)
                    .str.upper()
                    .str.strip()
                )
                df_people = df_people[grav != "ILESO"]

        df_vehicles = load_and_filter("veiculos")
        if not df_vehicles.empty and "id_sinistro" in df_vehicles.columns:
            df_vehicles = df_vehicles[df_vehicles["id_sinistro"].isin(valid_ids)]

        timestamp = datetime.now().strftime("%Y%m%d_%H%M")
        df_incidents.to_excel(RAW_DIR / f"incidents_{timestamp}.xlsx", index=False)
        df_people.to_excel(RAW_DIR / f"victims_{timestamp}.xlsx", index=False)
        df_vehicles.to_excel(RAW_DIR / f"vehicles_{timestamp}.xlsx", index=False)

        print("EXTRACTION_COMPLETE")

    finally:
        shutil.rmtree(temp_path, ignore_errors=True)
        zip_file.unlink(missing_ok=True)


if __name__ == "__main__":
    fetch_and_process_data()
