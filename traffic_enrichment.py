import glob
import hashlib
import os
import re
import shutil
from pathlib import Path

import pandas as pd

BASE_DIR = Path(__file__).resolve().parent.parent / "data_lake"
RAW_DIR = BASE_DIR / "raw"
PROCESSED_DIR = BASE_DIR / "processed"
CHECKPOINT_ROOT = PROCESSED_DIR / "checkpoints_resilientes"
MASTER_FILE = PROCESSED_DIR / "master_mobility_data.xlsx"


def _file_signature(file_path: Path) -> str:
    size = file_path.stat().st_size
    digest = hashlib.md5(f"{file_path.name}_{size}".encode()).hexdigest()[:8]
    return f"{file_path.stem}_{digest}"


def _clean_code_series(series: pd.Series) -> pd.Series:
    cleaned = series.where(series.notna(), None)
    cleaned = cleaned.apply(
        lambda x: re.sub(r"\.0$", "", str(x).strip()) if x is not None else None
    )
    return cleaned.replace({"": None, "nan": None, "NaN": None, "None": None, "<NA>": None})


def _clean_id_series(series: pd.Series) -> pd.Series:
    return (
        series.astype(str)
        .str.strip()
        .str.replace(r"\.0$", "", regex=True)
    )


def normalize_coordinate_columns(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return df

    df = df.copy()

    dups = [c for c in df.columns if re.match(r"^(latitude|longitude)\.\d+$", str(c))]
    if dups:
        df = df.drop(columns=dups)

    if "latitude_geocode" in df.columns:
        if "latitude" not in df.columns:
            df = df.rename(columns={"latitude_geocode": "latitude"})
        else:
            geo = pd.to_numeric(df["latitude_geocode"], errors="coerce")
            cur = pd.to_numeric(df["latitude"], errors="coerce")
            df["latitude"] = geo.where(geo.notna(), cur)
            df = df.drop(columns=["latitude_geocode"])

    if "longitude_geocode" in df.columns:
        if "longitude" not in df.columns:
            df = df.rename(columns={"longitude_geocode": "longitude"})
        else:
            geo = pd.to_numeric(df["longitude_geocode"], errors="coerce")
            cur = pd.to_numeric(df["longitude"], errors="coerce")
            df["longitude"] = geo.where(geo.notna(), cur)
            df = df.drop(columns=["longitude_geocode"])

    if "latitude" in df.columns and "latitude_original" in df.columns:
        orig = pd.to_numeric(df["latitude_original"], errors="coerce")
        cur = pd.to_numeric(df["latitude"], errors="coerce")
        df["latitude"] = cur.where(cur.notna(), orig)

    if "longitude" in df.columns and "longitude_original" in df.columns:
        orig = pd.to_numeric(df["longitude_original"], errors="coerce")
        cur = pd.to_numeric(df["longitude"], errors="coerce")
        df["longitude"] = cur.where(cur.notna(), orig)

    dups_after = [c for c in df.columns if re.match(r"^(latitude|longitude)\.\d+$", str(c))]
    if dups_after:
        df = df.drop(columns=dups_after)

    return df


def apply_complex_roads_mapping(df: pd.DataFrame) -> pd.DataFrame:
    print("Mapping complex road structures...")
    mapping_file = BASE_DIR / "auxiliary" / "complex_roads_map.xlsx"

    if "codlog" not in df.columns:
        df["complex_road_name"] = None
        df["is_complex"] = "NO"
        return df

    if not mapping_file.exists():
        print("Complex roads mapping file not found. Filling defaults.")
        df["complex_road_name"] = None
        df["is_complex"] = "NO"
        return df

    df_map = pd.read_excel(mapping_file)
    df_map.columns = [str(c).strip().lower() for c in df_map.columns]

    code_col = "road_code" if "road_code" in df_map.columns else (
        "codlogb" if "codlogb" in df_map.columns else None
    )
    name_col = "road_name" if "road_name" in df_map.columns else (
        "complex_road_name" if "complex_road_name" in df_map.columns else None
    )

    if not code_col:
        print("Mapping file missing road code column. Filling defaults.")
        df["complex_road_name"] = None
        df["is_complex"] = "NO"
        return df

    df_map[code_col] = _clean_code_series(df_map[code_col])
    df_map = df_map.dropna(subset=[code_col]).drop_duplicates(subset=[code_col])

    df["temp_code"] = _clean_code_series(df["codlog"])

    if name_col:
        code_dict = df_map.set_index(code_col)[name_col].to_dict()
        df["complex_road_name"] = df["temp_code"].map(code_dict)
    else:
        df["complex_road_name"] = None

    fallback_col = "street_name_source" if "street_name_source" in df.columns else (
        "logradouro" if "logradouro" in df.columns else None
    )
    if fallback_col:
        df["complex_road_name"] = df["complex_road_name"].combine_first(df[fallback_col])

    valid_codes = set(df_map[code_col])
    df["is_complex"] = df["temp_code"].isin(valid_codes).map({True: "YES", False: "NO"})

    df = df.drop(columns=["temp_code"])

    complex_count = int((df["is_complex"] == "YES").sum())
    print(f"Complex roads mapping done: {complex_count} YES / {len(df) - complex_count} NO")
    return df


def process_incremental_load(batch_size: int = 1000):
    files = glob.glob(os.path.join(RAW_DIR, "incidents_*.xlsx"))
    if not files:
        print("No raw files found.")
        print("ENRICHMENT_SKIPPED_NO_RAW | No raw files.")
        return

    latest_file = Path(max(files, key=os.path.getmtime))
    print(f"Reading raw file: {latest_file.name}")
    df_new = pd.read_excel(latest_file)
    df_new["id_sinistro"] = _clean_id_series(df_new["id_sinistro"])

    df_master = pd.DataFrame()
    processed_ids = set()
    if MASTER_FILE.exists():
        df_master = pd.read_excel(MASTER_FILE)
        df_master["id_sinistro"] = _clean_id_series(df_master["id_sinistro"])
        df_master = normalize_coordinate_columns(df_master)
        processed_ids = set(df_master["id_sinistro"].unique())

    df_delta = df_new[~df_new["id_sinistro"].isin(processed_ids)].copy()
    if df_delta.empty:
        print("No new records to process. Master is up to date.")
        print("ENRICHMENT_SKIPPED_UP_TO_DATE | No new records.")
        return

    print(f"Processing {len(df_delta)} new records in batches of {batch_size}...")

    sig = _file_signature(latest_file)
    run_ckpt_dir = CHECKPOINT_ROOT / sig
    run_ckpt_dir.mkdir(parents=True, exist_ok=True)

    batches = [df_delta.iloc[i:i + batch_size] for i in range(0, len(df_delta), batch_size)]

    existing_ckpts = sorted(
        run_ckpt_dir.glob("checkpoint_batch_*.parquet"),
        key=lambda p: int(re.search(r"(\d+)", p.name).group(1)),
    )

    processed = []
    start_batch = 1

    if existing_ckpts:
        for ckpt in existing_ckpts:
            idx = int(re.search(r"(\d+)", ckpt.name).group(1))
            processed.append(pd.read_parquet(ckpt))
            start_batch = max(start_batch, idx + 1)
        print(f"Resuming from {len(existing_ckpts)} checkpoint(s). Starting at batch {start_batch}...")

    for i, batch in enumerate(batches, start=1):
        if i < start_batch:
            continue
        print(f"  Batch {i}/{len(batches)}...")
        b = apply_complex_roads_mapping(batch.copy())
        b = normalize_coordinate_columns(b)
        processed.append(b)

        ckpt_path = run_ckpt_dir / f"checkpoint_batch_{i}.parquet"
        b.to_parquet(ckpt_path, index=False)

    df_enriched = pd.concat(processed, ignore_index=True)
    df_enriched = normalize_coordinate_columns(df_enriched)
    if "is_complex" in df_enriched.columns:
        df_enriched["is_complex"] = df_enriched["is_complex"].fillna("NO")

    df_final = (
        pd.concat([df_master, df_enriched], ignore_index=True)
        if not df_master.empty
        else df_enriched
    )

    df_final = normalize_coordinate_columns(df_final)
    if "is_complex" not in df_final.columns:
        df_final = apply_complex_roads_mapping(df_final)
    else:
        df_final["is_complex"] = df_final["is_complex"].fillna("NO")

    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    temp_path = PROCESSED_DIR / "temp_master.xlsx"
    df_final.to_excel(temp_path, index=False)
    os.replace(temp_path, MASTER_FILE)

    shutil.rmtree(run_ckpt_dir, ignore_errors=True)
    print(f"ENRICHMENT_COMPLETE | Total master rows: {len(df_final)}")


if __name__ == "__main__":
    process_incremental_load()
