import pandas as pd
import shutil
import glob
import os
import re
import hashlib
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent / "data_lake"
RAW_DIR = BASE_DIR / "raw"
PROCESSED_DIR = BASE_DIR / "processed"
CHECKPOINT_ROOT = PROCESSED_DIR / "checkpoints_resilientes"
MASTER_FILE = PROCESSED_DIR / "master_mobility_data.xlsx"


def _file_signature(file_path: Path) -> str:
    size = file_path.stat().st_size
    digest = hashlib.md5(f"{file_path.name}_{size}".encode()).hexdigest()[:8]
    return f"{file_path.stem}_{digest}"


def normalize_coordinate_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    1. Remove colunas duplicadas geradas pelo Excel/pandas (latitude.1, longitude.1, ...)
    2. Renomeia latitude_geocode/longitude_geocode -> latitude/longitude
    3. Fallback para latitude_original/longitude_original quando a coordenada final estiver vazia
    """
    if df is None or df.empty:
        return df

    df = df.copy()

    dups = [c for c in df.columns if re.match(r'^(latitude|longitude)\.\d+$', str(c))]
    if dups:
        df = df.drop(columns=dups)

    if 'latitude_geocode' in df.columns:
        if 'latitude' not in df.columns:
            df = df.rename(columns={'latitude_geocode': 'latitude'})
        else:
            geo = pd.to_numeric(df['latitude_geocode'], errors='coerce')
            cur = pd.to_numeric(df['latitude'], errors='coerce')
            df['latitude'] = geo.where(geo.notna(), cur)
            df = df.drop(columns=['latitude_geocode'])

    if 'longitude_geocode' in df.columns:
        if 'longitude' not in df.columns:
            df = df.rename(columns={'longitude_geocode': 'longitude'})
        else:
            geo = pd.to_numeric(df['longitude_geocode'], errors='coerce')
            cur = pd.to_numeric(df['longitude'], errors='coerce')
            df['longitude'] = geo.where(geo.notna(), cur)
            df = df.drop(columns=['longitude_geocode'])

    if 'latitude' in df.columns and 'latitude_original' in df.columns:
        orig = pd.to_numeric(df['latitude_original'], errors='coerce')
        cur = pd.to_numeric(df['latitude'], errors='coerce')
        df['latitude'] = cur.where(cur.notna(), orig)

    if 'longitude' in df.columns and 'longitude_original' in df.columns:
        orig = pd.to_numeric(df['longitude_original'], errors='coerce')
        cur = pd.to_numeric(df['longitude'], errors='coerce')
        df['longitude'] = cur.where(cur.notna(), orig)

    dups_after = [c for c in df.columns if re.match(r'^(latitude|longitude)\.\d+$', str(c))]
    if dups_after:
        df = df.drop(columns=dups_after)

    return df


def apply_complex_roads_mapping(df: pd.DataFrame) -> pd.DataFrame:
    print("Mapping complex road structures...")
    mapping_file = BASE_DIR / "auxiliary" / "complex_roads_map.xlsx"

    if 'codlog' not in df.columns:
        df['complex_road_name'] = None
        df['is_complex'] = 'NO'
        return df

    if not mapping_file.exists():
        print("Complex roads mapping file not found. Filling defaults.")
        df['complex_road_name'] = None
        df['is_complex'] = 'NO'
        return df

    df_map = pd.read_excel(mapping_file)
    df_map['road_code'] = df_map['road_code'].astype(str).str.replace(r'\.0$', '', regex=True)

    df['temp_code'] = df['codlog'].astype(str).str.replace(r'\.0$', '', regex=True)
    code_dict = df_map.set_index('road_code')['is_complex'].to_dict()

    df['complex_road_name'] = df['temp_code'].map(code_dict)

    fallback_col = 'street_name_source' if 'street_name_source' in df.columns else (
        'logradouro' if 'logradouro' in df.columns else None
    )
    if fallback_col:
        df['complex_road_name'] = df['complex_road_name'].combine_first(df[fallback_col])

    df['is_complex'] = df['temp_code'].map(code_dict).notna().map({True: 'YES', False: 'NO'})
    df = df.drop(columns=['temp_code'])

    complex_count = (df['is_complex'] == 'YES').sum()
    print(f"Complex roads mapping done: {complex_count} YES / {len(df) - complex_count} NO")
    return df


def process_incremental_load(batch_size: int = 1000):
    files = glob.glob(os.path.join(RAW_DIR, "incidents_*.xlsx"))
    if not files:
        print("No raw files found.")
        return

    latest_file = Path(max(files, key=os.path.getmtime))
    print(f"Reading raw file: {latest_file.name}")
    df_new = pd.read_excel(latest_file)
    df_new['id_sinistro'] = df_new['id_sinistro'].astype(str)

    df_master = pd.DataFrame()
    processed_ids = set()
    if MASTER_FILE.exists():
        df_master = pd.read_excel(MASTER_FILE)
        df_master['id_sinistro'] = df_master['id_sinistro'].astype(str)
        df_master = normalize_coordinate_columns(df_master)
        processed_ids = set(df_master['id_sinistro'].unique())

    df_delta = df_new[~df_new['id_sinistro'].isin(processed_ids)].copy()
    if df_delta.empty:
        print("No new records to process. Master is up to date.")
        return

    print(f"Processing {len(df_delta)} new records in batches of {batch_size}...")

    # Checkpoint isolado por arquivo (nome + tamanho + hash)
    sig = _file_signature(latest_file)
    run_ckpt_dir = CHECKPOINT_ROOT / sig
    run_ckpt_dir.mkdir(parents=True, exist_ok=True)

    batches = [df_delta.iloc[i:i + batch_size] for i in range(0, len(df_delta), batch_size)]
    processed = []

    existing_ckpts = sorted(
        run_ckpt_dir.glob("checkpoint_batch_*.parquet"),
        key=lambda p: int(re.search(r'(\d+)', p.name).group(1))
    )

    start_batch = 1
    if existing_ckpts:
        last = existing_ckpts[-1]
        idx = int(re.search(r'(\d+)', last.name).group(1))
        processed.append(pd.read_parquet(last))
        start_batch = idx + 1
        print(f"Resuming from checkpoint batch {idx}...")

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
    if 'is_complex' in df_enriched.columns:
        df_enriched['is_complex'] = df_enriched['is_complex'].fillna('NO')

    if not df_master.empty:
        df_final = pd.concat([df_master, df_enriched], ignore_index=True)
    else:
        df_final = df_enriched

    df_final = normalize_coordinate_columns(df_final)
    if 'is_complex' not in df_final.columns or df_final['is_complex'].isna().any():
        df_final = apply_complex_roads_mapping(df_final)
    else:
        df_final['is_complex'] = df_final['is_complex'].fillna('NO')

    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    temp_path = PROCESSED_DIR / "temp_master.xlsx"
    df_final.to_excel(temp_path, index=False)
    shutil.copy2(temp_path, MASTER_FILE)
    temp_path.unlink()

    # Limpa checkpoints após sucesso
    shutil.rmtree(run_ckpt_dir, ignore_errors=True)
    print(f"ENRICHMENT_COMPLETE | Total master rows: {len(df_final)}")


if __name__ == "__main__":
    process_incremental_load()
