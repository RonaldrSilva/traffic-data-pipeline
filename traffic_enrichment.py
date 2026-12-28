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
CHECKPOINT_DIR = PROCESSED_DIR / "checkpoints_resilientes"
MASTER_FILE = PROCESSED_DIR / "master_mobility_data.xlsx"


def _file_signature(file_path: Path) -> str:
    """Cria assinatura única (nome + tamanho + hash parcial) para isolar checkpoints."""
    name = file_path.name
    size = file_path.stat().st_size
    digest = hashlib.md5(f"{name}_{size}".encode()).hexdigest()[:8]
    return f"{file_path.stem}_{digest}"


def normalize_coordinate_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    - Remove colunas duplicadas geradas pelo Excel/pandas (latitude.1, longitude.1...)
    - Renomeia latitude_geocode/longitude_geocode -> latitude/longitude
    - Fallback para latitude_original/longitude_original quando necessário
    """
    if df is None or df.empty:
        return df

    df = df.copy()

    # remove duplicatas (.1, .2)
    dups = [c for c in df.columns if re.match(r'^(latitude|longitude)\.\d+$', str(c))]
    if dups:
        df = df.drop(columns=dups)

    # renomeia _geocode
    if 'latitude_geocode' in df.columns:
        if 'latitude' not in df.columns:
            df = df.rename(columns={'latitude_geocode': 'latitude'})
        else:
            geo = pd.to_numeric(df['latitude_geocode'], errors='coerce')
            atual = pd.to_numeric(df['latitude'], errors='coerce')
            df['latitude'] = geo.where(geo.notna(), atual)
            df = df.drop(columns=['latitude_geocode'])

    if 'longitude_geocode' in df.columns:
        if 'longitude' not in df.columns:
            df = df.rename(columns={'longitude_geocode': 'longitude'})
        else:
            geo = pd.to_numeric(df['longitude_geocode'], errors='coerce')
            atual = pd.to_numeric(df['longitude'], errors='coerce')
            df['longitude'] = geo.where(geo.notna(), atual)
            df = df.drop(columns=['longitude_geocode'])

    # fallback para coordenadas originais
    if 'latitude' in df.columns and 'latitude_original' in df.columns:
        orig = pd.to_numeric(df['latitude_original'], errors='coerce')
        atual = pd.to_numeric(df['latitude'], errors='coerce')
        df['latitude'] = atual.where(atual.notna(), orig)

    if 'longitude' in df.columns and 'longitude_original' in df.columns:
        orig = pd.to_numeric(df['longitude_original'], errors='coerce')
        atual = pd.to_numeric(df['longitude'], errors='coerce')
        df['longitude'] = atual.where(atual.notna(), orig)

    return df


def apply_complex_roads_mapping(df: pd.DataFrame) -> pd.DataFrame:
    print("Mapping complex road structures...")
    mapping_file = BASE_DIR / "auxiliary" / "complex_roads_map.xlsx"

    if not mapping_file.exists():
        df['complex_road_name'] = None
        df['is_complex'] = 'NO'
        return df

    df_map = pd.read_excel(mapping_file)
    df_map['road_code'] = df_map['road_code'].astype(str).str.replace(r'\.0$', '', regex=True)
    df['temp_code'] = df['codlog'].astype(str).str.replace(r'\.0$', '', regex=True)

    code_dict = df_map.set_index('road_code')['is_complex'].to_dict()
    df['complex_road_name'] = df['temp_code'].map(code_dict)

    fallback_col = 'street_name_source' if 'street_name_source' in df.columns else 'logradouro'
    df['complex_road_name'] = df['complex_road_name'].combine_first(df[fallback_col])
    df['is_complex'] = df['temp_code'].map(code_dict).notna().map({True: 'YES', False: 'NO'})

    return df.drop(columns=['temp_code'])


def process_incremental_load(batch_size: int = 1000):
    files = glob.glob(os.path.join(RAW_DIR, "incidents_*.xlsx"))
    if not files:
        print("No raw files found.")
        return

    latest_file = Path(max(files, key=os.path.getmtime))
    print(f"Reading latest raw file: {latest_file.name}")
    df_new = pd.read_excel(latest_file)
    df_new['id_sinistro'] = df_new['id_sinistro'].astype(str)

    processed_ids = set()
    df_master = pd.DataFrame()
    if MASTER_FILE.exists():
        df_master = pd.read_excel(MASTER_FILE)
        df_master['id_sinistro'] = df_master['id_sinistro'].astype(str)
        df_master = normalize_coordinate_columns(df_master)
        processed_ids = set(df_master['id_sinistro'].unique())

    df_delta = df_new[~df_new['id_sinistro'].isin(processed_ids)].copy()
    if df_delta.empty:
        print("No new records to process. Master file is up to date.")
        return

    print(f"Processing {len(df_delta)} new records in batches of {batch_size}...")

    # Checkpoint isolado por arquivo
    sig = _file_signature(latest_file)
    run_ckpt_dir = CHECKPOINT_DIR / sig
    run_ckpt_dir.mkdir(parents=True, exist_ok=True)

    batches = [df_delta.iloc[i:i + batch_size] for i in range(0, len(df_delta), batch_size)]
    processed_batches = []

    # Retoma de checkpoint se existir
    existing_ckpts = sorted(run_ckpt_dir.glob("checkpoint_batch_*.parquet"),
                            key=lambda p: int(re.search(r'(\d+)', p.name).group(1)))
    start_batch = 1
    if existing_ckpts:
        last_ckpt = existing_ckpts[-1]
        idx = int(re.search(r'(\d+)', last_ckpt.name).group(1))
        processed_batches.append(pd.read_parquet(last_ckpt))
        start_batch = idx + 1
        print(f"Resuming from checkpoint batch {idx}...")

    for i, batch in enumerate(batches, start=1):
        if i < start_batch:
            continue
        print(f"  Processing batch {i}/{len(batches)}...")
        batch_mapped = apply_complex_roads_mapping(batch.copy())
        batch_mapped = normalize_coordinate_columns(batch_mapped)
        processed_batches.append(batch_mapped)

        # Salva checkpoint a cada lote
        ckpt_path = run_ckpt_dir / f"checkpoint_batch_{i}.parquet"
        batch_mapped.to_parquet(ckpt_path, index=False)

    df_enriched = pd.concat(processed_batches, ignore_index=True)

    if not df_master.empty:
        df_final = pd.concat([df_master, df_enriched], ignore_index=True)
    else:
        df_final = df_enriched

    df_final = normalize_coordinate_columns(df_final)
    if 'is_complex' in df_final.columns:
        df_final['is_complex'] = df_final['is_complex'].fillna('NO')

    temp_path = PROCESSED_DIR / "temp_master.xlsx"
    df_final.to_excel(temp_path, index=False)
    shutil.copy2(temp_path, MASTER_FILE)
    temp_path.unlink()

    # Limpa checkpoints após sucesso
    shutil.rmtree(run_ckpt_dir, ignore_errors=True)
    print(f"Incremental load finished successfully. Total master rows: {len(df_final)}")


if __name__ == "__main__":
    process_incremental_load()
