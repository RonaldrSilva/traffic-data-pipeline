import glob
import os
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyodbc
from dotenv import load_dotenv

SCRIPT_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=SCRIPT_DIR / ".env")

SQL_SERVER = os.getenv("DB_SERVER")
DATABASE = os.getenv("DB_NAME")
USERNAME = os.getenv("DB_USER")
PASSWORD = os.getenv("DB_PASS")

BASE_PATH = SCRIPT_DIR.parent / "data_lake" / "raw"
CONN_STR = (
    "DRIVER={ODBC Driver 17 for SQL Server};"
    f"SERVER={SQL_SERVER};DATABASE={DATABASE};UID={USERNAME};PWD={PASSWORD};"
    "TrustServerCertificate=yes;"
)

SCHEMAS = {
    "incidents_data": """
        IF OBJECT_ID('dbo.incidents_data', 'U') IS NOT NULL DROP TABLE dbo.incidents_data;
        CREATE TABLE dbo.incidents_data (
            id_sinistro INT NOT NULL PRIMARY KEY,
            tipo_registro VARCHAR(35) NULL,
            data_sinistro DATE NULL,
            hora_sinistro TIME(0) NULL,
            dia_da_semana VARCHAR(20) NULL,
            turno VARCHAR(20) NULL,
            logradouro VARCHAR(255) NULL,
            numero_logradouro FLOAT NULL,
            tipo_via VARCHAR(50) NULL,
            tipo_local VARCHAR(30) NULL,
            latitude FLOAT NULL,
            longitude FLOAT NULL,
            tp_sinistro_primario VARCHAR(30) NULL,
            qtd_pedestre SMALLINT NULL,
            qtd_bicicleta SMALLINT NULL,
            qtd_motocicleta SMALLINT NULL,
            qtd_automovel SMALLINT NULL,
            qtd_onibus SMALLINT NULL,
            qtd_caminhao SMALLINT NULL,
            qtd_veic_outros SMALLINT NULL,
            qtd_veic_nao_disponivel SMALLINT NULL,
            qtd_gravidade_fatal SMALLINT NULL,
            qtd_gravidade_grave SMALLINT NULL,
            qtd_gravidade_leve SMALLINT NULL,
            qtd_gravidade_ileso SMALLINT NULL,
            qtd_gravidade_nao_disponivel SMALLINT NULL
        );
    """,
    "vehicles_data": """
        IF OBJECT_ID('dbo.vehicles_data', 'U') IS NOT NULL DROP TABLE dbo.vehicles_data;
        CREATE TABLE dbo.vehicles_data (
            id_sinistro INT NOT NULL,
            id_veiculo INT NOT NULL,
            marca_modelo VARCHAR(140) NULL,
            ano_fab SMALLINT NULL,
            ano_modelo SMALLINT NULL,
            cor_veiculo VARCHAR(30) NULL,
            tipo_veiculo VARCHAR(30) NULL,
            data_sinistro DATE NULL,
            CONSTRAINT PK_vehicles PRIMARY KEY (id_sinistro, id_veiculo),
            CONSTRAINT FK_vehicles_incidents FOREIGN KEY (id_sinistro)
                REFERENCES dbo.incidents_data (id_sinistro) ON DELETE CASCADE
        );
    """,
    "victims_data": """
        IF OBJECT_ID('dbo.victims_data', 'U') IS NOT NULL DROP TABLE dbo.victims_data;
        CREATE TABLE dbo.victims_data (
            id_sinistro INT NOT NULL,
            id_pessoa INT NOT NULL,
            id_veiculo INT NULL,
            tipo_via VARCHAR(30) NULL,
            tipo_veiculo_vitima VARCHAR(30) NULL,
            tipo_de_vitima VARCHAR(30) NULL,
            modo_transporte_vitima VARCHAR(30) NULL,
            sexo VARCHAR(20) NULL,
            idade SMALLINT NULL,
            gravidade_lesao VARCHAR(30) NULL,
            data_sinistro DATE NULL,
            data_obito DATE NULL,
            CONSTRAINT FK_victims_incidents FOREIGN KEY (id_sinistro)
                REFERENCES dbo.incidents_data (id_sinistro) ON DELETE CASCADE
        );
    """,
}

COLUNAS_ESPERADAS = {
    "incidents_data": [
        "id_sinistro", "tipo_registro", "data_sinistro", "hora_sinistro", "dia_da_semana",
        "turno", "logradouro", "numero_logradouro", "tipo_via", "tipo_local",
        "latitude", "longitude", "tp_sinistro_primario", "qtd_pedestre", "qtd_bicicleta",
        "qtd_motocicleta", "qtd_automovel", "qtd_onibus", "qtd_caminhao", "qtd_veic_outros",
        "qtd_veic_nao_disponivel", "qtd_gravidade_fatal", "qtd_gravidade_grave",
        "qtd_gravidade_leve", "qtd_gravidade_ileso", "qtd_gravidade_nao_disponivel",
    ],
    "vehicles_data": [
        "id_sinistro", "id_veiculo", "marca_modelo", "ano_fab", "ano_modelo",
        "cor_veiculo", "tipo_veiculo", "data_sinistro",
    ],
    "victims_data": [
        "id_sinistro", "id_pessoa", "id_veiculo", "tipo_via", "tipo_veiculo_vitima",
        "tipo_de_vitima", "modo_transporte_vitima", "sexo", "idade", "gravidade_lesao",
        "data_sinistro", "data_obito",
    ],
}


def normalize_columns(name) -> str:
    if pd.isna(name):
        return "unnamed_column"
    name = str(name).strip().lower()
    for a, b in [
        ("á", "a"), ("à", "a"), ("â", "a"), ("ã", "a"),
        ("é", "e"), ("ê", "e"), ("í", "i"),
        ("ó", "o"), ("ô", "o"), ("õ", "o"),
        ("ú", "u"), ("ç", "c"),
    ]:
        name = name.replace(a, b)
    name = re.sub(r"\s+", "_", name)
    return re.sub(r"[^a-z0-9_]", "", name)


def get_connection():
    return pyodbc.connect(CONN_STR, timeout=120)


def get_table_metadata(conn, table_name: str) -> dict:
    query = (
        "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, CHARACTER_MAXIMUM_LENGTH "
        "FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_NAME = ? AND TABLE_SCHEMA = 'dbo'"
    )
    cur = conn.cursor()
    try:
        cur.execute(query, (table_name,))
        return {
            r[0]: {"type": r[1].lower(), "nullable": r[2] == "YES", "max_len": r[3]}
            for r in cur.fetchall()
        }
    finally:
        cur.close()


def apply_sql_typing(df: pd.DataFrame, table_name: str, conn) -> pd.DataFrame:
    metadata = get_table_metadata(conn, table_name)
    for col in df.columns:
        if col not in metadata:
            continue
        tipo = metadata[col]["type"]
        nullable = metadata[col]["nullable"]
        max_len = metadata[col]["max_len"]

        if "date" in tipo or "time" in tipo:
            vals = df[col].astype(str).replace({"nan": None, "NaT": None, "None": None, "": None})
            dt = pd.to_datetime(vals, dayfirst=True, errors="coerce")
            if tipo == "date":
                df[col] = dt.dt.strftime("%Y-%m-%d")
            elif "time" in tipo:
                df[col] = dt.dt.strftime("%H:%M:%S")
            else:
                df[col] = dt.dt.strftime("%Y-%m-%d %H:%M:%S")
            df[col] = df[col].where(pd.notnull(df[col]), None)
        elif tipo in ["int", "smallint", "tinyint", "bigint", "bit"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")
            if not nullable:
                df[col] = df[col].fillna(0).astype(int)
            else:
                df[col] = df[col].astype("Int64")
        elif tipo in ["float", "decimal", "numeric", "real", "money"]:
            df[col] = pd.to_numeric(
                df[col].apply(lambda x: str(x).replace(",", ".") if isinstance(x, str) else x),
                errors="coerce",
            )
            if not nullable:
                df[col] = df[col].fillna(0.0)
            else:
                df[col] = df[col].where(pd.notnull(df[col]), None)
        elif "char" in tipo or "text" in tipo:
            df[col] = df[col].astype(str).replace(
                {"nan": None, "None": None, "NaT": None, "<NA>": None, "": None}
            )
            if max_len and max_len > 0:
                df[col] = df[col].apply(lambda x: x[:max_len] if isinstance(x, str) else None)
    return df


def backup_tables(cursor, tables: list):
    print("Running backup routine (single rolling backup per table)...")
    for table in tables:
        bkp_table = f"{table}_bkp"
        try:
            cursor.execute(f"SELECT OBJECT_ID('dbo.{table}', 'U')")
            if cursor.fetchone()[0] is not None:
                cursor.execute(
                    f"IF OBJECT_ID('dbo.{bkp_table}', 'U') IS NOT NULL DROP TABLE dbo.{bkp_table}"
                )
                cursor.execute(f"SELECT * INTO dbo.{bkp_table} FROM dbo.{table}")
                print(f"  Backup created: {bkp_table}")
        except Exception as e:
            print(f"Backup failed for {table}: {e}")


def drop_external_fk_if_exists(cursor):
    try:
        cursor.execute(
            """
            IF OBJECT_ID('dbo.Fact_Urban_Mobility_Processed', 'U') IS NOT NULL
               AND EXISTS (
                   SELECT 1 FROM sys.foreign_keys
                   WHERE name = 'fk_mobility_incidents_parent'
               )
            BEGIN
                ALTER TABLE dbo.Fact_Urban_Mobility_Processed
                DROP CONSTRAINT fk_mobility_incidents_parent;
            END
            """
        )
    except Exception as e:
        print(f"Warning dropping external FK: {e}")


def recreate_external_fk_if_exists(cursor):
    try:
        cursor.execute(
            """
            IF OBJECT_ID('dbo.Fact_Urban_Mobility_Processed', 'U') IS NOT NULL
               AND OBJECT_ID('dbo.incidents_data', 'U') IS NOT NULL
               AND NOT EXISTS (
                   SELECT 1 FROM sys.foreign_keys
                   WHERE name = 'fk_mobility_incidents_parent'
               )
            BEGIN
                ALTER TABLE dbo.Fact_Urban_Mobility_Processed WITH NOCHECK
                ADD CONSTRAINT fk_mobility_incidents_parent
                    FOREIGN KEY (id_sinistro)
                    REFERENCES dbo.incidents_data (id_sinistro)
                    ON DELETE CASCADE
                    ON UPDATE CASCADE;
            END
            """
        )
    except Exception as e:
        print(f"Warning recreating external FK: {e}")


def process_table_df(df: pd.DataFrame, table_name: str, conn) -> pd.DataFrame:
    df.columns = [normalize_columns(c) for c in df.columns]
    expected = COLUNAS_ESPERADAS[table_name]
    out = pd.DataFrame(columns=expected)

    for target in expected:
        out[target] = df[target] if target in df.columns else None

    out = apply_sql_typing(out, table_name, conn)

    if table_name == "incidents_data":
        out = out.drop_duplicates(subset=["id_sinistro"], keep="first")
    elif table_name == "vehicles_data":
        out = out.drop_duplicates(subset=["id_sinistro", "id_veiculo"], keep="first")
    elif table_name == "victims_data":
        out = out.drop_duplicates(subset=["id_sinistro", "id_pessoa"], keep="first")

    return out


def load_data():
    search_map = {
        "incidents_data": "incidents_*.xlsx",
        "victims_data": "victims_*.xlsx",
        "vehicles_data": "vehicles_*.xlsx",
    }

    found_files = {
        table: glob.glob(os.path.join(BASE_PATH, pattern))
        for table, pattern in search_map.items()
    }

    # Aborta sem alterar o banco se não houver arquivo pai (incidents)
    if not found_files["incidents_data"]:
        print("No incident files found in data_lake/raw. Aborting without touching database.")
        print("DB_SYNC_EMPTY | No incident files found.")
        return

    latest_incidents_file = max(found_files["incidents_data"], key=os.path.getmtime)
    df_incidents_raw = pd.read_excel(latest_incidents_file)
    if df_incidents_raw.empty:
        print(f"Incident file {os.path.basename(latest_incidents_file)} is empty. Aborting.")
        print("DB_SYNC_EMPTY | Incident file is empty.")
        return

    conn = get_connection()
    try:
        cursor = conn.cursor()
        cursor.fast_executemany = True

        tables = ["victims_data", "vehicles_data", "incidents_data"]
        backup_tables(cursor, tables)
        conn.commit()

        print("Dropping external FK and cleaning target tables...")
        drop_external_fk_if_exists(cursor)
        conn.commit()

        for t in tables:
            cursor.execute(f"IF OBJECT_ID('dbo.{t}', 'U') IS NOT NULL DROP TABLE dbo.{t}")
        conn.commit()

        for schema_sql in [
            SCHEMAS["incidents_data"],
            SCHEMAS["vehicles_data"],
            SCHEMAS["victims_data"],
        ]:
            cursor.execute(schema_sql)
            conn.commit()

        total_loaded = 0
        incidents_loaded = 0

        for table in ["incidents_data", "victims_data", "vehicles_data"]:
            files = found_files[table]
            if not files:
                print(f"No files found for {table}")
                continue

            if table == "incidents_data":
                latest_file = latest_incidents_file
                df = df_incidents_raw.copy()
            else:
                latest_file = max(files, key=os.path.getmtime)
                df = pd.read_excel(latest_file)

            print(f"Processing {os.path.basename(latest_file)} -> {table}")
            df_proc = process_table_df(df, table, conn)

            cols_sql = [f"[{c}]" for c in df_proc.columns]
            sql_insert = (
                f"INSERT INTO dbo.{table} ({','.join(cols_sql)}) "
                f"VALUES ({','.join(['?'] * len(cols_sql))})"
            )

            data = []
            for row in df_proc.itertuples(index=False, name=None):
                vals = []
                for v in row:
                    if pd.isna(v) or v == "" or str(v).strip().upper() in ["NAN", "NAT", "NONE", "<NA>"]:
                        vals.append(None)
                    elif isinstance(v, (np.integer, np.int64)):
                        vals.append(int(v))
                    elif isinstance(v, (np.floating, np.float64)):
                        vals.append(float(v))
                    else:
                        vals.append(v)
                data.append(tuple(vals))

            if not data:
                continue

            try:
                cursor.fast_executemany = True
                cursor.executemany(sql_insert, data)
                conn.commit()
                print(f"Fast insert OK for {table} ({len(data)} rows).")
            except Exception as e_batch:
                print(f"Fast batch failed for {table}: {e_batch}. Falling back to safe batches...")
                conn.rollback()
                cursor.fast_executemany = False
                batch_size = 10000
                already_committed = 0

                try:
                    for i in range(0, len(data), batch_size):
                        lote = data[i:i + batch_size]
                        cursor.executemany(sql_insert, lote)
                        conn.commit()
                        already_committed = i + len(lote)
                        print(f"  Safe batch progress: {already_committed}/{len(data)}")
                    print(f"Safe batch completed for {table}.")
                except Exception as e_safe:
                    print(
                        f"Safe batch failed: {e_safe}. "
                        f"Continuing row-by-row from index {already_committed}..."
                    )
                    conn.rollback()
                    for i in range(already_committed, len(data)):
                        reg = data[i]
                        try:
                            cursor.execute(sql_insert, reg)
                            if (i + 1) % 5000 == 0:
                                conn.commit()
                        except Exception as e_row:
                            print(f"Row {i + 2} error: {e_row}\nData: {reg}")
                            conn.rollback()
                            sys.exit(1)
                    conn.commit()

            total_loaded += len(data)
            if table == "incidents_data":
                incidents_loaded = len(data)

        if incidents_loaded > 0:
            recreate_external_fk_if_exists(cursor)
            conn.commit()

    finally:
        conn.close()

    if total_loaded > 0:
        print(f"DB_SYNC_COMPLETE | Total rows loaded: {total_loaded}")
    else:
        print("DB_SYNC_EMPTY | No rows loaded.")


if __name__ == "__main__":
    load_data()
