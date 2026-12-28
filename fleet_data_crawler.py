import pandas as pd
import requests
import time
import unicodedata
from pathlib import Path
from datetime import datetime
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
import urllib3

urllib3.disable_warnings()

BASE_DIR = Path(__file__).resolve().parent.parent / "data_lake" / "fleet"
MASTER_FLEET_FILE = BASE_DIR / "national_fleet_history.xlsx"

MONTHS_MAP = {
    "JANEIRO": 1, "FEVEREIRO": 2, "MARCO": 3, "MARÇO": 3, "ABRIL": 4,
    "MAIO": 5, "JUNHO": 6, "JULHO": 7, "AGOSTO": 8, "SETEMBRO": 9,
    "OUTUBRO": 10, "NOVEMBRO": 11, "DEZEMBRO": 12
}


def strip_accents(text: str) -> str:
    if not isinstance(text, str):
        return ""
    return "".join(
        c for c in unicodedata.normalize("NFKD", text)
        if not unicodedata.combining(c)
    )


def get_fleet_links(driver, year: int) -> dict:
    url = f"https://www.gov.br/transportes/pt-br/assuntos/transito/conteudo-Senatran/frota-de-veiculos-{year}"
    driver.get(url)
    try:
        WebDriverWait(driver, 10).until(
            EC.presence_of_element_located((By.TAG_NAME, "body"))
        )
    except Exception:
        pass

    links_dict = {}
    titles = driver.find_elements(
        By.XPATH,
        "//*[contains(translate(text(), 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'frota nacional')]"
    )

    for title in titles:
        text_norm = strip_accents(title.text).upper()
        month_val = next((num for name, num in MONTHS_MAP.items() if strip_accents(name) in text_norm), 0)
        if not month_val:
            continue

        try:
            link_element = title.find_element(
                By.XPATH,
                "following::a[contains(translate(text(), 'ABCDEFGHIJKLMNOPQRSTUVWXYZÇÍ', 'abcdefghijklmnopqrstuvwxyzci'), 'munic')][1]"
            )
            href = link_element.get_attribute("href")
            if href:
                links_dict[month_val] = href
        except Exception:
            pass

    return links_dict


def process_fleet_file(url: str, year: int, month: int) -> dict:
    BASE_DIR.mkdir(parents=True, exist_ok=True)
    temp_file = BASE_DIR / f"temp_{year}_{month}.xlsx"

    resp = requests.get(url, verify=False, timeout=120)
    resp.raise_for_status()
    with open(temp_file, "wb") as f:
        f.write(resp.content)

    df_sp = pd.DataFrame()
    try:
        for skip in range(6):
            try:
                df = pd.read_excel(temp_file, skiprows=skip)
                df.columns = [strip_accents(str(c)).strip().upper() for c in df.columns]
                if "UF" in df.columns and "MUNICIPIO" in df.columns:
                    uf = df["UF"].astype(str).str.upper().str.strip()
                    mun = df["MUNICIPIO"].astype(str).apply(strip_accents).str.upper().str.strip()
                    df_sp = df[(uf == "SP") & (mun.str.contains("SAO PAULO"))]
                    if not df_sp.empty:
                        break
            except Exception:
                continue
    finally:
        temp_file.unlink(missing_ok=True)

    if df_sp.empty:
        raise ValueError("Target city not found in downloaded file.")

    row = df_sp.iloc[0]
    total_col = next((c for c in row.index if "TOTAL" in str(c).upper()), None)
    total_val = int(pd.to_numeric(row.get(total_col, 0), errors="coerce") or 0) if total_col else 0

    return {
        "date_ref": f"{month:02d}/{year}",
        "year": int(year),
        "month": int(month),
        "total_vehicles": total_val,
    }


def run_crawler():
    BASE_DIR.mkdir(parents=True, exist_ok=True)

    options = Options()
    options.add_argument("--headless=new")
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--disable-gpu")
    driver = webdriver.Chrome(options=options)

    try:
        df_history = pd.read_excel(MASTER_FLEET_FILE) if MASTER_FLEET_FILE.exists() else pd.DataFrame()

        current_year = datetime.now().year
        years_to_check = [current_year, current_year - 1] if datetime.now().month <= 2 else [current_year]

        new_rows = []
        for y in years_to_check:
            links = get_fleet_links(driver, y)
            for month, link in sorted(links.items()):
                print(f"Fetching fleet data for {month:02d}/{y}...")
                try:
                    new_rows.append(process_fleet_file(link, y, month))
                except Exception as e:
                    print(f"Skipping {month}/{y}: {e}")

        if new_rows:
            df_new = pd.DataFrame(new_rows)
            if not df_history.empty:
                df_history = pd.concat([df_history, df_new], ignore_index=True)
            else:
                df_history = df_new

            subset = [c for c in ["year", "month"] if c in df_history.columns]
            if subset:
                df_history = df_history.sort_values(subset).drop_duplicates(subset=subset, keep="last")

            df_history.to_excel(MASTER_FLEET_FILE, index=False)
            print(f"FLEET_CRAWL_COMPLETE | Total rows: {len(df_history)}")
        else:
            print("FLEET_CRAWL_COMPLETE | No new data available.")
    finally:
        driver.quit()


if __name__ == "__main__":
    run_crawler()
