import os
import sys
import unicodedata
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests
import urllib3
from dotenv import load_dotenv
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait

SCRIPT_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=SCRIPT_DIR / ".env")

VERIFY_SSL = os.getenv("VERIFY_SSL", "true").lower() == "true"
if not VERIFY_SSL:
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

BASE_DIR = SCRIPT_DIR.parent / "data_lake" / "fleet"
MASTER_FLEET_FILE = BASE_DIR / "national_fleet_history.xlsx"

MONTHS_MAP = {
    "JANEIRO": 1,
    "FEVEREIRO": 2,
    "MARCO": 3,
    "MARÇO": 3,
    "ABRIL": 4,
    "MAIO": 5,
    "JUNHO": 6,
    "JULHO": 7,
    "AGOSTO": 8,
    "SETEMBRO": 9,
    "OUTUBRO": 10,
    "NOVEMBRO": 11,
    "DEZEMBRO": 12,
}


def strip_accents(text: str) -> str:
    if not isinstance(text, str):
        return ""
    return "".join(
        c for c in unicodedata.normalize("NFKD", text)
        if not unicodedata.combining(c)
    )


def parse_total_value(raw_val) -> int:
    if isinstance(raw_val, str):
        s = raw_val.strip()
        if "," in s and "." in s:
            s = s.replace(".", "").replace(",", ".")
        elif "," in s:
            s = s.replace(",", ".")
        elif s.count(".") > 1:
            s = s.replace(".", "")
        raw_val = s
    val = pd.to_numeric(raw_val, errors="coerce")
    return 0 if pd.isna(val) else int(val)


def get_fleet_links(driver, year: int) -> dict:
    url = (
        "https://www.gov.br/transportes/pt-br/assuntos/transito/"
        f"conteudo-Senatran/frota-de-veiculos-{year}"
    )
    driver.get(url)

    try:
        WebDriverWait(driver, 15).until(
            EC.presence_of_element_located((By.TAG_NAME, "body"))
        )
    except Exception:
        pass

    links_dict = {}
    titles = driver.find_elements(
        By.XPATH,
        "//*[contains(translate(text(), 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', "
        "'abcdefghijklmnopqrstuvwxyz'), 'frota nacional')]",
    )

    for title in titles:
        text_norm = strip_accents(title.text).upper()
        month_val = next(
            (num for name, num in MONTHS_MAP.items() if strip_accents(name) in text_norm),
            0,
        )
        if not month_val:
            continue

        try:
            link_element = title.find_element(
                By.XPATH,
                "following::a[contains(translate(text(), 'ABCDEFGHIJKLMNOPQRSTUVWXYZÇÍ', "
                "'abcdefghijklmnopqrstuvwxyzci'), 'munic')][1]",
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

    resp = requests.get(url, verify=VERIFY_SSL, timeout=120)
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
                    mun = (
                        df["MUNICIPIO"]
                        .astype(str)
                        .apply(strip_accents)
                        .str.upper()
                        .str.strip()
                    )
                    df_sp = df[(uf == "SP") & (mun == "SAO PAULO")]
                    if not df_sp.empty:
                        break
            except Exception:
                continue
    finally:
        temp_file.unlink(missing_ok=True)

    if df_sp.empty:
        raise ValueError(f"Target city (SAO PAULO/SP) not found in file {year}-{month:02d}.")

    row = df_sp.iloc[0]
    if "TOTAL" not in row.index:
        raise ValueError(f"Column 'TOTAL' not found in file {year}-{month:02d}.")

    total_val = parse_total_value(row.get("TOTAL"))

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
        df_history = (
            pd.read_excel(MASTER_FLEET_FILE)
            if MASTER_FLEET_FILE.exists()
            else pd.DataFrame()
        )

        today = datetime.now()
        current_year = today.year
        years_to_check = (
            [current_year, current_year - 1]
            if today.month <= 2
            else [current_year]
        )

        new_rows = []
        failed_attempts = 0
        total_links_found = 0

        for y in years_to_check:
            links = get_fleet_links(driver, y)
            total_links_found += len(links)

            for month, link in sorted(links.items()):
                print(f"Fetching fleet data for {month:02d}/{y}...")
                try:
                    new_rows.append(process_fleet_file(link, y, month))
                except Exception as e:
                    failed_attempts += 1
                    print(f"Skipping {month:02d}/{y}: {e}")

        if new_rows:
            df_new = pd.DataFrame(new_rows)
            df_history = (
                pd.concat([df_history, df_new], ignore_index=True)
                if not df_history.empty
                else df_new
            )

            subset = [c for c in ["year", "month"] if c in df_history.columns]
            if subset:
                df_history = (
                    df_history
                    .sort_values(subset)
                    .drop_duplicates(subset=subset, keep="last")
                )

            df_history.to_excel(MASTER_FLEET_FILE, index=False)
            if failed_attempts > 0:
                print(f"Warning: {failed_attempts} month(s) failed while others succeeded.")
            print(f"FLEET_CRAWL_COMPLETE | Total rows: {len(df_history)}")

        elif failed_attempts > 0:
            print(
                f"FLEET_CRAWL_FAILED | {failed_attempts} attempt(s) failed "
                f"(links found: {total_links_found})."
            )
            sys.exit(1)

        else:
            print(
                f"FLEET_CRAWL_PENDING | No new data available yet "
                f"(links found: {total_links_found})."
            )

    finally:
        driver.quit()


if __name__ == "__main__":
    run_crawler()
