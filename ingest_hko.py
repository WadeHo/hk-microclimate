"""Hong Kong Observatory (HKO) Microclimate & Cooling-Load Time-Series Pipeline.

Fetches official HKO regional 10-minute CSV feeds (temperature, relative humidity,
and wind), aligns timestamps to Asia/Hong_Kong and UTC, computes psychrometric
engineering metrics (dew point, Stull wet-bulb temperature, humidity ratio,
specific enthalpy, and ASHRAE TC 9.9 recommended data-center envelope flag),
runs automated data-quality assertions, and atomically updates an incremental
Parquet dataset.

Usage:
    python ingest_hko.py              # Live fetch & append to data/hk_microclimate.parquet
    python ingest_hko.py --self-test  # Offline self-test verifying formulas, dedup & atomic I/O
"""

from __future__ import annotations

import argparse
import io
import math
import os
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Dict
from hf_sync import sync_monthly_parquet_to_hf

import numpy as np
import pandas as pd
import requests

HKO_URLS: Dict[str, str] = {
    "temperature": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_1min_temperature.csv",
    "humidity": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_1min_humidity.csv",
    "wind": "https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_10min_wind.csv",
}

STANDARD_PRESSURE_KPA = 101.325
DATA_DIR = Path("data")
PARQUET_PATH = DATA_DIR / "hk_microclimate.parquet"
QUALITY_LOG_PATH = DATA_DIR / "quality_log.csv"


def fetch_csv_text(url: str, timeout: int = 20) -> str:
    """Download an HKO CSV endpoint as UTF-8 text."""
    resp = requests.get(url, timeout=timeout)
    resp.raise_for_status()
    resp.encoding = "utf-8-sig"
    return resp.text


def _normalize_col(df: pd.DataFrame, keyword: str) -> str | None:
    """Find the first column whose lowercase name contains keyword."""
    for col in df.columns:
        if keyword in col.strip().lower():
            return col
    return None


def parse_hko_timestamp(series: pd.Series) -> pd.Series:
    """Parse HKO YYYYMMDDHHMM strings into timezone-aware Asia/Hong_Kong timestamps."""
    cleaned = series.astype(str).str.strip().str.replace(r"\.0$", "", regex=True)
    dt_naive = pd.to_datetime(cleaned, format="%Y%m%d%H%M", errors="coerce")
    return dt_naive.dt.tz_localize("Asia/Hong_Kong")


def parse_temperature_csv(csv_text: str) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(csv_text))
    df.columns = [c.strip() for c in df.columns]
    dt_col = _normalize_col(df, "date time") or df.columns[0]
    st_col = _normalize_col(df, "station") or df.columns[1]
    val_col = _normalize_col(df, "temperature") or df.columns[2]

    out = pd.DataFrame(
        {
            "timestamp_hkt": parse_hko_timestamp(df[dt_col]),
            "station_name": df[st_col].astype(str).str.strip(),
            "air_temp_c": pd.to_numeric(df[val_col], errors="coerce"),
        }
    )
    return out.dropna(subset=["timestamp_hkt", "station_name"])


def parse_humidity_csv(csv_text: str) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(csv_text))
    df.columns = [c.strip() for c in df.columns]
    dt_col = _normalize_col(df, "date time") or df.columns[0]
    st_col = _normalize_col(df, "station") or df.columns[1]
    val_col = _normalize_col(df, "humidity") or df.columns[2]

    out = pd.DataFrame(
        {
            "timestamp_hkt": parse_hko_timestamp(df[dt_col]),
            "station_name": df[st_col].astype(str).str.strip(),
            "rel_humidity_pct": pd.to_numeric(df[val_col], errors="coerce"),
        }
    )
    return out.dropna(subset=["timestamp_hkt", "station_name"])


def parse_wind_csv(csv_text: str) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(csv_text))
    df.columns = [c.strip() for c in df.columns]
    dt_col = _normalize_col(df, "date time") or df.columns[0]
    st_col = _normalize_col(df, "station") or df.columns[1]
    dir_col = _normalize_col(df, "direction")
    spd_col = _normalize_col(df, "mean speed") or _normalize_col(df, "speed")
    gust_col = _normalize_col(df, "gust")

    out = pd.DataFrame(
        {
            "timestamp_hkt": parse_hko_timestamp(df[dt_col]),
            "station_name": df[st_col].astype(str).str.strip(),
            "wind_direction": df[dir_col].astype(str).str.strip() if dir_col else np.nan,
            "wind_speed_kmh": pd.to_numeric(df[spd_col], errors="coerce") if spd_col else np.nan,
            "wind_gust_kmh": pd.to_numeric(df[gust_col], errors="coerce") if gust_col else np.nan,
        }
    )
    return out.dropna(subset=["timestamp_hkt", "station_name"])


def add_psychrometric_features(df: pd.DataFrame) -> pd.DataFrame:
    """Add engineering psychrometric & data-center free-cooling indicators."""
    out = df.copy()
    t = out["air_temp_c"].astype(float)
    rh = out["rel_humidity_pct"].astype(float)
    valid = t.notna() & rh.notna() & (rh > 0) & (rh <= 100)

    # 1. Dew Point (Magnus-Tetens formula, °C)
    a, b = 17.625, 243.04
    gamma = np.where(valid, np.log(rh / 100.0) + (a * t) / (b + t), np.nan)
    dew_point = np.where(valid, (b * gamma) / (a - gamma), np.nan)

    # 2. Wet-Bulb Temperature (Stull 2011 empirical formula, °C)
    wet_bulb = np.where(
        valid,
        t * np.arctan(0.151977 * np.sqrt(rh + 8.313659))
        + np.arctan(t + rh)
        - np.arctan(rh - 1.676331)
        + 0.00391838 * np.power(rh, 1.5) * np.arctan(0.023101 * rh)
        - 4.686035,
        np.nan,
    )

    # 3. Saturation vapor pressure (Tetens, kPa), humidity ratio (g/kg), specific enthalpy (kJ/kg)
    e_s = np.where(valid, 0.61078 * np.exp((17.27 * t) / (t + 237.3)), np.nan)
    e_v = np.where(valid, (rh / 100.0) * e_s, np.nan)
    w_kg_kg = np.where(valid, 0.62198 * e_v / (STANDARD_PRESSURE_KPA - e_v), np.nan)
    enthalpy = np.where(valid, 1.006 * t + w_kg_kg * (2501.0 + 1.86 * t), np.nan)

    # 4. ASHRAE TC 9.9 Recommended Data Center Envelope (18-27°C, DP 5.5-15°C, RH <= 60%)
    ashrae_ok = pd.Series(pd.NA, index=out.index, dtype="boolean")
    ashrae_ok.loc[valid] = (
        (t.loc[valid] >= 18.0)
        & (t.loc[valid] <= 27.0)
        & (pd.Series(dew_point, index=out.index).loc[valid] >= 5.5)
        & (pd.Series(dew_point, index=out.index).loc[valid] <= 15.0)
        & (rh.loc[valid] <= 60.0)
    )

    out["dew_point_c"] = np.round(dew_point, 2)
    out["wet_bulb_c"] = np.round(wet_bulb, 2)
    out["humidity_ratio_g_kg"] = np.round(w_kg_kg * 1000.0, 2)
    out["enthalpy_kj_kg"] = np.round(enthalpy, 2)
    out["ashrae_a1_recommended"] = ashrae_ok
    return out


def merge_feeds(temp_df: pd.DataFrame, hum_df: pd.DataFrame, wind_df: pd.DataFrame) -> pd.DataFrame:
    merged = temp_df.merge(hum_df, on=["timestamp_hkt", "station_name"], how="outer")
    merged = merged.merge(wind_df, on=["timestamp_hkt", "station_name"], how="outer")
    merged["timestamp_utc"] = merged["timestamp_hkt"].dt.tz_convert("UTC")
    merged = add_psychrometric_features(merged)

    cols = [
        "timestamp_hkt",
        "timestamp_utc",
        "station_name",
        "air_temp_c",
        "rel_humidity_pct",
        "wind_direction",
        "wind_speed_kmh",
        "wind_gust_kmh",
        "dew_point_c",
        "wet_bulb_c",
        "humidity_ratio_g_kg",
        "enthalpy_kj_kg",
        "ashrae_a1_recommended",
    ]
    merged = merged[cols].drop_duplicates(subset=["timestamp_hkt", "station_name"], keep="last")
    return merged.sort_values(["timestamp_hkt", "station_name"]).reset_index(drop=True)


def run_quality_assertions(df: pd.DataFrame) -> Dict[str, object]:
    """Fail-fast data quality checks before atomic write."""
    if df.empty:
        raise ValueError("Merged HKO dataframe is empty.")

    dup_count = int(df.duplicated(subset=["timestamp_hkt", "station_name"]).sum())
    if dup_count != 0:
        raise AssertionError(f"Primary key violation: {dup_count} duplicate rows found.")

    valid_t = df["air_temp_c"].dropna()
    if not valid_t.empty and ((valid_t < 0.0) | (valid_t > 45.0)).any():
        raise AssertionError("Temperature out of physical Hong Kong bounds (0..45 C).")

    valid_rh = df["rel_humidity_pct"].dropna()
    if not valid_rh.empty and ((valid_rh < 0.0) | (valid_rh > 100.0)).any():
        raise AssertionError("Relative humidity out of bounds (0..100%).")

    return {
        "run_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "rows_fetched": int(len(df)),
        "stations_with_temp": int(df["air_temp_c"].notna().sum()),
        "stations_with_rh": int(df["rel_humidity_pct"].notna().sum()),
        "stations_with_psychrometrics": int(df["enthalpy_kj_kg"].notna().sum()),
        "ashrae_free_cooling_stations": int(df["ashrae_a1_recommended"].fillna(False).sum()),
        "status": "OK",
    }


def atomic_append_parquet(new_df: pd.DataFrame, parquet_path: Path) -> int:
    """Append new rows, deduplicate on primary key, and write atomically."""
    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    if parquet_path.exists():
        existing = pd.read_parquet(parquet_path)
        combined = pd.concat([existing, new_df], ignore_index=True)
    else:
        combined = new_df.copy()

    combined = (
        combined.drop_duplicates(subset=["timestamp_hkt", "station_name"], keep="last")
        .sort_values(["timestamp_hkt", "station_name"])
        .reset_index(drop=True)
    )

    tmp_path = parquet_path.with_suffix(".parquet.tmp")
    combined.to_parquet(tmp_path, index=False)
    os.replace(tmp_path, parquet_path)
    return len(combined)


def append_quality_log(metrics: Dict[str, object], log_path: Path) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    row_df = pd.DataFrame([metrics])
    if log_path.exists():
        existing = pd.read_csv(log_path)
        out = pd.concat([existing, row_df], ignore_index=True)
    else:
        out = row_df
    tmp_path = log_path.with_suffix(".csv.tmp")
    out.to_csv(tmp_path, index=False)
    os.replace(tmp_path, log_path)


def run_self_test() -> None:
    """Offline self-test verifying parsing, psychrometrics, dedup, and atomic I/O."""
    sample_temp = (
        "Date time,Automatic Weather Station,Air Temperature(degree Celsius)\n"
        "202612050000,Tseung Kwan O,22.0\n"
        "202612050000,Chek Lap Kok,24.5\n"
        "202612050000,HK Observatory,29.0\n"
    )
    sample_hum = (
        "Date time,Automatic Weather Station,Relative Humidity(percent)\n"
        "202612050000,Tseung Kwan O,50\n"
        "202612050000,Chek Lap Kok,82\n"
        "202612050000,HK Observatory,85\n"
    )
    sample_wind = (
        "Date time,Automatic Weather Station,10-Minute Mean Wind Direction(Compass points),"
        "10-Minute Mean Speed(km/hour),10-Minute Maximum Gust(km/hour)\n"
        "202612050000,Tseung Kwan O,Northeast,12,21\n"
        "202612050000,Chek Lap Kok,East,18,29\n"
    )

    df = merge_feeds(
        parse_temperature_csv(sample_temp),
        parse_humidity_csv(sample_hum),
        parse_wind_csv(sample_wind),
    )
    metrics = run_quality_assertions(df)

    # Check Tseung Kwan O (22.0°C, 50% RH): DP ~ 11.1°C, ASHRAE A1 recommended == True
    tko = df.loc[df["station_name"] == "Tseung Kwan O"].iloc[0]
    assert math.isclose(tko["dew_point_c"], 11.09, abs_tol=0.15), f"Unexpected DP: {tko['dew_point_c']}"
    assert bool(tko["ashrae_a1_recommended"]) is True, "TKO 22C/50%RH should pass ASHRAE A1"

    # Check HK Observatory (29.0°C, 85% RH): too hot & humid for ASHRAE A1
    hko = df.loc[df["station_name"] == "HK Observatory"].iloc[0]
    assert bool(hko["ashrae_a1_recommended"]) is False, "HKO 29C/85%RH should fail ASHRAE A1"

    # Test atomic Parquet append & idempotent deduplication
    test_parquet = Path("/tmp/test_hk_microclimate.parquet")
    if test_parquet.exists():
        test_parquet.unlink()
    n1 = atomic_append_parquet(df, test_parquet)
    n2 = atomic_append_parquet(df, test_parquet)
    assert n1 == 3 and n2 == 3, f"Deduplication failed: {n1} vs {n2}"
    test_parquet.unlink()

    print("SELF-TEST PASSED:", metrics)
    print(df[["station_name", "air_temp_c", "rel_humidity_pct", "dew_point_c", "wet_bulb_c", "enthalpy_kj_kg", "ashrae_a1_recommended"]])


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest HKO regional weather feeds into Parquet.")
    parser.add_argument("--self-test", action="store_true", help="Run offline unit/formula self-test.")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return

    temp_df = parse_temperature_csv(fetch_csv_text(HKO_URLS["temperature"]))
    hum_df = parse_humidity_csv(fetch_csv_text(HKO_URLS["humidity"]))
    wind_df = parse_wind_csv(fetch_csv_text(HKO_URLS["wind"]))

    merged = merge_feeds(temp_df, hum_df, wind_df)
    metrics = run_quality_assertions(merged)

    month_str = datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m")
    total_rows = sync_monthly_parquet_to_hf(merged, month_str=month_str)

    metrics["total_parquet_rows"] = total_rows
    append_quality_log(metrics, QUALITY_LOG_PATH)
    print(f"Ingest complete. Total rows in HF data/{month_str}.parquet: {total_rows}")


if __name__ == "__main__":
    main()
