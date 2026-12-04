# HK Microclimate & Cooling-Load Time-Series Pipeline (`EXP-SP-01`)

Automated, zero-cost data pipeline that collects regional 10-minute weather feeds from the **Hong Kong Observatory (HKO)** every hour via GitHub Actions, cleans and deduplicates records into an incremental **Parquet** dataset, and computes engineering psychrometric metrics for **HVAC, building energy, and data-center free-cooling analysis**.

## Official Data Sources (DATA.GOV.HK / HKO, Key-Free)
- Regional 1-minute mean air temperature: `https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_1min_temperature.csv`
- Regional 1-minute mean relative humidity: `https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_1min_humidity.csv`
- Regional 10-minute mean wind direction, speed & gust: `https://data.weather.gov.hk/weatherAPI/hko_data/regional-weather/latest_10min_wind.csv`

## Output Dataset Schema (`data/hk_microclimate.parquet`)

| Column | Type | Description |
| :--- | :--- | :--- |
| `timestamp_hkt` | datetime64[ns, Asia/Hong_Kong] | Observation time in Hong Kong Time (+08:00) |
| `timestamp_utc` | datetime64[ns, UTC] | Observation time in UTC |
| `station_name` | string | HKO Automatic Weather Station name (English) |
| `air_temp_c` | float64 | 1-minute mean air temperature (°C) |
| `rel_humidity_pct` | float64 | 1-minute mean relative humidity (%) |
| `wind_direction` | string | 10-minute mean wind direction (compass points) |
| `wind_speed_kmh` | float64 | 10-minute mean wind speed (km/h) |
| `wind_gust_kmh` | float64 | 10-minute maximum gust (km/h) |
| `dew_point_c` | float64 | Dew point temperature via Magnus-Tetens formula (°C) |
| `wet_bulb_c` | float64 | Wet-bulb temperature via Stull (2011) empirical formula (°C) |
| `humidity_ratio_g_kg` | float64 | Moisture content at 101.325 kPa (g water / kg dry air) |
| `enthalpy_kj_kg` | float64 | Specific enthalpy of moist air at 101.325 kPa (kJ/kg) |
| `ashrae_a1_recommended` | boolean | `True` if within ASHRAE TC 9.9 recommended data-center envelope (18–27°C, DP 5.5–15°C, RH <= 60%) |

## 5-Minute GitHub Setup (Zero Local Coding Required)
1. Create a new **Public** repository on GitHub (e.g., `hk-microclimate-cooling-pipeline`).
2. Upload all files from this folder (preserving the `.github/workflows/hko_ingest.yml` path).
3. Go to **Settings -> Actions -> General -> Workflow permissions**, select **Read and write permissions**, and click **Save**.
4. Open the **Actions** tab -> select **Hourly HKO Microclimate Ingest** -> click **Run workflow** to trigger your first live pull.
5. Check `data/hk_microclimate.parquet` and `data/quality_log.csv` appear automatically.

## Engineering & Transparency Note
System specifications, psychrometric formulas, data-quality assertions, and verification gates were designed by the author; Python implementation was generated with AI assistance and validated via automated self-tests (`python ingest_hko.py --self-test`).
