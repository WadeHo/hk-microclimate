import os
import tempfile
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from huggingface_hub import HfApi, hf_hub_download
from huggingface_hub.utils import EntryNotFoundError

# 鎖定核心欄位型別，防止單一小時資料全空時產生型別漂移（可依實際欄位增減）
CORE_DTYPES = {
    "timestamp_utc": "string",
    "timestamp_hkt": "string",
    "station_name": "string",
    "dew_point_c": "float64",
    "wet_bulb_c": "float64",
    "enthalpy_kj_kg": "float64",
    "ashrae_a1_recommended": "boolean",
}


def _enforce_schema(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for col, dtype in CORE_DTYPES.items():
        if col in df.columns:
            if dtype == "float64":
                df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
            elif dtype == "boolean":
                df[col] = df[col].astype("boolean")
            else:
                df[col] = df[col].astype("string")
    return df


def sync_monthly_parquet_to_hf(
    new_df: pd.DataFrame,
    month_str: str,
    pk_cols: list[str] | None = None,
) -> int:
    """
    Pull -> Merge -> Deduplicate -> Assert -> Atomic Write -> Push to Hugging Face.
    month_str 格式範例: '2026-12'
    """
    if new_df is None or new_df.empty:
        raise ValueError("Hard Fail: 本次抓取結果為空（0 筆資料），中止上傳。")

    pk_cols = pk_cols or ["timestamp_hkt", "station_name"]
    hf_token = os.environ["HF_TOKEN"]
    repo_id = os.environ["HF_REPO_ID"]
    remote_path = f"data/{month_str}.parquet"
    api = HfApi(token=hf_token)
    
   # 1. Pull：先檢查當月檔案是否存在，存在才拉回合併
    if api.file_exists(repo_id=repo_id, filename=remote_path, repo_type="dataset"):
        cached_path = hf_hub_download(
            repo_id=repo_id,
            filename=remote_path,
            repo_type="dataset",
            token=hf_token,
        )
        old_df = pd.read_parquet(cached_path)
        combined = pd.concat([old_df, new_df], ignore_index=True)
    else:
        combined = new_df.copy()

    # 2. Deduplicate & Schema Enforcement
    combined = _enforce_schema(combined)
    combined = combined.drop_duplicates(subset=pk_cols, keep="last")
    combined = combined.sort_values(by=pk_cols).reset_index(drop=True)

    # 3. Data Quality Gate：主鍵唯一性斷言
    dup_count = int(combined.duplicated(subset=pk_cols).sum())
    assert dup_count == 0, f"Primary key violation: {dup_count} duplicate rows found."

    # 4. Atomic Write & Push to Hugging Face
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_file = Path(tmpdir) / f"{month_str}.parquet"
        table = pa.Table.from_pandas(combined, preserve_index=False)
        pq.write_table(table, tmp_file, compression="snappy")

        
        api.upload_file(
            path_or_fileobj=str(tmp_file),
            path_in_repo=remote_path,
            repo_id=repo_id,
            repo_type="dataset",
            commit_message=f"Update {remote_path} ({len(combined)} rows)",
        )

    print(f"[HF Sync OK] {repo_id}/{remote_path} -> total {len(combined)} rows")
    return len(combined)
