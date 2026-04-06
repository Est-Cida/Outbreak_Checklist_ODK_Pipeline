"""
odk_pipeline/src/pipeline.py
────────────────────────────
Core ETL logic:
  1. Download data from ODK / ONA server (falls back to local cache on error).
  2. Reshape (un-pivot) the wide ODK export into a long "questions" format.
  3. Join with question metrics (weighted / unweighted / equal-weight variants).
  4. Write each variant to PostgreSQL (table names derived from CHECKLIST_NAME).
  5. Optionally upload every artefact to S3.
"""

from __future__ import annotations

import io
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Optional

import boto3
import pandas as pd
import requests
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()
logger = logging.getLogger(__name__)


# ─── helpers ─────────────────────────────────────────────────────────────────


def _env(key: str, default: str = "") -> str:
    return os.getenv(key, default).strip()


def _cfg(key: str, config: dict, default: str = "") -> str:
    """Return value from checklist config dict first, then fall back to env var."""
    val = config.get(key.lower(), config.get(key, ""))
    if val:
        return str(val).strip()
    return _env(key, default)


def _bool_env(key: str, default: bool = False) -> bool:
    return _env(key, str(default)).lower() in ("1", "true", "yes")


# ─── ODK download ─────────────────────────────────────────────────────────────


def download_odk(
    url: str,
    username: str,
    password: str,
    cache_path: Path,
    proxy_server: str = "",
    proxy_port: str = "",
) -> tuple[pd.DataFrame, bool]:
    """
    Download the ODK/ONA CSV export.

    Returns (dataframe, is_from_cache).
    Falls back to the local cache file when the server is unreachable.
    """
    proxies: dict | None = None
    if proxy_server:
        socks = f"socks5://{proxy_server}:{proxy_port}"
        proxies = {"http": socks, "https": socks}

    try:
        logger.info("Downloading ODK data from %s", url)
        auth = (username, password) if username else None
        resp = requests.get(url, auth=auth, proxies=proxies, timeout=1800)
        resp.raise_for_status()

        content = resp.content
        if len(content) < 100:
            raise ValueError("ODK server returned an empty payload.")

        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_bytes(content)
        logger.info("ODK data cached at %s (%d bytes)", cache_path, len(content))
        return pd.read_csv(io.BytesIO(content)), False

    except Exception as exc:
        logger.warning("ODK download failed (%s) – using cache: %s", exc, cache_path)
        if cache_path.exists():
            return pd.read_csv(cache_path), True
        raise RuntimeError(
            f"ODK download failed and no cache exists at {cache_path}"
        ) from exc


# ─── mapping helpers ──────────────────────────────────────────────────────────


def load_country_map(path: Path) -> dict[str, str]:
    """CSV with no header: col-0 = ODK code, col-1 = display name."""
    df = pd.read_csv(path, header=None, names=["key", "val"])
    return dict(zip(df["key"], df["val"]))


def load_province_map(path: Path) -> dict[str, str]:
    """CSV with header: country, province_code, display_name."""
    df = pd.read_csv(path, header=0)
    df.columns = [c.strip() for c in df.columns]
    key = df.iloc[:, 0].astype(str) + "::" + df.iloc[:, 1].astype(str)
    return dict(zip(key, df.iloc[:, 2]))


# ─── reshape / un-pivot ───────────────────────────────────────────────────────

_FIXED_COLS = [
    "AdminLevel", "AdminLevelName", "FileName", "Language", "Table", "Comments",
    "DataPeriod", "DataPeriodId", "Institution", "LabName", "LabCategory",
    "country", "Province", "date",
]

_DROP_COLS = [
    "name", "email", "meta/instanceID", "_id", "_uuid", "_submission_time",
    "_index", "_parent_table_name", "_parent_index", "_tags", "_notes",
    "_version", "_duration", "_submitted_by", "_xform_id", "today",
]


def _strip_group(col: str) -> str:
    """'group/question' → 'question'  (mirrors C# columns_name_transformer)."""
    return col.split("/")[1] if "/" in col else col


def reshape_odk(
    df: pd.DataFrame,
    country_map: dict[str, str],
    province_map: dict[str, str],
    date_period_format: str = "%Y",
) -> pd.DataFrame:
    """
    Mirror of ReshapeODKData():
      - Add DataPeriod / DataPeriodId columns.
      - Map country & province codes to display names.
      - De-duplicate (keep the most-recent row per country+lab per period).
      - Un-pivot (wide → long) all non-fixed columns.
    """
    df = df.copy()

    # ── metadata columns ──────────────────────────────────────────────────────
    df["AdminLevel"] = "National"
    df["AdminLevelName"] = df.get("country", "")
    df["Province"] = df.get("province", "")
    df["Institution"] = df.get("institution", "")
    df["LabName"] = df.get("lab_name", "")
    df["LabCategory"] = df.get("lab_category", "")
    df["FileName"] = "ODK Server"
    df["Language"] = "English"
    df["Table"] = "data"
    df["Comments"] = ""

    # ── data period ───────────────────────────────────────────────────────────
    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce")
        df["DataPeriod"] = df["date"].dt.strftime(date_period_format)
    else:
        df["DataPeriod"] = ""

    periods = sorted(df["DataPeriod"].dropna().unique(), reverse=True)
    period_rank = {p: i + 1 for i, p in enumerate(periods)}
    df["DataPeriodId"] = df["DataPeriod"].map(period_rank).fillna(0).astype(int)
    logger.info("Data periods found: %s", periods)

    # ── country / province mapping ────────────────────────────────────────────
    if "country" in df.columns:
        df["AdminLevelName"] = df["country"].map(country_map).fillna(df["country"])
        prov_raw = df["province"].astype(str) if "province" in df.columns else ""
        prov_name = df["province_name"].astype(str) if "province_name" in df.columns else ""
        if isinstance(prov_raw, str):
            prov_raw = pd.Series([""] * len(df))
        if isinstance(prov_name, str):
            prov_name = pd.Series([""] * len(df))
        prov_key = df["country"].astype(str) + "::" + prov_raw.where(
            prov_raw != "Other", prov_name
        )
        df["Province"] = prov_key.map(province_map).fillna(df.get("province", ""))

    # ── de-duplicate: keep row 0 per (DataPeriod, country, lab_name) ─────────
    _sort_spec = [
        ("DataPeriod", False),
        ("country", True),
        ("lab_name", True),
        ("date", False),
        ("_submission_time", False),
    ]
    sort_cols = [c for c, _ in _sort_spec if c in df.columns]
    sort_asc  = [a for c, a in _sort_spec if c in df.columns]

    df.sort_values(sort_cols, ascending=sort_asc,
                   inplace=True, na_position="last")
    group_keys = [c for c in ["DataPeriod", "country", "lab_name"] if c in df.columns]
    df["_row_rank"] = df.groupby(group_keys).cumcount()
    df = df[df["_row_rank"] == 0].drop(columns=["_row_rank"])

    # ── drop unwanted columns ─────────────────────────────────────────────────
    df.drop(columns=[c for c in _DROP_COLS if c in df.columns], inplace=True)

    # ── un-pivot ──────────────────────────────────────────────────────────────
    fixed = [c for c in _FIXED_COLS if c in df.columns]
    pivot_cols = [c for c in df.columns if c not in fixed]

    rows: list[dict] = []
    for row_idx, row in enumerate(df.itertuples(index=False), start=1):
        row_dict = row._asdict()
        for col in pivot_cols:
            val = row_dict.get(col, "")
            rows.append({
                "RowNo": row_idx,
                **{f: row_dict.get(f, "") for f in fixed},
                "QuestionKey": _strip_group(col),
                "Value": "" if pd.isna(val) else str(val),
                "ValueYN": "" if pd.isna(val) else str(val),
            })

    long_df = pd.DataFrame(rows)
    logger.info("Un-pivoted shape: %s", long_df.shape)
    return long_df


# ─── question metrics ─────────────────────────────────────────────────────────


def load_questions(metrics_file: Path, worksheet: str) -> pd.DataFrame:
    """Read a worksheet from the QuestionMetrics Excel file."""
    df = pd.read_excel(metrics_file, sheet_name=worksheet, dtype=str)
    df.columns = [c.strip() for c in df.columns]
    df = df[df["QuestionKey"].notna() & (df["QuestionKey"].str.strip() != "")]
    for col in ("QuestionID", "Position"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


# ─── join & build result ──────────────────────────────────────────────────────


def _get_question_key(key: str) -> str:
    """'group/question' → 'group'  (mirrors GetQuestionKey())."""
    return key.split("/")[0] if "/" in key else key


def build_result(long_df: pd.DataFrame, questions: pd.DataFrame) -> pd.DataFrame:
    """
    Join the un-pivoted ODK data with the multilanguage question metrics.
    Mirrors the LINQ query in ProcessData().
    """
    langs = {
        "English": ("Category", "Question"),
        "French": ("CategoryFrench", "QuestionFrench"),
        "Portuguese": ("CategoryPortuguese", "QuestionPortuguese"),
    }

    pieces: list[pd.DataFrame] = []
    for lang, (cat_col, q_col) in langs.items():
        q = questions.copy()
        q["Language"] = lang
        q["CategoryLang"] = q.get(cat_col, "")
        q["QuestionLang"] = q.get(q_col, "")
        pieces.append(q)

    multi = pd.concat(pieces, ignore_index=True)

    # Only national rows from the long data
    national = long_df[long_df["AdminLevel"] == "National"].copy()
    national["_join_key"] = national["QuestionKey"].apply(_get_question_key)

    merged = multi.merge(
        national,
        left_on="QuestionKey",
        right_on="_join_key",
        how="inner",
        suffixes=("_q", "_d"),
    )

    keep = [
        "QuestionID", "QuestionKey_q", "Language_q",
        "CategoryLang", "CategoryCode", "AffectsScore",
        "CategoryScore", "CategoryWeight", "QuestionScore", "QuestionCategoryWeight",
        "QuestionLang", "Question",
        "Value", "Comments", "DataPeriod", "DataPeriodId", "FileName",
        "country", "AdminLevelName", "Province", "Institution", "LabName", "LabCategory",
        "AdminLevel", "Table", "RowNo",
    ]
    keep = [c for c in keep if c in merged.columns]
    result = merged[keep].copy()
    result.rename(columns={
        "QuestionKey_q": "QuestionKey",
        "Language_q": "FileLanguage",
        "CategoryLang": "CategoryLanguage",
        "QuestionLang": "QuestionLanguage",
        "country": "Country",
    }, inplace=True)

    # Strip whitespace from string columns
    for col in result.select_dtypes("object").columns:
        result[col] = result[col].str.strip()

    return result


# ─── PostgreSQL writer ────────────────────────────────────────────────────────


def get_engine():
    host = _env("PG_HOST", "localhost")
    port = _env("PG_PORT", "5432")
    db = _env("PG_DATABASE")
    user = _env("PG_USER")
    pwd = _env("PG_PASSWORD")
    url = f"postgresql+psycopg2://{user}:{pwd}@{host}:{port}/{db}"
    return create_engine(url)


def write_to_postgres(df: pd.DataFrame, table_name: str) -> None:
    """Write dataframe to PostgreSQL, replacing the table each run."""
    engine = get_engine()
    logger.info("Writing %d rows to table '%s'", len(df), table_name)
    df.to_sql(
        table_name,
        engine,
        if_exists="replace",
        index=False,
        method="multi",
        chunksize=500,
    )
    # Add a metadata column recording the load timestamp
    with engine.connect() as conn:
        conn.execute(
            text(
                f'ALTER TABLE "{table_name}" '
                f"ADD COLUMN IF NOT EXISTS _loaded_at TIMESTAMPTZ "
                f"DEFAULT NOW()"
            )
        )
        conn.commit()
    logger.info("Table '%s' written successfully.", table_name)


# ─── S3 upload ────────────────────────────────────────────────────────────────


def put_s3_object(bucket: str, key: str, body: str, profile: str = "") -> bool:
    """Upload a string payload to S3. Returns True on success."""
    try:
        key = key.replace("\\", "/")
        session = boto3.Session(profile_name=profile or None)
        s3 = session.client("s3", region_name="us-east-1")
        s3.put_object(Bucket=bucket, Key=key, Body=body.encode("utf-8"))
        logger.info("S3 upload OK: s3://%s/%s", bucket, key)
        return True
    except Exception as exc:
        logger.error("S3 upload failed: %s", exc)
        return False


# ─── orchestrator ─────────────────────────────────────────────────────────────


VARIANTS: list[tuple[str, str, str]] = [
    ("Questions", "Data", "_Data"),
    ("QuestionsUnweighted", "DataUnweighted", "_DataUnweighted"),
    ("QuestionsEqualWeight", "DataEqualWeight", "_DataEqualWeight"),
]


def run_pipeline(config: dict | None = None) -> None:
    """
    Full ETL run.  Called by the scheduler or directly via __main__.

    Parameters
    ----------
    config : dict, optional
        Per-checklist settings loaded from checklists.json.  Each key
        (lower-case) overrides the matching environment variable so that
        shared credentials stay in .env while checklist-specific paths
        live in the JSON file.  Falls back to env vars for any missing key.
    """
    cfg = config or {}
    logger.info("━━━ Pipeline started at %s ━━━", datetime.now().isoformat())

    checklist_name = _cfg("CHECKLIST_NAME", cfg, "Laboratory_WES_checklist")
    metrics_file   = Path(_cfg("METRICS_FILE",  cfg, "process/QuestionMetrics_LaboratoryESSM.xlsx"))
    country_map_path  = Path(_cfg("COUNTRY_MAP",  cfg, "process/CountryMap.csv"))
    province_map_path = Path(_cfg("PROVINCE_MAP", cfg, "process/ProvinceMap.csv"))
    temp_folder = Path(_cfg("TEMP_FOLDER", cfg, "./tmp"))
    temp_folder.mkdir(parents=True, exist_ok=True)

    s3_enabled  = _bool_env("S3_ENABLED", False)
    s3_bucket   = _env("S3_BUCKET")
    s3_folder   = _env("S3_FOLDER").rstrip("/") + "/"
    s3_subfolder = _cfg("S3_SUBFOLDER", cfg)
    aws_profile  = _env("AWS_PROFILE")

    logger.info("── Checklist: %s ──", checklist_name)
    cache_path = temp_folder / f"ODK.{checklist_name}.csv"

    # ── 1. Download ODK data ──────────────────────────────────────────────────
    df_raw, is_cache = download_odk(
        url=_cfg("ODK_URL", cfg, _env("ODK_URL")),
        username=_env("ODK_USERNAME"),
        password=_env("ODK_PASSWORD"),
        cache_path=cache_path,
        proxy_server=_env("ODK_PROXY_SERVER"),
        proxy_port=_env("ODK_PROXY_PORT"),
    )
    if is_cache:
        logger.warning("Running from cache – S3 uploads will be skipped.")
        s3_enabled = False

    # Upload raw ODK export to S3
    if s3_enabled:
        put_s3_object(
            s3_bucket,
            f"{s3_folder}{s3_subfolder}raw_odk_ona.csv",
            df_raw.to_csv(index=False),
            aws_profile,
        )

    # ── 2. Load mappings ──────────────────────────────────────────────────────
    country_map = load_country_map(country_map_path)
    province_map = load_province_map(province_map_path)

    # ── 3. Reshape ────────────────────────────────────────────────────────────
    long_df = reshape_odk(df_raw, country_map, province_map)

    # ── 4. Process each variant ───────────────────────────────────────────────
    for worksheet, csv_suffix, table_suffix in VARIANTS:
        logger.info("── Processing variant: %s ──", worksheet)
        questions = load_questions(metrics_file, worksheet)
        result = build_result(long_df.copy(), questions)

        table_name = f"{checklist_name}{table_suffix}"
        write_to_postgres(result, table_name)

        if s3_enabled:
            csv_key = f"{s3_folder}{s3_subfolder}{csv_suffix}.csv"
            put_s3_object(s3_bucket, csv_key, result.to_csv(index=False), aws_profile)

    logger.info("━━━ Pipeline finished at %s ━━━", datetime.now().isoformat())
