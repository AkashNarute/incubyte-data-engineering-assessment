from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Iterable
import json
import re

import pandas as pd


COUNTRY_FILES = {
    "AUS.xlsx": "AU",
    "USA.xlsx": "USA",
    "IND.xlsx": "IND",
}

# Canonical source-column mapping. Country is derived from the source file.
COLUMN_MAPS = {
    "AU": {
        "Unique ID": "member_id",
        "Member Name": "member_name",
        "Tier Type": "tier_code",
        "Date of Birth": "dob",
        "Date of Enrollment": "enrollment_date",
        "Date of Flight": "flight_date",
    },
    "USA": {
        "ID": "member_id",
        "Name": "member_name",
        "TierCode": "tier_code",
        "EnrollmentDate": "enrollment_date",
        "FlightDate": "flight_date",
    },
    "IND": {
        "ID": "member_id",
        "Name": "member_name",
        "DOB": "dob",
        "TierCode": "tier_code",
        "EnrollmentDate": "enrollment_date",
        "Individual or Corporate": "member_type",
        "Flight Date": "flight_date",
    },
}

REQUIRED = ["member_id", "member_name", "enrollment_date", "country"]
VALID_TIERS = {"PLT", "GLD", "SLV"}  # Extend from the source-system reference domain.
DATE_COLUMNS = ["dob", "enrollment_date", "flight_date"]


@dataclass
class PipelineResult:
    staging: pd.DataFrame
    rejects: pd.DataFrame
    country_targets: dict[str, pd.DataFrame]
    validations: pd.DataFrame


def _parse_date(value):
    """Parse ISO dates, Excel datetimes, YYYYMMDD and M[M]D[D]YYYY values."""
    if pd.isna(value) or str(value).strip() == "":
        return pd.NaT
    if isinstance(value, (pd.Timestamp, datetime, date)):
        return pd.Timestamp(value).normalize()
    s = str(value).strip()
    # Excel can expose dates as YYYY-MM-DD strings; strict parsing catches invalid dates.
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return pd.to_datetime(s, format="%Y-%m-%d", errors="coerce")
    digits = re.sub(r"\D", "", s)
    if len(digits) == 8:
        # Prefer YYYYMMDD for year-first values; otherwise accept MMDDYYYY.
        if digits[:4].startswith(("19", "20")):
            return pd.to_datetime(digits, format="%Y%m%d", errors="coerce")
        return pd.to_datetime(digits, format="%m%d%Y", errors="coerce")
    if len(digits) == 7:
        # The USA sample uses values such as 6152022 (MDDYYYY).
        return pd.to_datetime(digits.zfill(8), format="%m%d%Y", errors="coerce")
    return pd.NaT


def load_country_file(path: str | Path, country: str | None = None,
                      ingested_at: str | pd.Timestamp | None = None) -> pd.DataFrame:
    path = Path(path)
    country = country or COUNTRY_FILES.get(path.name)
    if country not in COLUMN_MAPS:
        raise ValueError(f"Unsupported source file/country: {path.name}/{country}")

    raw = pd.read_excel(path, dtype=object) if path.suffix.lower() in {".xlsx", ".xls"} \
        else pd.read_csv(path, dtype=object)
    raw = raw.rename(columns=COLUMN_MAPS[country])
    for col in ["member_id", "member_name", "tier_code", "member_type"]:
        if col in raw.columns:
            raw[col] = raw[col].astype("string").str.strip()

    for col in DATE_COLUMNS:
        if col not in raw.columns:
            raw[col] = pd.NaT
        raw[col] = raw[col].map(_parse_date)

    raw["country"] = country
    raw["source_file"] = path.name
    # Production orchestration should pass the actual source extract timestamp.
    # This fallback records arrival time, not the business-effective update time.
    raw["ingested_at"] = pd.Timestamp(ingested_at or datetime.now(timezone.utc))
    raw["source_row_number"] = range(1, len(raw) + 1)
    raw["member_id"] = raw["member_id"].astype("string").str.strip()
    raw["member_name"] = raw["member_name"].astype("string").str.strip()
    raw["tier_code"] = raw["tier_code"].astype("string").str.strip()
    raw["member_type"] = raw.get("member_type", pd.Series(pd.NA, index=raw.index, dtype="string"))
    raw["age"] = raw["dob"].map(
        lambda d: (date.today().year - d.year -
                   ((date.today().month, date.today().day) < (d.month, d.day)))
        if pd.notna(d) else pd.NA
    ).astype("Int64")
    raw["stale_member"] = raw["flight_date"].map(
        lambda d: bool((pd.Timestamp(date.today()) - d).days > 90) if pd.notna(d) else pd.NA
    ).astype("boolean")
    return raw[[
        "member_id", "member_name", "enrollment_date", "flight_date", "tier_code",
        "member_type", "country", "dob", "age", "stale_member",
        "source_file", "source_row_number", "ingested_at"
    ]]


def validate_and_split(staging: pd.DataFrame) -> PipelineResult:
    """Validate rows, quarantine unsafe identities, then apply latest-arrival-wins.

    A repeated ID with different names is treated as an identity collision and is
    quarantined. It must NOT be silently merged as a country move.
    """
    df = staging.copy()
    issues = []

    for col in REQUIRED:
        mask = df[col].isna() | df[col].astype("string").str.strip().eq("")
        for idx in df.index[mask]:
            issues.append((idx, col, "MANDATORY_FIELD_MISSING"))

    for col in DATE_COLUMNS:
        # Enrollment is mandatory; DOB/flight are optional.
        mask = df[col].isna()
        if col == "enrollment_date":
            for idx in df.index[mask]:
                issues.append((idx, col, "INVALID_OR_MISSING_DATE"))

    # Plausibility/domain checks.
    bad_tier = df["tier_code"].notna() & ~df["tier_code"].isin(VALID_TIERS)
    for idx in df.index[bad_tier]:
        issues.append((idx, "tier_code", "UNKNOWN_TIER_CODE"))

    bad_age = df["age"].notna() & ((df["age"] < 0) | (df["age"] > 120))
    for idx in df.index[bad_age]:
        issues.append((idx, "dob", "AGE_OUT_OF_RANGE"))

    # A single global member_id cannot represent two different people.
    named = df.dropna(subset=["member_id", "member_name"]).copy()
    named["name_key"] = named["member_name"].str.casefold().str.replace(r"\s+", " ", regex=True)
    name_counts = named.groupby("member_id")["name_key"].nunique()
    collision_ids = set(name_counts[name_counts > 1].index)
    for idx in df.index[df["member_id"].isin(collision_ids)]:
        issues.append((idx, "member_id", "GLOBAL_IDENTITY_COLLISION_DIFFERENT_NAMES"))

    issue_df = pd.DataFrame(issues, columns=["row_index", "column_name", "issue_code"])
    rejected_indexes = set(issue_df["row_index"].tolist()) if not issue_df.empty else set()
    rejects = df.loc[sorted(rejected_indexes)].copy()
    if not rejects.empty:
        rejects = rejects.merge(
            issue_df.groupby("row_index")["issue_code"].agg("|".join),
            left_index=True, right_index=True, how="left"
        )

    accepted = df.drop(index=list(rejected_indexes)).copy()
    # Latest record wins by source extract timestamp / ingestion timestamp.
    # Add source_extract_ts to the contract when supplied by upstream.
    accepted = accepted.sort_values(
        ["member_id", "ingested_at", "source_file", "source_row_number"],
        ascending=[True, False, False, False],
        kind="mergesort"
    )
    latest = accepted.drop_duplicates(subset=["member_id"], keep="first")

    targets = {
        country: latest.loc[latest["country"].eq(country)].reset_index(drop=True)
        for country in sorted(latest["country"].dropna().unique())
    }
    validation_rows = [
        {
        "check_name": "dob_availability",
        "status": "FAIL" if df["dob"].isna().any() else "PASS",
        "issue_count": int(df["dob"].isna().sum())
        },
        {"check_name": "mandatory_fields", "status": "FAIL" if any(x[2] == "MANDATORY_FIELD_MISSING" for x in issues) else "PASS",
         "issue_count": sum(x[2] == "MANDATORY_FIELD_MISSING" for x in issues)},
        {"check_name": "enrollment_date_valid", "status": "FAIL" if any(x[2] == "INVALID_OR_MISSING_DATE" for x in issues) else "PASS",
         "issue_count": sum(x[2] == "INVALID_OR_MISSING_DATE" for x in issues)},
        {"check_name": "global_member_identity", "status": "FAIL" if collision_ids else "PASS",
         "issue_count": len(collision_ids)},
        {"check_name": "tier_domain", "status": "FAIL" if any(x[2] == "UNKNOWN_TIER_CODE" for x in issues) else "PASS",
         "issue_count": sum(x[2] == "UNKNOWN_TIER_CODE" for x in issues)},
        {"check_name": "age_range", "status": "FAIL" if any(x[2] == "AGE_OUT_OF_RANGE" for x in issues) else "PASS",
         "issue_count": sum(x[2] == "AGE_OUT_OF_RANGE" for x in issues)},
    ]
    return PipelineResult(df, rejects, targets, pd.DataFrame(validation_rows))


def flatten_redemptions(json_path: str | Path) -> pd.DataFrame:
    """Flatten member-level JSON with a nested redemptions array to one row/transaction."""
    payload = json.loads(Path(json_path).read_text(encoding="utf-8"))
    records = []
    feeds = payload if isinstance(payload, list) else [payload]
    for feed in feeds:
        member_id = str(feed.get("member_id", "")).strip()
        feed_date = _parse_date(feed.get("feed_date"))
        for txn in feed.get("redemptions", []):
            records.append({
                "member_id": member_id,
                "feed_date": feed_date,
                "txn_id": txn.get("txn_id"),
                "txn_date": _parse_date(txn.get("txn_date")),
                "partner": txn.get("partner"),
                "miles_redeemed": txn.get("miles_redeemed"),
                "status": txn.get("status"),
            })
    return pd.DataFrame(records, columns=[
        "member_id", "feed_date", "txn_id", "txn_date", "partner",
        "miles_redeemed", "status"
    ])


def run_pipeline(data_dir: str | Path, ingested_at: str | None = None) -> PipelineResult:
    data_dir = Path(data_dir)
    frames = [
        load_country_file(data_dir / filename, country, ingested_at=ingested_at)
        for filename, country in COUNTRY_FILES.items()
    ]
    return validate_and_split(pd.concat(frames, ignore_index=True))
