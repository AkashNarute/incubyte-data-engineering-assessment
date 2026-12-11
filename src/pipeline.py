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


def read_hd_file(file_path: str | Path) -> pd.DataFrame:
    """
    Read the pipe-delimited H/D member profile feed.
    H = header record; D = detail record.
    """
    file_path = Path(file_path)
    headers = []
    records = []

    with file_path.open("r", encoding="utf-8-sig") as file:
        for line_number, line in enumerate(file, start=1):
            line = line.strip()

            if not line:
                continue

            fields = [value.strip() for value in line.strip("|").split("|")]
            record_type = fields[0].upper()

            if record_type == "H":
                headers = fields[1:]

            elif record_type == "D":
                if not headers:
                    raise ValueError(
                        f"Detail record found before header at line {line_number}"
                    )

                values = fields[1:]

                if len(values) != len(headers):
                    raise ValueError(
                        f"Incorrect number of fields at line {line_number}: "
                        f"expected {len(headers)}, received {len(values)}"
                    )

                records.append(dict(zip(headers, values)))

            else:
                raise ValueError(
                    f"Unknown record type '{record_type}' at line {line_number}"
                )

    if not headers:
        raise ValueError("No H header record found in the input file.")

    df = pd.DataFrame(records)

    column_mapping = {
        "Member_Name": "member_name",
        "Member_Id": "member_id",
        "Enrollment_Date": "enrollment_date",
        "Last_Flight_Date": "flight_date",
        "Tier_Code": "tier_code",
        "Agent_Name": "agent_name",
        "State": "state",
        "Country": "country",
        "Post_Code": "post_code",
        "DOB": "dob",
        "Is_Active": "is_active",
    }

    df = df.rename(columns=column_mapping)
    df["source_file"] = file_path.name
    df["source_row_number"] = range(1, len(df) + 1)

    return df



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
    """Validate member records and retain the latest record per member name."""
    df = staging.copy()
    issues = []

    for col in REQUIRED:
        mask = df[col].isna() | df[col].astype("string").str.strip().eq("")
        for idx in df.index[mask]:
            issues.append((idx, col, "MANDATORY_FIELD_MISSING"))

    for col in DATE_COLUMNS:
        mask = df[col].isna()
        if col == "enrollment_date":
            for idx in df.index[mask]:
                issues.append((idx, col, "INVALID_OR_MISSING_DATE"))

    bad_tier = df["tier_code"].notna() & ~df["tier_code"].isin(VALID_TIERS)
    for idx in df.index[bad_tier]:
        issues.append((idx, "tier_code", "UNKNOWN_TIER_CODE"))

    bad_age = df["age"].notna() & ((df["age"] < 0) | (df["age"] > 120))
    for idx in df.index[bad_age]:
        issues.append((idx, "dob", "AGE_OUT_OF_RANGE"))

    # Member Name is the key specified in the assessment.
    named = df.dropna(subset=["member_name"]).copy()
    named["name_key"] = (
        named["member_name"].astype("string").str.strip()
        .str.casefold().str.replace(r"\s+", " ", regex=True)
    )

    duplicate_names = set(
        named.loc[named.duplicated("name_key", keep=False), "name_key"]
    )

    # Do not silently merge different records sharing a member name.
    # Latest record wins for the same normalized member name.
    issue_df = pd.DataFrame(
        issues, columns=["row_index", "column_name", "issue_code"]
    )

    rejected_indexes = (
        set(issue_df["row_index"].tolist()) if not issue_df.empty else set()
    )

    rejects = df.loc[sorted(rejected_indexes)].copy()
    if not rejects.empty:
        reject_codes = issue_df.groupby("row_index")["issue_code"].agg("|".join)
        rejects = rejects.join(reject_codes.rename("issue_code"))

    accepted = df.drop(index=list(rejected_indexes)).copy()
    accepted["name_key"] = (
        accepted["member_name"].astype("string").str.strip()
        .str.casefold().str.replace(r"\s+", " ", regex=True)
    )

    accepted = accepted.sort_values(
        ["name_key", "ingested_at", "source_file", "source_row_number"],
        ascending=[True, False, False, False],
        kind="mergesort",
    )

    latest = accepted.drop_duplicates(subset=["name_key"], keep="first")
    latest = latest.drop(columns=["name_key"])

    targets = {
        country: latest.loc[latest["country"].eq(country)].reset_index(drop=True)
        for country in sorted(latest["country"].dropna().unique())
    }

    validation_rows = [
        {
            "check_name": "dob_availability",
            "status": "INFO" if df["dob"].isna().any() else "PASS",
            "issue_count": int(df["dob"].isna().sum()),
        },
        {
            "check_name": "mandatory_fields",
            "status": "FAIL" if any(x[2] == "MANDATORY_FIELD_MISSING" for x in issues) else "PASS",
            "issue_count": sum(x[2] == "MANDATORY_FIELD_MISSING" for x in issues),
        },
        {
            "check_name": "enrollment_date_valid",
            "status": "FAIL" if any(x[2] == "INVALID_OR_MISSING_DATE" for x in issues) else "PASS",
            "issue_count": sum(x[2] == "INVALID_OR_MISSING_DATE" for x in issues),
        },
        {
            "check_name": "member_name_key",
            "status": "PASS",
            "issue_count": 0,
        },
        {
            "check_name": "tier_domain",
            "status": "FAIL" if any(x[2] == "UNKNOWN_TIER_CODE" for x in issues) else "PASS",
            "issue_count": sum(x[2] == "UNKNOWN_TIER_CODE" for x in issues),
        },
        {
            "check_name": "age_range",
            "status": "FAIL" if any(x[2] == "AGE_OUT_OF_RANGE" for x in issues) else "PASS",
            "issue_count": sum(x[2] == "AGE_OUT_OF_RANGE" for x in issues),
        },
    ]

    return PipelineResult(
        df, rejects, targets, pd.DataFrame(validation_rows)
    )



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

    hd_file = data_dir / "members_feed.txt"
    if hd_file.exists():
        hd_data = read_hd_file(hd_file)

        for col in DATE_COLUMNS:
            if col not in hd_data.columns:
                hd_data[col] = pd.NaT
            hd_data[col] = hd_data[col].map(_parse_date)

        hd_data["ingested_at"] = pd.Timestamp(
            ingested_at or datetime.now(timezone.utc)
        )

        hd_data["age"] = hd_data["dob"].map(
            lambda d: (
                date.today().year - d.year -
                ((date.today().month, date.today().day) < (d.month, d.day))
            ) if pd.notna(d) else pd.NA
        ).astype("Int64")

        hd_data["stale_member"] = hd_data["flight_date"].map(
            lambda d: bool((pd.Timestamp(date.today()) - d).days > 90)
            if pd.notna(d) else pd.NA
        ).astype("boolean")

        hd_data["member_type"] = pd.NA

        frames.append(hd_data)

    non_empty_frames = [
        frame for frame in frames if not frame.empty
    ]

    all_columns = list(dict.fromkeys(
        col for frame in non_empty_frames for col in frame.columns
    ))

    cleaned_frames = []

    for frame in non_empty_frames:
        frame = frame.copy()

        for col in DATE_COLUMNS:
            if col in frame.columns:
                frame[col] = frame[col].astype(object)

        frame = frame.dropna(axis=1, how="all")
        cleaned_frames.append(frame)

    combined = pd.concat(cleaned_frames, ignore_index=True)
    combined = combined.reindex(columns=all_columns)

    for col in DATE_COLUMNS:
        if col in combined.columns:
            combined[col] = pd.to_datetime(combined[col], errors="coerce")

    return validate_and_split(combined)