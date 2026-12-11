import json
import pandas as pd
from pathlib import Path
from src.pipeline import (
    _parse_date,
    flatten_redemptions,
    validate_and_split,
    load_country_file,
    run_pipeline,
)


def sample_row(member_id, name, country, when):
    dob = pd.Timestamp("1990-01-01")
    return {
        "member_id": member_id, "member_name": name,
        "enrollment_date": pd.Timestamp("2020-01-01"),
        "flight_date": pd.Timestamp("2020-01-01"),
        "tier_code": "GLD", "member_type": pd.NA, "country": country,
        "dob": dob, "age": 36, "stale_member": True,
        "source_file": country + ".xlsx", "source_row_number": 1,
        "ingested_at": pd.Timestamp(when, tz="UTC")
    }


def test_date_parser_handles_formats_and_invalid_dates():
    assert _parse_date("2022-03-12") == pd.Timestamp("2022-03-12")
    assert _parse_date("06152022") == pd.Timestamp("2022-06-15")
    assert _parse_date("6152022") == pd.Timestamp("2022-06-15")
    assert pd.isna(_parse_date("2021-13-13"))


def test_latest_record_wins_for_same_identity_country_move():
    df = pd.DataFrame([
        sample_row("G100", "Alex", "USA", "2024-01-01"),
        sample_row("G100", "Alex", "IND", "2024-01-02"),
    ])
    result = validate_and_split(df)
    assert len(result.country_targets["IND"]) == 1
    assert "USA" not in result.country_targets


def test_different_names_for_same_id_are_not_quarantined():
    df = pd.DataFrame([
        sample_row("1", "Sam", "USA", "2024-01-01"),
        sample_row("1", "Vikas", "IND", "2024-01-02"),
    ])

    result = validate_and_split(df)

    assert len(result.rejects) == 0
    assert sum(len(target) for target in result.country_targets.values()) == 2


def test_flatten_json_creates_one_row_per_transaction(tmp_path):
    payload = {
        "member_id": "G100", "feed_date": "20240115",
        "redemptions": [
            {"txn_id": "T1", "txn_date": "20240110", "partner": "P1",
             "miles_redeemed": 100, "status": "COMPLETED"},
            {"txn_id": "T2", "txn_date": "20240111", "partner": "P2",
             "miles_redeemed": 200, "status": "PENDING"},
        ]
    }
    path = tmp_path / "feed.json"
    path.write_text(json.dumps(payload))
    result = flatten_redemptions(path)
    assert len(result) == 2
    assert result["member_id"].nunique() == 1

def test_missing_dob_is_reported_separately():
    row = sample_row("G200", "John", "USA", "2024-01-01")
    row["dob"] = pd.NaT
    row["age"] = pd.NA

    result = validate_and_split(pd.DataFrame([row]))

    dob_check = result.validations.set_index("check_name").loc[
        "dob_availability"
    ]

    assert dob_check["status"] == "INFO"
    assert dob_check["issue_count"] == 1
    assert len(result.rejects) == 0

def test_age_and_stale_member_calculations(tmp_path):
    from datetime import date

    today = pd.Timestamp(date.today())

    dob = today - pd.DateOffset(years=30)

    raw_data = pd.DataFrame([
        {
            "Unique ID": "G300",
            "Member Name": "Peter",
            "Tier Type": "GLD",
            "Date of Birth": dob,
            "Date of Enrollment": today - pd.DateOffset(days=365),
            "Date of Flight": today - pd.DateOffset(days=120),
        }
    ])

    file_path = tmp_path / "AUS.xlsx"
    raw_data.to_excel(file_path, index=False)

    result = load_country_file(file_path, country="AU")

    assert result.loc[0, "age"] == 30
    assert bool(result.loc[0, "stale_member"]) is True

def test_full_pipeline_processes_all_member_feeds():
    project_root = Path(__file__).resolve().parents[1]
    data_dir = project_root / "data"

    result = run_pipeline(
        data_dir,
        ingested_at="2026-12-11T00:00:00+00:00",
    )

    assert len(result.staging) > 0
    assert len(result.rejects) > 0

    expected_countries = {"AU", "USA", "IND", "PHIL", "CAN"}

    assert set(result.country_targets.keys()) == expected_countries

    total_country_rows = sum(
        len(frame) for frame in result.country_targets.values()
    )

    assert 0 < total_country_rows <= len(result.staging)

    all_country_members = pd.concat(
        result.country_targets.values(),
        ignore_index=True,
    )

    assert all_country_members["member_name"].str.upper().is_unique

    assert "dob_availability" in result.validations["check_name"].values
    assert "dob_availability" in result.validations["check_name"].values