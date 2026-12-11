
import csv
import json
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd

from pipeline import COUNTRY_FILES, read_hd_file

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
OUTPUT = DATA_DIR / "snowflake_member_landing.csv"


def json_value(value):
    if pd.isna(value):
        return None
    if isinstance(value, (pd.Timestamp, datetime, date)):
        return value.isoformat()
    return value


def main():
    rows = []
    ingested_at = datetime.now(timezone.utc).isoformat()

    for filename, country in COUNTRY_FILES.items():
        file_path = DATA_DIR / filename
        df = pd.read_excel(file_path, dtype=object)

        for row_number, record in enumerate(
            df.to_dict(orient="records"), start=1
        ):
            rows.append({
                "INGESTED_AT": ingested_at,
                "RAW_PAYLOAD": json.dumps(
                    {key: json_value(value) for key, value in record.items()}
                ),
                "SOURCE_COUNTRY": country,
                "SOURCE_FILE": filename,
                "SOURCE_ROW_NUMBER": row_number,
            })

    hd_path = DATA_DIR / "members_feed.txt"
    if hd_path.exists():
        hd_df = read_hd_file(hd_path)

        for row_number, record in enumerate(
            hd_df.to_dict(orient="records"), start=1
        ):
            rows.append({
                "INGESTED_AT": ingested_at,
                "RAW_PAYLOAD": json.dumps(
                    {key: json_value(value) for key, value in record.items()}
                ),
                "SOURCE_COUNTRY": str(record.get("country", "")),
                "SOURCE_FILE": hd_path.name,
                "SOURCE_ROW_NUMBER": row_number,
            })

    columns = [
        "INGESTED_AT",
        "RAW_PAYLOAD",
        "SOURCE_COUNTRY",
        "SOURCE_FILE",
        "SOURCE_ROW_NUMBER",
    ]

    with OUTPUT.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)

    print(f"Created: {OUTPUT}")
    print(f"Total records: {len(rows)}")


if __name__ == "__main__":
    main()
