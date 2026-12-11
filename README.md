# Incubyte SkyPoints Data Engineering Assessment

## Project Overview

This project implements a data engineering pipeline for the SkyPoints loyalty platform.

It processes member records from Excel files, a pipe-delimited H/D feed, and nested JSON redemption data.

The pipeline performs data validation, date parsing, transformation, quarantine handling, latest-record selection, country-wise output generation, and redemption JSON flattening.

## Technology Stack

- Python 3.14
- pandas
- NumPy
- pytest
- Snowflake SQL
- Git

## Input Files

- data/AUS.xlsx
- data/USA.xlsx
- data/IND.xlsx
- data/members_feed.txt
- data/redemptions.json

The H/D feed contains H records for headers and D records for member details.

## Pipeline Processing

1. Read Excel member files.
2. Read the H/D member feed.
3. Normalize columns and parse dates.
4. Validate mandatory fields.
5. Quarantine invalid records.
6. Calculate member age and stale-member status.
7. Select the latest record using Member Name as the assessment key.
8. Generate country-specific outputs.
9. Flatten nested redemption JSON.
10. Generate data quality results.

## How to Run

Install dependencies:

```bash
pip install -r requirements.txt
```

Run the pipeline:

```bash
python src/run.py
```

Run automated tests:

```bash
python -m pytest -q
```

## Test Results

All 7 automated tests pass.

The sample pipeline run processed 14 staged records, quarantined 1 invalid record, generated five country outputs, and flattened 2 redemption transactions.

## Output Files

Generated files are saved in the output folder:

- staging_members.csv
- rejected_members.csv
- validation_results.csv
- Country-specific member CSV files
- redemptions_flat.csv

## Snowflake SQL

Snowflake SQL scripts are provided in the `sql` folder.

The Snowflake workflow was executed and validated using the `SKYPOINTS_DB` database and `SKYPOINTS` schema.

The workflow includes:

- Raw member landing.
- Member staging transformations.
- Data quality rejection handling.
- Latest-record-wins processing.
- Country-specific target table generation.
- Redemption JSON landing and flattening.

The redemption JSON sample was loaded into the raw redemption landing table and flattened into two transaction records.