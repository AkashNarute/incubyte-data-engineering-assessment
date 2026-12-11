# Incubyte SkyPoints Data Engineering Assessment

## Project Overview

This project implements a data engineering pipeline for the SkyPoints loyalty platform.

It processes member records from Excel files, a pipe-delimited H/D feed, and nested JSON redemption data.

The pipeline performs data validation, date parsing, data transformation, quarantine handling, latest-record selection, country-wise output generation, and redemption JSON flattening.

## Technology Stack

- Python 3.14
- pandas
- NumPy
- pytest
- Snowflake SQL
- Git

## Input Files

The pipeline processes the following input files:

- data/AUS.xlsx
- data/USA.xlsx
- data/IND.xlsx
- data/members_feed.txt
- data/redemptions.json

The H/D feed contains:
- H records for column headers.
- D records for member details.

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

## Run the Pipeline

Run the pipeline:

```bash
python src/run.py

## Run the Pipeline

```bash
python src/run.py

## Run the Pipeline

Run the pipeline:

```bash
python src/run.py