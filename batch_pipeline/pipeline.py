"""Pipeline: extract kiosk data from S3, clean and check it, load it into the museum database.

Run from the pipeline folder:
    python3 pipeline.py                  normal run: download, clean, load
    python3 pipeline.py --skip-download  use CSV files already in the data folder
    python3 pipeline.py --dry-run        clean and check only, database is not changed
    python3 pipeline.py --reload         empty the interaction tables first, then load
"""
import os
import sys
import argparse
import logging
from datetime import datetime

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

from extract import (get_storage_client, get_all_keys, is_kiosk_csv,
                     download_files, combine_csvs, DATA_FOLDER, COMBINED_FILE)

# ---- Settings (each one is a decision we may need to change) ----
# CSV times have no time zone, so we treat them as museum time
TIMEZONE = "Europe/London"
TIME_FORMAT = "%Y-%m-%d %H:%M:%S"   # how the "at" column looks in the CSV
REQUEST_FLAG = -1                   # a val of -1 means the assistance/emergency button
EXPECTED_COLUMNS = ["at", "site", "val", "type"]
REJECTED_FILE = "rejected_rows.csv"


# ---------------------------------------------------------------
# Command-line arguments
# ---------------------------------------------------------------
def read_arguments():
    """Read the options typed after 'python3 pipeline.py'."""
    parser = argparse.ArgumentParser(
        description="Load LMNH kiosk data into the museum database.")
    parser.add_argument("--skip-download", action="store_true",
                        help="use CSV files already in the data folder")
    parser.add_argument("--dry-run", action="store_true",
                        help="clean and check the data but do not change the database")
    parser.add_argument("--reload", action="store_true",
                        help="empty the interaction tables first, then load")
    return parser.parse_args()


# ---------------------------------------------------------------
# EXTRACT
# ---------------------------------------------------------------
def get_csv_paths(skip_download):
    """Return the paths of the kiosk CSV files (downloading them unless told not to)."""
    if skip_download:
        logging.info("Skipping download, using files in %s", DATA_FOLDER)
        names = sorted(os.listdir(DATA_FOLDER))
        return [f"{DATA_FOLDER}/{name}" for name in names if is_kiosk_csv(name)]

    bucket = os.getenv("BUCKET_NAME")
    if bucket is None:
        raise ValueError("BUCKET_NAME missing from .env")
    storage_client = get_storage_client()
    keys = sorted(key for key in get_all_keys(
        storage_client, bucket) if is_kiosk_csv(key))
    logging.info("Found %s kiosk CSV files in S3", len(keys))
    return download_files(storage_client, bucket, keys, DATA_FOLDER)


def read_kiosk_data(csv_paths):
    """Combine the CSVs and read them back as one table of plain text."""
    combined_path = f"{DATA_FOLDER}/{COMBINED_FILE}"
    combine_csvs(csv_paths, combined_path)
    data = pd.read_csv(combined_path, dtype=str, keep_default_na=False)
    for column in EXPECTED_COLUMNS:
        if column not in data.columns:
            raise ValueError(f"CSV is missing the '{column}' column")
    return data


# ---------------------------------------------------------------
# Database connection and lookups
# ---------------------------------------------------------------
def get_connection():
    """Connect to the database using details from the .env file."""
    for name in ("DB_HOST", "DB_NAME", "DB_USER"):
        if os.getenv(name) is None:
            raise ValueError(f"{name} missing from .env")
    return psycopg2.connect(
        host=os.getenv("DB_HOST"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        sslmode=os.getenv("DB_SSLMODE", "prefer"),
    )


def get_lookup(cursor, query):
    """Run a query returning two columns and turn it into a dictionary."""
    cursor.execute(query)
    lookup = {}
    for key, database_id in cursor.fetchall():
        lookup[key] = database_id
    return lookup


# ---------------------------------------------------------------
# TRANSFORM: clean and check the data
# ---------------------------------------------------------------
def to_whole_number(text):
    """Turn text like '4' or '4.0' into the number 4. Anything else gives None."""
    try:
        number = float(text)
        if number != int(number):
            return None
        return int(number)
    except (ValueError, OverflowError):
        return None


def site_to_public_id(site_number):
    """Turn a kiosk site number into an exhibition code: 4 -> 'EXH_04'."""
    return "EXH_" + str(site_number).zfill(2)


def clean_row(row, exhibition_ids, rating_ids, request_ids):
    """Check one CSV row.
    Returns (cleaned_row, None) if it is good, or (None, reason) if it is bad."""
    try:
        event_at = datetime.strptime(row["at"], TIME_FORMAT)
    except ValueError:
        return None, "invalid timestamp"

    site = to_whole_number(row["site"])
    if site is None:
        return None, "site is not a whole number"
    public_id = site_to_public_id(site)
    if public_id not in exhibition_ids:
        return None, "site does not match a known exhibition"
    exhibition_id = exhibition_ids[public_id]

    val = to_whole_number(row["val"])
    if val is None:
        return None, "val is not a whole number"

    if val == REQUEST_FLAG:
        request_type = to_whole_number(row["type"])
        if request_type is None:
            return None, "request row has no valid type"
        if request_type not in request_ids:
            return None, "request type not in request table"
        return ("request", exhibition_id, request_ids[request_type], event_at), None

    if val not in rating_ids:
        return None, "rating value not in rating table"
    return ("rating", exhibition_id, rating_ids[val], event_at), None


def clean_data(data, exhibition_ids, rating_ids, request_ids):
    """Check every row. Returns the good rating rows, good request rows and rejected rows."""
    rating_rows = []
    request_rows = []
    rejected = []
    for line_number, row in enumerate(data.to_dict("records"), start=2):
        cleaned, reason = clean_row(
            row, exhibition_ids, rating_ids, request_ids)
        if reason is not None:
            row["line_number"] = line_number
            row["reason"] = reason
            rejected.append(row)
        elif cleaned[0] == "rating":
            rating_rows.append(cleaned[1:])
        else:
            request_rows.append(cleaned[1:])
    return rating_rows, request_rows, rejected


def report_rejected(rejected):
    """Log how many rows were rejected and why, and save them for review."""
    if len(rejected) == 0:
        logging.info("No rows rejected")
        return
    counts = {}
    for row in rejected:
        reason = row["reason"]
        counts[reason] = counts.get(reason, 0) + 1
    for reason, count in counts.items():
        logging.warning("Rejected %s rows: %s", count, reason)
    path = f"{DATA_FOLDER}/{REJECTED_FILE}"
    pd.DataFrame(rejected).to_csv(path, index=False)
    logging.warning("Rejected rows saved to %s", path)


def warn_about_silent_exhibitions(rating_rows, request_rows, exhibition_ids):
    """Warn about any exhibition that has no kiosk data at all."""
    seen = set()
    for row in rating_rows + request_rows:
        seen.add(row[0])
    for public_id in exhibition_ids:
        if exhibition_ids[public_id] not in seen:
            logging.warning("No kiosk interactions found for %s", public_id)


# ---------------------------------------------------------------
# LOAD
# ---------------------------------------------------------------
def count_existing_rows(cursor):
    """Count rows already in the two interaction tables."""
    cursor.execute("SELECT COUNT(*) FROM rating_interaction")
    rating_count = cursor.fetchone()[0]
    cursor.execute("SELECT COUNT(*) FROM request_interaction")
    request_count = cursor.fetchone()[0]
    return rating_count + request_count


def load_rows(cursor, rating_rows, request_rows):
    """Insert the cleaned rows, many at a time."""
    if len(rating_rows) > 0:
        execute_values(
            cursor,
            "INSERT INTO rating_interaction (exhibition_id, rating_id, event_at) VALUES %s",
            rating_rows)
    if len(request_rows) > 0:
        execute_values(
            cursor,
            "INSERT INTO request_interaction (exhibition_id, request_id, event_at) VALUES %s",
            request_rows)


# ---------------------------------------------------------------
# Putting it together
# ---------------------------------------------------------------
def run_pipeline(args):
    # EXTRACT
    csv_paths = get_csv_paths(args.skip_download)
    if len(csv_paths) == 0:
        raise ValueError("no kiosk CSV files found")
    data = read_kiosk_data(csv_paths)
    logging.info("Read %s rows from %s files", len(data), len(csv_paths))

    connection = get_connection()
    try:
        cursor = connection.cursor()
        cursor.execute("SET TIME ZONE %s", (TIMEZONE,))

        # TRANSFORM
        exhibition_ids = get_lookup(
            cursor, "SELECT public_id, exhibition_id FROM exhibition")
        rating_ids = get_lookup(
            cursor, "SELECT rating_value, rating_id FROM rating")
        request_ids = get_lookup(
            cursor, "SELECT request_value, request_id FROM request")
        rating_rows, request_rows, rejected = clean_data(
            data, exhibition_ids, rating_ids, request_ids)
        report_rejected(rejected)
        warn_about_silent_exhibitions(
            rating_rows, request_rows, exhibition_ids)
        logging.info("Valid rows: %s ratings, %s requests",
                     len(rating_rows), len(request_rows))
        if len(rating_rows) + len(request_rows) == 0:
            raise ValueError("no valid rows to load, database left unchanged")

        # LOAD
        if args.dry_run:
            logging.info("Dry run: database not changed")
            return
        existing = count_existing_rows(cursor)
        if existing > 0:
            if not args.reload:
                raise ValueError(
                    f"tables already hold {existing} rows, use --reload to replace them")
            cursor.execute(
                "TRUNCATE rating_interaction, request_interaction RESTART IDENTITY")
            logging.info("Emptied the interaction tables")
        load_rows(cursor, rating_rows, request_rows)
        connection.commit()
        logging.info("Loaded %s rating and %s request interactions",
                     len(rating_rows), len(request_rows))
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def main():
    args = read_arguments()
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s: %(message)s")
    load_dotenv()
    try:
        run_pipeline(args)
    except Exception as error:
        logging.error("Pipeline stopped: %s", error)
        sys.exit(1)


if __name__ == "__main__":
    main()
