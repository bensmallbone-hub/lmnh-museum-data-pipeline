"""Extract step: download the relevant LMNH files from S3 and combine the kiosk CSVs.

Run from the pipeline folder:  python3 extract.py
"""
import os
import logging
from dotenv import load_dotenv
from boto3 import client
import pandas as pd

DATA_FOLDER = "data"
COMBINED_FILE = "combined_kiosk_data.csv"

CSV_PREFIX = "lmnh_hist_data_"
CSV_ENDING = ".csv"
JSON_PREFIX = "lmnh_exhibition_"
JSON_ENDING = ".json"


def get_storage_client():
    """Create an S3 client using the keys stored in the .env file."""
    access_key = os.getenv("ACCESS_KEY_ID")
    secret_key = os.getenv("SECRET_ACCESS_KEY")
    if access_key is None or secret_key is None:
        raise ValueError(
            "ACCESS_KEY_ID or SECRET_ACCESS_KEY missing from .env")
    return client("s3",
                  aws_access_key_id=access_key,
                  aws_secret_access_key=secret_key)


def get_all_keys(storage_client, bucket):
    """Return the name (key) of every file in the bucket."""
    keys = []
    paginator = storage_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])
    return keys


def is_kiosk_csv(key):
    """True if the file name matches lmnh_hist_data_X.csv."""
    return key.startswith(CSV_PREFIX) and key.endswith(CSV_ENDING)


def is_exhibition_json(key):
    """True if the file name matches lmnh_exhibition_XXXXX.json."""
    return key.startswith(JSON_PREFIX) and key.endswith(JSON_ENDING)


def download_files(storage_client, bucket, keys, folder):
    """Download each key into the folder and return the local file paths."""
    os.makedirs(folder, exist_ok=True)
    paths = []
    for key in keys:
        path = f"{folder}/{key}"
        storage_client.download_file(bucket, key, path)
        logging.info("Downloaded %s", key)
        paths.append(path)
    return paths


def combine_csvs(csv_paths, output_path):
    """Stack all kiosk CSVs into one file and return the row count."""
    tables = []
    for path in csv_paths:
        tables.append(pd.read_csv(path, dtype=str))
    combined = pd.concat(tables, ignore_index=True)
    combined.to_csv(output_path, index=False)
    return len(combined)


def main():
    logging.basicConfig(level=logging.INFO,
                        format="%(levelname)s: %(message)s")
    load_dotenv()

    bucket = os.getenv("BUCKET_NAME")
    if bucket is None:
        raise ValueError("BUCKET_NAME missing from .env")

    storage_client = get_storage_client()
    all_keys = get_all_keys(storage_client, bucket)
    logging.info("Found %s files in bucket", len(all_keys))

    csv_keys = sorted(key for key in all_keys if is_kiosk_csv(key))
    json_keys = sorted(key for key in all_keys if is_exhibition_json(key))
    logging.info("Relevant: %s kiosk CSVs, %s exhibition JSONs",
                 len(csv_keys), len(json_keys))

    if len(csv_keys) == 0:
        logging.error("No kiosk CSV files found - nothing to combine")
        return

    csv_paths = download_files(storage_client, bucket, csv_keys, DATA_FOLDER)
    download_files(storage_client, bucket, json_keys, DATA_FOLDER)

    row_count = combine_csvs(csv_paths, f"{DATA_FOLDER}/{COMBINED_FILE}")
    logging.info("Wrote %s rows to %s/%s", row_count,
                 DATA_FOLDER, COMBINED_FILE)


if __name__ == "__main__":
    main()
