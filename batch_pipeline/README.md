# Batch pipeline: load the historical kiosk data

Downloads the historical kiosk files from S3, cleans and checks every row, and loads the good rows into the museum database. `analysis.ipynb` then answers the stakeholders' questions from that database.

## Setup from scratch

You need Python 3, Terraform, `psql` (the PostgreSQL command-line client), AWS credentials set in your terminal, and the S3 bucket name and keys supplied with the project.

**1. Install the packages.** In a terminal, in the repository's top folder:

```
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

`requirements.txt` must include `boto3`, `pandas`, `psycopg2-binary`, `python-dotenv`, `altair`, `vl-convert-python` (saves the chart images) and `jupyter`.

**2. Create the settings file.** Create a file called `.env` in the repository's top folder. It is ignored by git and must never be committed. The scripts find it automatically, including when you run them from `batch_pipeline`.

| Name | What it is |
|---|---|
| `ACCESS_KEY_ID`, `SECRET_ACCESS_KEY` | S3 keys supplied with the project |
| `BUCKET_NAME` | the S3 bucket name |
| `DB_HOST` | the database address (the "Endpoint" in the AWS RDS console, after step 3) |
| `DB_NAME` | `museum` |
| `DB_USER` | `museum_admin` unless you changed `db_username` in `terraform/variables.tf` |
| `DB_PASSWORD` | the `db_password` you choose in step 3 |
| `DB_PORT`, `DB_SSLMODE` | optional; default to `5432` and `prefer` |

**3. Build the database.** In `terraform/`, create a file called `terraform.tfvars` (ignored by git):

```
owner         = "your-name"
db_password   = "choose-a-password"
key_pair_name = "name-of-your-ec2-key-pair"
ssh_cidr      = "your.ip.address/32"
```

The last two are for the pipeline server (EC2) that is defined in the same folder, but Terraform needs a value for them. Then, in a terminal in the `terraform` folder:

```
terraform init
terraform apply
```

**4. Create the tables.** In the repository's top folder (it asks for the database password):

```
psql -h YOUR_DB_HOST -U museum_admin -d museum -f batch_pipeline/schema.sql
```

This drops and recreates every table, so only run it on an empty or throw-away database.

To delete the database and server later, run `terraform destroy` in the `terraform` folder. This deletes all the stored data.

Run every command in the rest of this page in the `batch_pipeline` folder.

## Files

| File | What it does |
|---|---|
| `extract.py` | downloads the kiosk CSV files (`lmnh_hist_data_*.csv`) and exhibition JSON files (`lmnh_exhibition_*.json`) from S3 into `data/`, and combines the CSVs into `data/combined_kiosk_data.csv` |
| `pipeline.py` | the main script: gets the CSVs, cleans them, and loads them into the database |
| `schema.sql` | creates the tables and fills in the exhibitions, floors, ratings and request types |
| `analysis.ipynb` | SQL queries, charts and written findings for the stakeholders |
| `charts/` | the charts from the notebook, saved as images |
| `data/` | files downloaded and written by the scripts |

## Running it

```
python3 extract.py                    # only download and combine the files
python3 pipeline.py                   # download, clean and load
python3 pipeline.py --skip-download   # use the CSV files already in data/
python3 pipeline.py --dry-run         # clean and check only, the database is not changed
python3 pipeline.py --reload          # empty the two interaction tables first, then load
```

## What the pipeline does

1. **Extract:** downloads the kiosk CSV files and combines them into one table.
2. **Transform:** checks each row (rules below).
3. **Load:** inserts all good rows in one go. If anything fails, the whole load is rolled back, the error is logged and the script exits with code 1.

A row is **rejected** if:

- `at` is not a timestamp in the form `2023-03-06 14:05:00`
- `site` is not a whole number, or does not match an exhibition (site `N` is treated as exhibition `EXH_0N`)
- `val` is not a whole number
- `val` is `-1` (a request) but `type` is missing or is not a known request type
- `val` is not a known rating value (0 to 4)

Rejected rows are saved to `data/rejected_rows.csv` with the line number and the reason, and the log shows how many rows were rejected for each reason. Times in the CSV have no time zone, so they are treated as museum time (`Europe/London`).

The loader will not add to tables that already contain data. It stops and asks you to use `--reload`, so running it twice cannot double the data.

## The database

Created by `schema.sql`:

- **Master data:** `department`, `floor`, `exhibition`, `rating`, `request`
- **One row per button press:** `rating_interaction` and `request_interaction`, each linked to an exhibition and stamped with `event_at`

`schema.sql` drops and recreates every table, so running it again deletes all data.

## The analysis notebook

`analysis.ipynb` connects to the database using the same `.env` settings. It checks the data first (the dates covered, and unusual bursts of presses), then answers each stakeholder question with a short SQL query, a chart and a note on what it means. It ends with a summary and a section on limitations. Open it in VS Code, pick the `.venv` Python as the kernel, and click **Run All**.

## Known limits

- The link between kiosk site numbers and exhibitions (site `N` is `EXH_0N`) is an assumption, still to be confirmed with the data provider.
- The loader does not remove presses outside opening hours or stuck buttons. The notebook does that when it analyses the data (08:45 to 18:15, and more than 5 presses in one minute at one exhibition).
