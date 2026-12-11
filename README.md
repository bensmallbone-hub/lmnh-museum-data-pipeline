# LMNH museum data pipeline

An end-to-end data pipeline for a museum case study, the Liverpool Museum of Natural History (LMNH), built as part of a data engineering course. Visitors press kiosk buttons next to each exhibition to rate it (0 to 4) or to ask for assistance or help in an emergency. This project loads the historical button presses into a cloud database, keeps the database up to date from a live Kafka stream, and shows the results on two dashboards.

```
Historical files (S3) --> batch_pipeline/pipeline.py ----+
                                                         +--> PostgreSQL (AWS RDS) --> notebook and Tableau dashboards
Kiosks --> Kafka topic --> streaming_pipeline (on EC2) --+
```

**Built with:** Python (pandas, boto3, psycopg2, confluent-kafka, pytest), PostgreSQL on AWS RDS, an AWS EC2 server, Terraform, Altair and Jupyter, and Tableau.

## Dashboards

![Exhibition ratings dashboard](dashboard/exhibition_ratings.png)

![Visitor safety dashboard](dashboard/visitor_safety.png)

## What is in this repository

| Folder | What it holds |
|---|---|
| [`batch_pipeline/`](batch_pipeline/README.md) | loads the historical kiosk files from S3 into the database, the database design (`schema.sql`), and the analysis notebook |
| [`streaming_pipeline/`](streaming_pipeline/README.md) | the live Kafka pipeline, its 33 unit tests, and a script that resets the database |
| [`dashboard/`](dashboard/README.md) | the Tableau dashboards: the SQL query, screenshots, and how they connect to the data |
| `terraform/` | the AWS resources: the database (`main.tf`) and the pipeline server (`ec2.tf`) |

## Quick start

Each folder's README repeats the steps it needs, so you can start from any of them.

**You need:** Python 3, Git, Terraform, `psql` (the PostgreSQL command-line client), AWS credentials set in your terminal, an EC2 key pair, and the S3 and Kafka details supplied with the project.

**1. Install the packages.** In the repository's top folder:

```
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

**2. Create the settings file.** Copy `.env.example` to `.env` in the top folder and fill it in. `.env` is ignored by git and must never be committed.

| Name | What it is |
|---|---|
| `ACCESS_KEY_ID`, `SECRET_ACCESS_KEY`, `BUCKET_NAME` | S3 access, for the batch pipeline |
| `DB_HOST` | the database address (the "Endpoint" in the AWS RDS console) |
| `DB_NAME`, `DB_USER`, `DB_PASSWORD` | `museum`, `museum_admin`, and the password you choose in step 3 |
| `DB_PORT`, `DB_SSLMODE` | optional; default to `5432` and `prefer` |
| `BOOTSTRAP_SERVERS`, `USERNAME`, `PASSWORD`, `TOPIC`, `GROUP` | Kafka connection, for the streaming pipeline (`TOPIC` is `lmnh`) |
| `SECURITY_PROTOCOL`, `SASL_MECHANISM`, `AUTO_OFFSET` | `SASL_SSL`, `PLAIN` and `earliest` |

**3. Build the AWS resources.** Copy `terraform/terraform.tfvars.example` to `terraform/terraform.tfvars` and fill it in. Then, in the `terraform` folder:

```
terraform init
terraform apply
```

**4. Create the database tables.** In the top folder (it asks for the database password). This drops and recreates every table, so only use it on an empty database:

```
psql -h YOUR_DB_HOST -U museum_admin -d museum -f batch_pipeline/schema.sql
```

**5. Load the historical data.** In the `batch_pipeline` folder:

```
python3 pipeline.py --dry-run     # check the data, change nothing
python3 pipeline.py               # download, clean and load
```

**6. Run the live pipeline.** In the `streaming_pipeline` folder:

```
python3 streaming_pipeline.py --max-messages 50
```

To run it continuously on the EC2 server, see [streaming_pipeline/README.md](streaming_pipeline/README.md).

**7. Run the tests.** In the `streaming_pipeline` folder:

```
pytest
```

**8. Analysis and dashboards.** Open `batch_pipeline/analysis.ipynb` in VS Code, choose the `.venv` Python as the kernel, and run all cells. The dashboard details are in [dashboard/README.md](dashboard/README.md).

To remove everything, run `terraform destroy` in the `terraform` folder. This deletes the database and its data.

## How the data is checked

Both pipelines reject bad data and say why, instead of loading it.

| Check | Batch pipeline (CSV files) | Streaming pipeline (Kafka messages) |
|---|---|---|
| Format | timestamp must look like `2023-03-06 14:05:00` | message must be a JSON object with `at`, `site` and `val` (and `type` for requests only) |
| Exhibition | `site` must match a known exhibition | `site` must be `"0"` to `"5"` |
| Value | `val` is a rating (0 to 4) or `-1` for a request | same |
| Requests | `type` must be a known request type | `type` must be 0 (assistance) or 1 (emergency) |
| Opening hours | not checked when loading; the notebook removes presses outside 08:45 to 18:15 | rejected outside 08:45 to 18:15 |
| Rejected rows | saved to `data/rejected_rows.csv` with the reason | logged with the reason |
| Safe to repeat | refuses to add to a table that already has data unless `--reload` is used | skips a press that is already stored, so a restart cannot create duplicates |

The streaming pipeline saves each message to the database before telling Kafka it has been handled, so a crash can repeat a message but never lose one.

## Known limitations

- The historical data covers a single day, and the live data only a few days, so trends over time are short.
- The link between kiosk site numbers and exhibitions (site `N` is exhibition `EXH_0N`) is an assumption, still to be confirmed with the data provider.
- The batch pipeline has no automated tests. It can be checked with `--dry-run`.
- The streaming pipeline is started by hand and does not restart itself after a reboot.
- The database accepts connections from anywhere, because the Tableau Cloud servers connect to it. A production system would restrict this.
- The published dashboards need a login for the training Tableau Cloud account, so screenshots are included above.

## Security

Never commit `.env`, `terraform.tfvars`, `*.tfstate`, `*.pem` key files, or anything containing a password. They are all listed in `.gitignore`.
