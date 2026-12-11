# Streaming pipeline: Kafka to PostgreSQL

Reads kiosk button presses from a Kafka topic as they happen, checks each one, and stores the good ones in the museum database. It runs on an AWS EC2 server, built with Terraform. The dashboards in `../dashboard` read the same database.

```
kiosks -> Kafka topic "lmnh" -> streaming_pipeline.py (on EC2) -> PostgreSQL (RDS) -> Tableau
```

## Files

| File | What it does |
|---|---|
| `consumer.py` | connects to Kafka, and checks one message (`validate_message`). Run on its own it only reads and counts, it does not write to the database |
| `streaming_pipeline.py` | the full pipeline: reads, validates, translates to database ids, inserts |
| `reset_db.sh` | deletes every button press but keeps all tables and exhibition data |
| `test_consumer.py`, `test_pipeline.py` | unit tests (no Kafka or database needed) |
| `requirements.txt` | Python packages |
| `../terraform/ec2.tf` | the EC2 server and its security group (the rest of `../terraform` is the database) |

## Setup from scratch

You need Python 3, Terraform, `psql` (the PostgreSQL command-line client), AWS credentials set in your terminal, an EC2 key pair, and the Kafka connection details supplied with the project.

**1. Have the database ready.** The pipeline writes to the museum database. If it does not exist yet, in `terraform/` create a `terraform.tfvars` file (ignored by git):

```
owner         = "your-name"
db_password   = "choose-a-password"
key_pair_name = "name-of-your-ec2-key-pair"
ssh_cidr      = "your.ip.address/32"
```

Then run `terraform init` and `terraform apply` in the `terraform` folder. This builds the database and the EC2 server. Create the tables, in the repository's top folder (it asks for the password; this drops and recreates every table):

```
psql -h YOUR_DB_HOST -U museum_admin -d museum -f batch_pipeline/schema.sql
```

**2. Install the packages.** In a terminal, in the repository's top folder:

```
python3 -m venv .venv
source .venv/bin/activate
pip install -r streaming_pipeline/requirements.txt
```

This installs `confluent-kafka`, `python-dotenv`, `psycopg2-binary` and `pytest`.

**3. Create the settings file.** Create a file called `.env` in the repository's top folder. It is ignored by git and must never be committed. The scripts find it automatically, including when you run them from `streaming_pipeline`.

| Name | Used for |
|---|---|
| `BOOTSTRAP_SERVERS`, `USERNAME`, `PASSWORD`, `TOPIC` | Kafka connection and topic |
| `SECURITY_PROTOCOL`, `SASL_MECHANISM` | `SASL_SSL` and `PLAIN` |
| `GROUP`, `AUTO_OFFSET` | consumer group, and `earliest` to start from the oldest message |
| `DB_HOST` | the database address (the "Endpoint" in the AWS RDS console) |
| `DB_NAME`, `DB_USER`, `DB_PASSWORD` | `museum`, `museum_admin` (unless you changed `db_username`), and the `db_password` you chose |
| `DB_PORT`, `DB_SSLMODE` | optional; default to `5432` and `prefer` |

## Run it

In a terminal, in the `streaming_pipeline` folder, with the virtual environment active:

```
python3 consumer.py --max-messages 200          # read and check only, nothing is stored
python3 streaming_pipeline.py --max-messages 50   # store 50 messages then stop
python3 streaming_pipeline.py                     # run until Ctrl+C
```

Add `--verbose` for a log line per message.

## What counts as a valid message

A message is rejected (logged with a reason, not stored) unless:

- it is a JSON object with the keys `at`, `site` and `val`, and no keys other than those and `type`
- `at` is a valid ISO timestamp between 08:45 and 18:15
- `site` is `"0"` to `"5"` (the exhibitions in this project)
- `val` is a whole number from -1 to 4: 0 to 4 are ratings, and -1 is a request
- a request (`val` -1) has `type` 0 (assistance) or 1 (emergency); a rating has no `type`

## How it handles problems

- **Bad message:** rejected and logged; the pipeline carries on.
- **Same message twice:** the insert only adds a row if it is not already there, so a restart cannot create duplicates.
- **Order of saving:** the database is saved first and Kafka is told afterwards, so a crash can repeat a message but never lose one.
- **Database error:** the change is rolled back, the error is logged, and the pipeline stops (exit code 1) rather than skipping data.
- **Logging:** progress every 50 messages, a "still waiting" line when it is quiet, and a summary on exit.

## Tests

```
pytest -v
```

## Deploying to EC2

1. In `../terraform`, add `key_pair_name` and `ssh_cidr` to `terraform.tfvars` (never committed), then run `terraform apply`. It prints `pipeline_server_ip`.
2. Copy the files and `.env` to the server (replace `KEY.pem` and `IP`):

```
ssh -i KEY.pem ec2-user@IP "mkdir -p ~/pipeline"
scp -i KEY.pem consumer.py streaming_pipeline.py requirements.txt ../.env ec2-user@IP:~/pipeline/
```

Run both commands in the `streaming_pipeline` folder.

3. Log in, install the packages and start the pipeline in the background:

```
ssh -i KEY.pem ec2-user@IP
cd ~/pipeline
pip3 install -r requirements.txt
nohup python3 streaming_pipeline.py > pipeline.log 2>&1 &
tail -f pipeline.log
```

4. To stop it: `pkill -f streaming_pipeline.py`.

The public IP changes if the server is stopped and started, and the pipeline does not restart by itself: log in again and repeat step 3.

## Resetting the database

This deletes every button press but keeps the tables and exhibition data. In the repository's top folder (the one that holds `.env`), with `psql` installed:

```
bash streaming_pipeline/reset_db.sh
```

## Known limits

- The pipeline is started by hand and does not restart itself after a reboot.
- The server and database are open to the internet to keep the project simple. This should be tightened for real use.
