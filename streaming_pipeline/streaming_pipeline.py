"""Phase 2: the full live ETL pipeline.

Reads kiosk messages from Kafka, cleans and checks each one, and loads the good ones
into the museum database as they arrive.

Run from the week_2 folder:
    python3 pipeline.py                     run until you press Ctrl+C
    python3 pipeline.py --max-messages 50   stop after 50 messages (useful for testing)
"""
import argparse
import logging
import os
from collections import Counter

import psycopg2
from dotenv import load_dotenv

from consumer import build_consumer, process_message, DEFAULT_TOPIC, REQUEST_VAL

TIMEZONE = "Europe/London"   # the museum's time zone
# remind us we are still waiting after this many quiet seconds
EMPTY_POLLS_PER_REMINDER = 60
MESSAGES_PER_PROGRESS_LOG = 50

# Each statement adds a row only if the same press is not already in the table.
# That makes it safe to see the same message twice (for example after a restart).
RATING_SQL = """
    INSERT INTO rating_interaction (exhibition_id, rating_id, event_at)
    SELECT %(exhibition_id)s, %(type_id)s, %(event_at)s
    WHERE NOT EXISTS (
        SELECT 1 FROM rating_interaction
        WHERE exhibition_id = %(exhibition_id)s
          AND rating_id = %(type_id)s
          AND event_at = %(event_at)s)
"""
REQUEST_SQL = """
    INSERT INTO request_interaction (exhibition_id, request_id, event_at)
    SELECT %(exhibition_id)s, %(type_id)s, %(event_at)s
    WHERE NOT EXISTS (
        SELECT 1 FROM request_interaction
        WHERE exhibition_id = %(exhibition_id)s
          AND request_id = %(type_id)s
          AND event_at = %(event_at)s)
"""


# ---------------------------------------------------------------
# Database connection and lookups
# ---------------------------------------------------------------
def get_connection():
    """Connect to the database using details from the .env file."""
    for name in ("DB_HOST", "DB_NAME", "DB_USER"):
        if os.getenv(name) is None:
            raise ValueError(f"{name} missing from .env")
    connection = psycopg2.connect(
        host=os.getenv("DB_HOST"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        sslmode=os.getenv("DB_SSLMODE", "prefer"),
    )
    with connection.cursor() as cursor:
        cursor.execute("SET TIME ZONE %s", (TIMEZONE,))
    connection.commit()
    return connection


def get_lookup(cursor, query):
    """Run a query returning two columns and turn it into a dictionary."""
    cursor.execute(query)
    lookup = {}
    for key, database_id in cursor.fetchall():
        lookup[key] = database_id
    return lookup


def load_lookups(connection):
    """Read the small master tables once, so each message can be translated to database ids."""
    with connection.cursor() as cursor:
        lookups = {
            "exhibition": get_lookup(cursor, "SELECT public_id, exhibition_id FROM exhibition"),
            "rating": get_lookup(cursor, "SELECT rating_value, rating_id FROM rating"),
            "request": get_lookup(cursor, "SELECT request_value, request_id FROM request"),
        }
    connection.commit()
    return lookups


# ---------------------------------------------------------------
# TRANSFORM: from a checked message to a database row
# ---------------------------------------------------------------
def site_to_public_id(site_number):
    """Turn a kiosk site number into an exhibition code: 4 -> 'EXH_04'.
    ASSUMPTION: site N matches exhibition EXH_0N (to be confirmed with the coaches)."""
    return "EXH_" + str(site_number).zfill(2)


def to_database_row(cleaned, lookups):
    """Translate a checked message into the SQL to run and its values.
    Returns ((sql, values), None) if it can be stored, or (None, reason) if not."""
    public_id = site_to_public_id(cleaned["site"])
    if public_id not in lookups["exhibition"]:
        return None, "site does not match a known exhibition"

    values = {
        "exhibition_id": lookups["exhibition"][public_id],
        "event_at": cleaned["at"],
    }
    if cleaned["val"] == REQUEST_VAL:
        if cleaned["type"] not in lookups["request"]:
            return None, "request type not in request table"
        values["type_id"] = lookups["request"][cleaned["type"]]
        return (REQUEST_SQL, values), None

    if cleaned["val"] not in lookups["rating"]:
        return None, "rating value not in rating table"
    values["type_id"] = lookups["rating"][cleaned["val"]]
    return (RATING_SQL, values), None


def prepare_message(raw_bytes, lookups):
    """Check one raw message and translate it. Returns ((sql, values), None) or (None, reason)."""
    cleaned, reason = process_message(raw_bytes)
    if reason is not None:
        return None, reason
    return to_database_row(cleaned, lookups)


# ---------------------------------------------------------------
# LOAD: one message at a time
# ---------------------------------------------------------------
def insert_interaction(connection, sql, values):
    """Run one insert and save it. Returns 1 if a row was added, 0 if it was already there."""
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql, values)
            rows_added = cursor.rowcount
        connection.commit()
    except psycopg2.Error:
        connection.rollback()
        raise
    return rows_added


def handle_message(message, consumer, connection, lookups, counts):
    """Process one Kafka message: check it, store it if good, then record that we have dealt with it.
    The database is saved BEFORE Kafka is told, so a crash can repeat a message but never lose one."""
    row, reason = prepare_message(message.value(), lookups)
    if reason is not None:
        counts["rejected"] += 1
        counts["rejected: " + reason] += 1
        logging.warning("Rejected (%s): %s", reason,
                        str(message.value())[:200])
    else:
        sql, values = row
        rows_added = insert_interaction(connection, sql, values)
        if rows_added == 1:
            counts["inserted"] += 1
            logging.debug("Inserted: %s", values)
        else:
            counts["duplicate"] += 1
            logging.warning("Already in the database, skipped: %s", values)
    consumer.commit(message=message, asynchronous=False)


def run_pipeline(consumer, connection, lookups, counts, max_messages):
    """Read messages until told to stop (Ctrl+C), or until max_messages have been handled."""
    handled = 0
    empty_polls = 0
    while max_messages is None or handled < max_messages:
        message = consumer.poll(1.0)
        if message is None:
            empty_polls += 1
            if empty_polls % EMPTY_POLLS_PER_REMINDER == 0:
                logging.info(
                    "Still waiting for messages (%s quiet seconds)", empty_polls)
            continue
        empty_polls = 0

        if message.error():
            logging.error("Kafka error: %s", message.error())
            continue

        handle_message(message, consumer, connection, lookups, counts)
        handled += 1
        if handled % MESSAGES_PER_PROGRESS_LOG == 0:
            logging.info("Handled %s messages: %s inserted, %s rejected",
                         handled, counts["inserted"], counts["rejected"])


def log_summary(counts):
    """Write the final counts to the log."""
    logging.info("Finished: %s inserted, %s duplicates, %s rejected",
                 counts["inserted"], counts["duplicate"], counts["rejected"])
    for name, count in sorted(counts.items()):
        if name.startswith("rejected: "):
            logging.info("  %s x %s", count, name[len("rejected: "):])


def main():
    """Command line entry point."""
    parser = argparse.ArgumentParser(
        description="Live ETL: Kafka to the museum database")
    parser.add_argument("--max-messages", type=int, default=None,
                        help="stop after this many messages (default: run until Ctrl+C)")
    parser.add_argument("--verbose", action="store_true",
                        help="also log every inserted row")
    args = parser.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    load_dotenv()

    connection = get_connection()
    lookups = load_lookups(connection)
    logging.info("Connected to the database and loaded %s exhibitions", len(
        lookups["exhibition"]))

    consumer = build_consumer()
    topic = os.environ.get("TOPIC", DEFAULT_TOPIC)
    consumer.subscribe([topic])
    logging.info("Subscribed to topic '%s'", topic)

    counts = Counter()
    try:
        run_pipeline(consumer, connection, lookups, counts, args.max_messages)
    except KeyboardInterrupt:
        logging.info("Stopped by user")
    except psycopg2.Error as error:
        logging.error(
            "Database error, stopping so no message is lost: %s", error)
        raise SystemExit(1) from error
    finally:
        log_summary(counts)
        consumer.close()
        connection.close()
        logging.info("Consumer and database connection closed")


if __name__ == "__main__":
    main()
