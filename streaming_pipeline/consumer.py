"""Phase 1: read kiosk messages from the Kafka topic, clean and validate them.

Run it:  python3 consumer.py --max-messages 250
Nothing is written to the database in this phase. Valid messages are counted
and rejected ones are logged with the reason.
"""
import argparse
import json
import logging
import os
from collections import Counter
from datetime import datetime, time

from confluent_kafka import Consumer
from dotenv import load_dotenv

DEFAULT_TOPIC = "lmnh"   # the topic named in the brief; TOPIC in .env overrides it

# Business rules from the brief
# open 9am, but 8:45 is allowed for early interactions
OPENING_TIME = time(8, 45)
CLOSING_TIME = time(18, 15)   # closes 6pm, but 6:15pm is allowed
LOWEST_VAL = -1               # -1 means "assistance / emergency request"
HIGHEST_VAL = 4               # 0 to 4 are the five rating buttons
REQUEST_VAL = -1
VALID_TYPES = (0, 1)          # 0 = assistance, 1 = emergency

# Which kiosk sites belong to this project.
# CHECK THIS against your Week 1 data: only sites that had data files count.
VALID_SITES = ("0", "1", "2", "3", "4", "5")

REQUIRED_KEYS = ("at", "site", "val")
ALLOWED_KEYS = ("at", "site", "val", "type")

EMPTY_POLLS_BEFORE_STOP = 10  # stop after this many seconds with no new message
# we count the values seen in these fields
FIELDS_TO_COUNT = ("site", "val", "type")


# ---------------------------------------------------------------
# SETTINGS: read the Kafka credentials from the .env file
# ---------------------------------------------------------------
def get_setting(name):
    """Return an environment variable, or stop with a clear message if it is missing."""
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"Missing {name}. Add it to your .env file.")
    return value


def build_consumer():
    """Create a Kafka consumer using the credentials in the environment."""
    config = {
        "bootstrap.servers": get_setting("BOOTSTRAP_SERVERS"),
        "security.protocol": os.environ.get("SECURITY_PROTOCOL", "SASL_SSL"),
        "sasl.mechanisms": os.environ.get("SASL_MECHANISM", "PLAIN"),
        "sasl.username": get_setting("USERNAME"),
        "sasl.password": get_setting("PASSWORD"),
        "group.id": os.environ.get("GROUP", "lmnh-phase1-explore"),
        # If this group has no saved position, "earliest" starts at the oldest message
        "auto.offset.reset": os.environ.get("AUTO_OFFSET", "earliest"),
        # Do not save our position, so every run reads from the start again
        "enable.auto.commit": False,
    }
    return Consumer(config)


# ---------------------------------------------------------------
# TRANSFORM: check one message
# ---------------------------------------------------------------
def parse_message(raw_bytes):
    """Turn the raw bytes from Kafka into a dictionary.
    Returns (message, None) if it is a JSON object, or (None, reason) if not."""
    try:
        message = json.loads(raw_bytes)
    except (ValueError, TypeError):
        return None, "message is not valid JSON"
    if not isinstance(message, dict):
        return None, "message is not a JSON object"
    return message, None


def is_whole_number(value):
    """True for a real whole number. True/False are excluded because Python counts them as ints."""
    if isinstance(value, bool):
        return False
    return isinstance(value, int)


def validate_message(message):
    """Check one message against the brief.
    Returns (cleaned_message, None) if it is good, or (None, reason) if it is bad."""
    keys = set(message.keys())
    if not keys.issuperset(REQUIRED_KEYS):
        return None, "missing keys"
    if not keys.issubset(ALLOWED_KEYS):
        return None, "unexpected keys"

    try:
        moment = datetime.fromisoformat(message["at"])
    except (ValueError, TypeError):
        return None, "invalid timestamp"

    site = str(message["site"])
    if site not in VALID_SITES:
        return None, "site is not part of this project"

    val = message["val"]
    if not is_whole_number(val):
        return None, "val is not a whole number"
    if val < LOWEST_VAL or val > HIGHEST_VAL:
        return None, "val out of range"

    request_type = message.get("type")
    if val == REQUEST_VAL:
        if request_type not in VALID_TYPES or not is_whole_number(request_type):
            return None, "request has an invalid type"
    elif request_type is not None:
        return None, "rating message should not have a type"

    if moment.time() < OPENING_TIME or moment.time() > CLOSING_TIME:
        return None, "outside opening hours"

    cleaned = {
        "at": moment,
        "site": int(site),
        "val": val,
        "type": request_type,
    }
    return cleaned, None


def process_message(raw_bytes):
    """Parse then validate one raw message. Returns (cleaned_message, None) or (None, reason)."""
    message, reason = parse_message(raw_bytes)
    if reason is not None:
        return None, reason
    return validate_message(message)


# ---------------------------------------------------------------
# CONSUME: read messages and count the results
# ---------------------------------------------------------------
def consume(consumer, max_messages):
    """Read up to max_messages messages.
    Returns (number_valid, rejected_reason_counts, field_counts).
    field_counts holds, for site, val, type and the set of keys, how often each value was seen."""
    valid_count = 0
    rejected_counts = Counter()
    field_counts = {field: Counter() for field in FIELDS_TO_COUNT}
    field_counts["keys"] = Counter()
    seen = 0
    empty_polls = 0

    while seen < max_messages and empty_polls < EMPTY_POLLS_BEFORE_STOP:
        message = consumer.poll(1.0)
        if message is None:
            empty_polls += 1
            logging.debug("No message yet (%s/%s)",
                          empty_polls, EMPTY_POLLS_BEFORE_STOP)
            continue
        empty_polls = 0

        if message.error():
            logging.error("Kafka error: %s", message.error())
            continue

        seen += 1
        logging.debug("Raw: %s", message.value())
        count_fields(message.value(), field_counts)
        cleaned, reason = process_message(message.value())
        if reason is not None:
            rejected_counts[reason] += 1
            logging.warning("Rejected (%s): %s", reason,
                            str(message.value())[:200])
        else:
            valid_count += 1
            logging.debug("Valid: %s", cleaned)

        if seen % 100 == 0:
            logging.info("Read %s messages so far", seen)

    if empty_polls >= EMPTY_POLLS_BEFORE_STOP:
        logging.info("No new messages for %s seconds, stopping",
                     EMPTY_POLLS_BEFORE_STOP)
    if seen == 0:
        logging.warning(
            "No messages received. Check the credentials, the broker address and the topic name.")
    return valid_count, rejected_counts, field_counts


def count_fields(raw_bytes, field_counts):
    """Before any checking, note which values and keys appear, so odd ones stand out."""
    message, reason = parse_message(raw_bytes)
    if reason is not None:
        return
    field_counts["keys"][", ".join(sorted(message.keys()))] += 1
    for field in FIELDS_TO_COUNT:
        field_counts[field][str(message.get(field))] += 1


def log_summary(valid_count, rejected_counts, field_counts):
    """Write the final counts to the log."""
    total_rejected = sum(rejected_counts.values())
    logging.info("Finished: %s valid, %s rejected",
                 valid_count, total_rejected)
    for reason, count in rejected_counts.most_common():
        logging.info("  %s x %s", count, reason)
    for field, counts in field_counts.items():
        logging.info("Values seen in %s (before checking):", field)
        for value, count in sorted(counts.items()):
            logging.info("  %s: %s", value, count)


def main():
    """Command line entry point."""
    parser = argparse.ArgumentParser(
        description="Read and validate messages from the lmnh topic")
    parser.add_argument("--max-messages", type=int, default=200,
                        help="stop after this many messages (default 200)")
    parser.add_argument("--verbose", action="store_true",
                        help="also log every raw message, every valid message and every empty poll")
    args = parser.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    load_dotenv()

    topic = os.environ.get("TOPIC", DEFAULT_TOPIC)
    consumer = build_consumer()
    consumer.subscribe([topic])
    logging.info("Subscribed to topic '%s'", topic)
    try:
        valid_count, rejected_counts, field_counts = consume(
            consumer, args.max_messages)
        log_summary(valid_count, rejected_counts, field_counts)
    except KeyboardInterrupt:
        logging.info("Stopped by user")
    finally:
        consumer.close()
        logging.info("Consumer closed")


if __name__ == "__main__":
    main()
