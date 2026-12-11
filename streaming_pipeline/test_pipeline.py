# pylint: disable=unused-argument

"""Unit tests for pipeline.py. No Kafka and no database needed. Run: pytest -v"""
import json
from collections import Counter

import psycopg2
import pytest

from streaming_pipeline import (REQUEST_SQL, RATING_SQL, handle_message, insert_interaction,
                                prepare_message, run_pipeline, site_to_public_id, to_database_row)

LOOKUPS = {
    "exhibition": {"EXH_01": 11, "EXH_02": 12},
    "rating": {0: 20, 1: 21, 2: 22, 3: 23, 4: 24},
    "request": {0: 30, 1: 31},
}


def good_rating_bytes():
    """A raw rating message that passes every check."""
    message = {"at": "2023-03-06T10:30:00+00:00", "site": "1", "val": 3}
    return json.dumps(message).encode()


def good_request_bytes():
    """A raw emergency request that passes every check."""
    message = {"at": "2023-03-06T10:30:00+00:00",
               "site": "2", "val": -1, "type": 1}
    return json.dumps(message).encode()


class FakeMessage:
    """Stands in for a Kafka message."""

    def __init__(self, data):
        self.data = data

    def error(self):
        return None

    def value(self):
        return self.data


class FakeCursor:
    """Stands in for a database cursor. 'with' needs __enter__ and __exit__."""

    def __init__(self, connection):
        self.connection = connection
        self.rowcount = 1

    def __enter__(self):
        return self

    def __exit__(self, error_type, error, traceback):
        return False

    def execute(self, sql, values):
        if self.connection.fail:
            raise psycopg2.OperationalError("database is down")
        self.rowcount = self.connection.rows_to_report
        self.connection.executed.append((sql, values))


class FakeConnection:
    """Stands in for a database connection. It writes what happens into a shared list."""

    def __init__(self, events):
        self.events = events
        self.executed = []
        self.fail = False
        self.rows_to_report = 1

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.events.append("database commit")

    def rollback(self):
        self.events.append("database rollback")


class FakeConsumer:
    """Stands in for a Kafka consumer. It hands out its messages, then None."""

    def __init__(self, events, messages=()):
        self.events = events
        self.messages = list(messages)

    def poll(self, _timeout):
        if self.messages:
            return self.messages.pop(0)
        return None

    def commit(self, message=None, asynchronous=True):
        self.events.append("kafka commit")


def test_site_number_becomes_exhibition_code():
    assert site_to_public_id(4) == "EXH_04"
    assert site_to_public_id(11) == "EXH_11"


def test_rating_is_translated_to_database_ids():
    cleaned = {"at": "2023-03-06T10:30:00", "site": 1, "val": 3, "type": None}
    row, reason = to_database_row(cleaned, LOOKUPS)
    assert reason is None
    sql, values = row
    assert sql == RATING_SQL
    assert values["exhibition_id"] == 11
    assert values["type_id"] == 23


def test_request_is_translated_to_database_ids():
    cleaned = {"at": "2023-03-06T10:30:00", "site": 2, "val": -1, "type": 1}
    row, reason = to_database_row(cleaned, LOOKUPS)
    assert reason is None
    sql, values = row
    assert sql == REQUEST_SQL
    assert values["exhibition_id"] == 12
    assert values["type_id"] == 31


def test_site_missing_from_exhibition_table_is_rejected():
    cleaned = {"at": "2023-03-06T10:30:00", "site": 5, "val": 3, "type": None}
    row, reason = to_database_row(cleaned, LOOKUPS)
    assert row is None
    assert reason == "site does not match a known exhibition"


def test_rating_missing_from_rating_table_is_rejected():
    lookups = dict(LOOKUPS)
    lookups["rating"] = {0: 20}
    cleaned = {"at": "2023-03-06T10:30:00", "site": 1, "val": 3, "type": None}
    row, reason = to_database_row(cleaned, lookups)
    assert row is None
    assert reason == "rating value not in rating table"


def test_bad_message_is_rejected_before_translation():
    row, reason = prepare_message(b"garbage", LOOKUPS)
    assert row is None
    assert reason == "message is not valid JSON"


def test_good_message_is_prepared():
    row, reason = prepare_message(good_rating_bytes(), LOOKUPS)
    assert reason is None
    assert row[0] == RATING_SQL


def test_valid_message_is_saved_before_kafka_is_told():
    events = []
    connection = FakeConnection(events)
    consumer = FakeConsumer(events)
    counts = Counter()
    handle_message(FakeMessage(good_rating_bytes()),
                   consumer, connection, LOOKUPS, counts)
    assert events == ["database commit", "kafka commit"]
    assert counts["inserted"] == 1


def test_rejected_message_is_not_inserted_but_is_marked_as_done():
    events = []
    connection = FakeConnection(events)
    consumer = FakeConsumer(events)
    counts = Counter()
    handle_message(FakeMessage(b"garbage"), consumer,
                   connection, LOOKUPS, counts)
    assert not connection.executed
    assert events == ["kafka commit"]
    assert counts["rejected"] == 1
    assert counts["rejected: message is not valid JSON"] == 1


def test_duplicate_message_is_counted_not_inserted():
    events = []
    connection = FakeConnection(events)
    connection.rows_to_report = 0
    consumer = FakeConsumer(events)
    counts = Counter()
    handle_message(FakeMessage(good_rating_bytes()),
                   consumer, connection, LOOKUPS, counts)
    assert counts["duplicate"] == 1
    assert counts["inserted"] == 0


def test_database_error_rolls_back_and_does_not_tell_kafka():
    events = []
    connection = FakeConnection(events)
    connection.fail = True
    consumer = FakeConsumer(events)
    with pytest.raises(psycopg2.OperationalError):
        handle_message(FakeMessage(good_rating_bytes()),
                       consumer, connection, LOOKUPS, Counter())
    assert events == ["database rollback"]


def test_insert_interaction_returns_rows_added():
    connection = FakeConnection([])
    rows_added = insert_interaction(
        connection, RATING_SQL, {"exhibition_id": 11})
    assert rows_added == 1


def test_run_pipeline_stops_at_max_messages():
    events = []
    messages = [FakeMessage(good_rating_bytes()), FakeMessage(good_request_bytes()),
                FakeMessage(good_rating_bytes())]
    consumer = FakeConsumer(events, messages)
    counts = Counter()
    run_pipeline(consumer, FakeConnection(events), LOOKUPS, counts, 2)
    assert counts["inserted"] == 2
    assert len(consumer.messages) == 1
