"""Unit tests for the validation rules and the consume loop. Run: pytest -v"""
import json

from consumer import consume, parse_message, process_message, validate_message


def good_rating():
    """A message that should pass every check."""
    return {"at": "2023-03-06T10:30:00.123456+00:00", "site": "1", "val": 3}


def good_request():
    """A valid assistance request."""
    return {"at": "2023-03-06T10:30:00.123456+00:00", "site": "1", "val": -1, "type": 0}


def test_good_rating_is_accepted():
    cleaned, reason = validate_message(good_rating())
    assert reason is None
    assert cleaned["val"] == 3
    assert cleaned["site"] == 1


def test_good_request_is_accepted():
    cleaned, reason = validate_message(good_request())
    assert reason is None
    assert cleaned["type"] == 0


def test_missing_key_is_rejected():
    message = good_rating()
    del message["val"]
    cleaned, reason = validate_message(message)
    assert cleaned is None
    assert reason == "missing keys"


def test_extra_key_is_rejected():
    message = good_rating()
    message["junk"] = "x"
    cleaned, reason = validate_message(message)
    assert cleaned is None
    assert reason == "unexpected keys"


def test_bad_timestamp_is_rejected():
    message = good_rating()
    message["at"] = "not a time"
    cleaned, reason = validate_message(message)
    assert cleaned is None
    assert reason == "invalid timestamp"


def test_unknown_site_is_rejected():
    message = good_rating()
    message["site"] = "99"
    cleaned, reason = validate_message(message)
    assert cleaned is None
    assert reason == "site is not part of this project"


def test_val_too_high_is_rejected():
    message = good_rating()
    message["val"] = 5
    cleaned, reason = validate_message(message)
    assert cleaned is None
    assert reason == "val out of range"


def test_val_too_low_is_rejected():
    message = good_rating()
    message["val"] = -2
    cleaned, reason = validate_message(message)
    assert cleaned is None
    assert reason == "val out of range"


def test_text_val_is_rejected():
    message = good_rating()
    message["val"] = "3"
    cleaned, reason = validate_message(message)
    assert cleaned is None
    assert reason == "val is not a whole number"


def test_request_with_bad_type_is_rejected():
    message = good_request()
    message["type"] = 2
    cleaned, reason = validate_message(message)
    assert cleaned is None
    assert reason == "request has an invalid type"


def test_request_without_type_is_rejected():
    message = good_request()
    del message["type"]
    cleaned, reason = validate_message(message)
    assert cleaned is None
    assert reason == "request has an invalid type"


def test_rating_with_type_is_rejected():
    message = good_rating()
    message["type"] = 1
    cleaned, reason = validate_message(message)
    assert cleaned is None
    assert reason == "rating message should not have a type"


def test_before_opening_is_rejected():
    message = good_rating()
    message["at"] = "2023-03-06T08:44:59+00:00"
    cleaned, reason = validate_message(message)
    assert cleaned is None
    assert reason == "outside opening hours"


def test_after_closing_is_rejected():
    message = good_rating()
    message["at"] = "2023-03-06T18:15:01+00:00"
    cleaned, reason = validate_message(message)
    assert cleaned is None
    assert reason == "outside opening hours"


def test_opening_and_closing_times_are_allowed():
    early = good_rating()
    early["at"] = "2023-03-06T08:45:00+00:00"
    late = good_rating()
    late["at"] = "2023-03-06T18:15:00+00:00"
    assert validate_message(early)[1] is None
    assert validate_message(late)[1] is None


def test_invalid_json_is_rejected():
    message, reason = parse_message(b"\x00\xffnot json")
    assert message is None
    assert reason == "message is not valid JSON"


def test_json_list_is_rejected():
    message, reason = parse_message(b"[1, 2, 3]")
    assert message is None
    assert reason == "message is not a JSON object"


class FakeMessage:
    """Stands in for a Kafka message."""

    def __init__(self, data):
        self.data = data

    def error(self):
        return None

    def value(self):
        return self.data


class FakeConsumer:
    """Stands in for a Kafka consumer: hands out the messages it was given, then None."""

    def __init__(self, messages):
        self.messages = list(messages)

    def poll(self, _timeout):
        if self.messages:
            return self.messages.pop(0)
        return None


def test_consume_counts_valid_and_rejected():
    messages = [
        FakeMessage(json.dumps(good_rating()).encode()),
        FakeMessage(json.dumps(good_request()).encode()),
        FakeMessage(b"garbage"),
        FakeMessage(json.dumps({"at": "x"}).encode()),
    ]
    valid_count, rejected_counts, field_counts = consume(
        FakeConsumer(messages), 10)
    assert valid_count == 2
    assert rejected_counts["message is not valid JSON"] == 1
    assert rejected_counts["missing keys"] == 1
    assert field_counts["site"]["1"] == 2


def test_consume_survives_an_empty_message():
    valid_count, rejected_counts, _ = consume(
        FakeConsumer([FakeMessage(None)]), 10)
    assert valid_count == 0
    assert rejected_counts["message is not valid JSON"] == 1


def test_process_message_end_to_end():
    cleaned, reason = process_message(json.dumps(good_rating()).encode())
    assert reason is None
    assert cleaned["site"] == 1
