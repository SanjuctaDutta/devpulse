"""Stage 3: the record contract every stage agrees on, and how to check it."""

from datetime import datetime, timezone

# Fields produced by ingestion/github_poller.to_record (Stage 1).
REQUIRED_FIELDS = {
    "event_id": str,
    "event_type": str,
    "repo_name": str,
    "actor_login": str,
    "created_at": str,
    "text": str,
}
OPTIONAL_FIELDS = {"action": (str, type(None))}

TEXT_EVENT_TYPES = {"IssuesEvent", "IssueCommentEvent", "PullRequestEvent"}


class InvalidRecord(ValueError):
    """Raised when a record breaks the contract. Message says what is wrong."""


def parse_timestamp(value):
    """Parse GitHub's ISO-8601 timestamp ('2026-12-03T13:45:10Z') to epoch seconds."""
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def to_iso(epoch_seconds):
    """Epoch seconds -> '2026-12-14T14:05:00Z' (what BigQuery TIMESTAMP accepts)."""
    return datetime.fromtimestamp(epoch_seconds, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def validate_record(record):
    """Return the record if valid, otherwise raise InvalidRecord.

    Checks: it is a dict, required fields exist with the right types and are not
    empty, the event type is one we handle, and created_at is a real timestamp.
    """
    if not isinstance(record, dict):
        raise InvalidRecord(f"expected a JSON object, got {type(record).__name__}")
    for field, expected in REQUIRED_FIELDS.items():
        if field not in record:
            raise InvalidRecord(f"missing field '{field}'")
        if not isinstance(record[field], expected):
            raise InvalidRecord(f"field '{field}' should be {expected.__name__}")
        if field != "text" and not record[field].strip():
            raise InvalidRecord(f"field '{field}' is empty")
    if not record["text"].strip():
        raise InvalidRecord("field 'text' is empty")
    if record["event_type"] not in TEXT_EVENT_TYPES:
        raise InvalidRecord(f"unsupported event_type '{record['event_type']}'")
    for field, expected in OPTIONAL_FIELDS.items():
        if field in record and not isinstance(record[field], expected):
            raise InvalidRecord(f"field '{field}' has the wrong type")
    try:
        parse_timestamp(record["created_at"])
    except ValueError as err:
        raise InvalidRecord(f"bad created_at: {err}") from err
    return record


def dead_letter_row(stage, error, raw):
    """Build a row for the dead_letter table, so no bad input is lost silently."""
    return {
        "error_stage": stage,
        "error_message": str(error)[:1000],
        "raw_payload": raw if isinstance(raw, str) else repr(raw)[:10000],
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
