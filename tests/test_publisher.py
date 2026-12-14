"""Stage 2 tests with a fake Pub/Sub client (no Google Cloud needed)."""

import json
import os
import tempfile
import unittest

from ingestion.pubsub_publisher import publish_records, run_replay


class FakeFuture:
    def result(self, timeout=None):
        return "message-id"


class FakePublisher:
    def __init__(self):
        self.messages = []

    def publish(self, topic, data, **attributes):
        self.messages.append((topic, json.loads(data), attributes))
        return FakeFuture()


def rec(i):
    return {"event_id": str(i), "event_type": "IssuesEvent", "repo_name": "a/b",
            "actor_login": "x", "created_at": "2026-12-14T10:00:00Z", "text": "hi"}


class PublisherTests(unittest.TestCase):
    def test_publish_sets_dedupe_attribute(self):
        fake = FakePublisher()
        self.assertEqual(publish_records(fake, "projects/p/topics/t", [rec(1), rec(2)]), 2)
        topic, body, attrs = fake.messages[0]
        self.assertEqual(topic, "projects/p/topics/t")
        self.assertEqual(body["event_id"], "1")
        self.assertEqual(attrs, {"event_id": "1", "event_type": "IssuesEvent",
                                 "event_ts": "2026-12-14T10:00:00Z"})

    def test_replay_sends_every_line(self):
        fake = FakePublisher()
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "e.jsonl")
            with open(path, "w", encoding="utf-8") as f:
                for i in range(250):
                    f.write(json.dumps(rec(i)) + "\n")
            self.assertEqual(run_replay(fake, "t", path, rate_per_second=0), 250)
        self.assertEqual(len(fake.messages), 250)


if __name__ == "__main__":
    unittest.main()
