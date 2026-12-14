"""Unit tests for core logic (Stages 3–5). Run with:  python -m unittest -v"""

import json
import os
import tempfile
import unittest

from core.alerts import (
    AlertConfig,
    evaluate_severity,
    evaluate_window,
    new_state,
    sliding_window_starts,
)
from core.enrichment import (
    InvalidLLMResponse,
    build_prompt,
    cache_key,
    keyword_label,
    parse_response,
    validate_label,
)
from core.llm_client import (
    KeywordClient,
    LRUCache,
    TransientLLMError,
    call_with_retries,
    enrich_batch,
)
from core.schema import InvalidRecord, parse_timestamp, validate_record


def record(event_id="1", text="Login broken after v5.2", repo="acme/webapp",
           created_at="2026-12-14T14:05:00Z", event_type="IssuesEvent"):
    return {
        "event_id": event_id, "event_type": event_type, "action": "opened",
        "repo_name": repo, "actor_login": "octocat", "created_at": created_at,
        "text": text,
    }


class SchemaTests(unittest.TestCase):
    def test_valid_record_passes(self):
        self.assertEqual(validate_record(record())["event_id"], "1")

    def test_missing_field_rejected(self):
        bad = record()
        del bad["repo_name"]
        with self.assertRaisesRegex(InvalidRecord, "repo_name"):
            validate_record(bad)

    def test_empty_text_rejected(self):
        with self.assertRaises(InvalidRecord):
            validate_record(record(text="   "))

    def test_unsupported_event_type_rejected(self):
        with self.assertRaisesRegex(InvalidRecord, "unsupported"):
            validate_record(record(event_type="WatchEvent"))

    def test_bad_timestamp_rejected(self):
        with self.assertRaisesRegex(InvalidRecord, "created_at"):
            validate_record(record(created_at="yesterday"))

    def test_parse_timestamp_utc(self):
        self.assertEqual(parse_timestamp("1970-01-01T00:01:00Z"), 60.0)


class EnrichmentTests(unittest.TestCase):
    def test_prompt_numbers_every_post(self):
        prompt = build_prompt([record(text="a"), record(text="b")])
        self.assertIn("### POST 0", prompt)
        self.assertIn("### POST 1", prompt)

    def test_parse_plain_and_fenced_json(self):
        body = '[{"index": 0, "type": "bug", "area": "login", "sentiment": -0.9, "summary": "Login fails"}]'
        self.assertEqual(parse_response(body, 1)[0]["area"], "login")
        fenced = "Here you go:\n```json\n" + body + "\n```"
        self.assertEqual(parse_response(fenced, 1)[0]["type"], "bug")

    def test_bad_items_become_none_not_crash(self):
        body = json.dumps([
            {"index": 0, "type": "bug", "area": "crash", "sentiment": -1, "summary": "Crash"},
            {"index": 1, "type": "nonsense", "area": "x", "sentiment": 0, "summary": "?"},
        ])
        labels = parse_response(body, 3)
        self.assertEqual(labels[0]["area"], "crash")
        self.assertIsNone(labels[1])
        self.assertIsNone(labels[2])

    def test_non_json_raises(self):
        with self.assertRaises(InvalidLLMResponse):
            parse_response("sorry, I can't help", 1)

    def test_label_normalisation(self):
        label = validate_label({"type": "Feature", "area": "login",
                                "sentiment": 5, "summary": "  Add   SSO "})
        self.assertEqual(label, {"type": "feature", "area": "other",
                                 "sentiment": 1.0, "summary": "Add SSO"})

    def test_cache_key_ignores_case_and_spacing(self):
        self.assertEqual(cache_key("Login  BROKEN"), cache_key("login broken"))

    def test_keyword_label_examples(self):
        self.assertEqual(keyword_label("Can't log in after update")["area"], "login")
        self.assertEqual(keyword_label("XSS vulnerability in search")["type"], "security")
        self.assertEqual(keyword_label("Please add dark mode")["type"], "feature")


class FlakyClient:
    name = "flaky"

    def __init__(self, failures):
        self.failures = failures
        self.calls = 0

    def label_batch(self, prompt):
        self.calls += 1
        if self.calls <= self.failures:
            raise TransientLLMError("429")
        return KeywordClient().label_batch(prompt)


class LLMClientTests(unittest.TestCase):
    def test_retries_then_succeeds(self):
        client, waits = FlakyClient(failures=2), []
        call_with_retries(client, build_prompt([record()]), sleep=waits.append)
        self.assertEqual(client.calls, 3)
        self.assertEqual(waits, [2.0, 4.0])

    def test_gives_up_after_attempts(self):
        with self.assertRaises(TransientLLMError):
            call_with_retries(FlakyClient(failures=10), "x", attempts=3, sleep=lambda s: None)

    def test_enrich_batch_uses_cache(self):
        client, cache = FlakyClient(failures=0), LRUCache()
        rows, failures = enrich_batch([record("1"), record("2")], client, cache)
        self.assertEqual((len(rows), failures, client.calls), (2, [], 1))
        rows, _ = enrich_batch([record("3")], client, cache)  # same text -> cache hit
        self.assertEqual((len(rows), client.calls), (1, 1))
        self.assertEqual(rows[0]["event_id"], "3")

    def test_llm_outage_goes_to_dead_letter(self):
        rows, failures = enrich_batch([record()], FlakyClient(failures=99), LRUCache(),
                                      sleep=lambda s: None)
        self.assertEqual(rows, [])
        self.assertEqual(len(failures), 1)


class AlertTests(unittest.TestCase):
    config = AlertConfig()

    def test_each_event_in_three_sliding_windows(self):
        starts = sliding_window_starts(3600 + 120, 900, 300)  # 01:02
        self.assertEqual(starts, [3000, 3300, 3600])          # 00:50, 00:55, 01:00

    def test_spread_out_reports_add_up(self):
        """5 reports in 3:00-3:05 + 5 in 3:05-3:10 = 10 in one sliding window."""
        ts = [10_800 + 30 * i for i in range(10)] + [11_100 + 30 * i for i in range(10)]
        ts = ts[:5] + ts[10:15]
        counts = {}
        for t in ts:
            for start in sliding_window_starts(t, 900, 300):
                counts[start] = counts.get(start, 0) + 1
        self.assertEqual(max(counts.values()), 10)

    def test_spike_fires_then_updates_then_rearms(self):
        state = new_state(self.config)
        for i in range(5):                                       # learn normal ~2
            state, d = evaluate_window(state, self.config, "r", "login", 1000 + i * 300, 2)
            self.assertEqual(d.status, "none")
        state, first = evaluate_window(state, self.config, "r", "login", 3000, 12)
        self.assertEqual((first.status, first.rule), ("new", "spike"))
        state, again = evaluate_window(state, self.config, "r", "login", 3300, 15)
        self.assertEqual((again.status, again.alert_id), ("update", first.alert_id))
        state, later = evaluate_window(state, self.config, "r", "login", 3000 + 1801, 14)
        self.assertEqual(later.status, "new")

    def test_spike_needs_minimum_reports(self):
        state = new_state(self.config)
        state, d = evaluate_window(state, self.config, "r", "ui", 1000, 9)  # 9x baseline 1
        self.assertEqual(d.status, "none")

    def test_spikes_do_not_raise_baseline(self):
        state = new_state(self.config)
        state, _ = evaluate_window(state, self.config, "r", "login", 1000, 2)
        state, _ = evaluate_window(state, self.config, "r", "login", 1300, 30)
        self.assertEqual(state.baseline, 2.0)

    def test_security_post_alerts_once(self):
        state = new_state(self.config)
        row = {"type": "security", "summary": "token leak"}
        state, first = evaluate_severity(state, self.config, "r", row, 100)
        state, second = evaluate_severity(state, self.config, "r", row, 200)
        self.assertEqual((first.status, second.status), ("new", "update"))
        _, none = evaluate_severity(state, self.config, "r", {"type": "bug"}, 300)
        self.assertEqual(none.status, "none")


class LocalRunTests(unittest.TestCase):
    def test_demo_data_fires_expected_alerts(self):
        from pipeline.demo_data import generate
        from pipeline.local_run import run

        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "events.jsonl")
            with open(path, "w", encoding="utf-8") as f:
                for event in generate():
                    f.write(json.dumps(event) + "\n")
            outputs = run(path, os.path.join(tmp, "out"), KeywordClient())

        new_alerts = [a for a in outputs["alerts"] if a["status"] == "new"]
        self.assertEqual(
            sorted((a["rule"], a["repo_name"], a["area"]) for a in new_alerts),
            [("severity", "acme/api", "security"), ("spike", "acme/webapp", "login")],
        )
        self.assertEqual(len(outputs["dead_letter"]), 1)   # the broken record
        ids = [r["event_id"] for r in outputs["enriched_events"]]
        self.assertEqual(len(ids), len(set(ids)))           # duplicate removed


if __name__ == "__main__":
    unittest.main()
