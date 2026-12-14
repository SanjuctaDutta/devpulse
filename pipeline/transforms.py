"""Apache Beam building blocks for the streaming pipeline.

Each DoFn is a thin wrapper: the real logic lives in core/ and is unit-tested
there. This keeps the Beam code small and the behaviour easy to reason about.
"""

import json
import os
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.coders import PickleCoder
from apache_beam.transforms.userstate import ReadModifyWriteStateSpec

from core.alerts import AlertConfig, alert_row, evaluate_severity, evaluate_window, new_state
from core.llm_client import GeminiClient, KeywordClient, LRUCache, enrich_batch
from core.schema import InvalidRecord, dead_letter_row, parse_timestamp, to_iso, validate_record

DEAD_LETTER = "dead_letter"
ALERTS = "alerts"


def _now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ----------------------------- Stage 3 -------------------------------------- #
class ParseAndValidate(beam.DoFn):
    """bytes from Pub/Sub -> valid record (main output) or dead-letter row."""

    def process(self, message):
        raw = message.decode("utf-8", errors="replace")
        try:
            record = json.loads(raw)
        except json.JSONDecodeError as err:
            yield beam.pvalue.TaggedOutput(DEAD_LETTER, dead_letter_row("parse", err, raw))
            return
        try:
            yield validate_record(record)
        except InvalidRecord as err:
            yield beam.pvalue.TaggedOutput(DEAD_LETTER, dead_letter_row("validate", err, raw))


def to_raw_row(record):
    """Row for the raw_events table."""
    return {
        "event_id": record["event_id"],
        "event_type": record["event_type"],
        "action": record.get("action"),
        "repo_name": record["repo_name"],
        "actor_login": record["actor_login"],
        "created_at": record["created_at"],
        "text": record["text"],
        "ingested_at": _now_iso(),
    }


# ----------------------------- Stage 4 -------------------------------------- #
class EnrichWithLLM(beam.DoFn):
    """A batch of records -> enriched rows (main) or dead-letter rows.

    setup() runs once per worker: it creates the LLM client and a cache that is
    shared by every batch that worker processes.
    """

    def __init__(self, llm, model, project, secret_name):
        self.llm, self.model = llm, model
        self.project, self.secret_name = project, secret_name

    def setup(self):
        if self.llm == "gemini":
            self.client = GeminiClient(model=self.model, api_key=self._api_key())
        else:
            self.client = KeywordClient()
        self.cache = LRUCache()

    def _api_key(self):
        if os.environ.get("GEMINI_API_KEY"):
            return os.environ["GEMINI_API_KEY"]
        from google.cloud import secretmanager
        name = f"projects/{self.project}/secrets/{self.secret_name}/versions/latest"
        response = secretmanager.SecretManagerServiceClient().access_secret_version(name=name)
        return response.payload.data.decode("utf-8")

    def process(self, keyed_batch):
        _, records = keyed_batch
        rows, failures = enrich_batch(list(records), self.client, self.cache)
        for row in rows:
            row["enriched_at"] = _now_iso()
            # Re-stamp each row with its own event time (batching loses it).
            yield beam.window.TimestampedValue(row, parse_timestamp(row["created_at"]))
        for record, message in failures:
            yield beam.pvalue.TaggedOutput(
                DEAD_LETTER, dead_letter_row("llm", message, json.dumps(record)))


# ----------------------------- Stage 5 -------------------------------------- #
class CountWithSamples(beam.CombineFn):
    """Counts bug reports in a window and keeps up to 5 summaries for the alert."""

    def create_accumulator(self):
        return 0, []

    def add_input(self, acc, summary):
        count, samples = acc
        if len(samples) < 5:
            samples = samples + [summary]
        return count + 1, samples

    def merge_accumulators(self, accumulators):
        count, samples = 0, []
        for c, s in accumulators:
            count += c
            samples = (samples + s)[:5]
        return count, samples

    def extract_output(self, acc):
        return acc


class AttachWindow(beam.DoFn):
    """((repo, area), (count, samples)) -> keyed dict that remembers its window."""

    def process(self, element, window=beam.DoFn.WindowParam):
        (repo, area), (count, samples) = element
        yield f"{repo}|{area}", {
            "repo_name": repo, "area": area, "count": count, "samples": samples,
            "window_start": float(window.start), "window_end": float(window.end),
        }


class SpikeDetector(beam.DoFn):
    """Stateful per (repo, area): learns the baseline, applies spike + cooldown.

    Main output: window_aggregates rows. Tagged output: alerts rows.
    """

    STATE = ReadModifyWriteStateSpec("key_state", PickleCoder())

    def __init__(self, config=AlertConfig()):
        self.config = config

    def process(self, element, key_state=beam.DoFn.StateParam(STATE)):
        _, w = element
        state = key_state.read() or new_state(self.config)
        state, decision = evaluate_window(
            state, self.config, w["repo_name"], w["area"], w["window_end"], w["count"])
        key_state.write(state)
        yield {
            "window_start": to_iso(w["window_start"]), "window_end": to_iso(w["window_end"]),
            "repo_name": w["repo_name"], "area": w["area"], "bug_count": w["count"],
            "baseline": round(decision.baseline, 2),
        }
        if decision.status != "none":
            yield beam.pvalue.TaggedOutput(ALERTS, alert_row(
                decision, w["repo_name"], w["area"], w["window_start"], w["window_end"],
                w["samples"]))


class SeverityDetector(beam.DoFn):
    """Stateful per repo: any 'security' post raises an alert (with cooldown)."""

    STATE = ReadModifyWriteStateSpec("key_state", PickleCoder())

    def __init__(self, config=AlertConfig()):
        self.config = config

    def process(self, element, key_state=beam.DoFn.StateParam(STATE)):
        repo, row = element
        ts = parse_timestamp(row["created_at"])
        state = key_state.read() or new_state(self.config)
        state, decision = evaluate_severity(state, self.config, repo, row, ts)
        key_state.write(state)
        if decision.status != "none":
            yield alert_row(decision, repo, "security", ts, ts, [row["summary"]])
