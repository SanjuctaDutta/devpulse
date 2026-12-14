"""Run the whole DevPulse pipeline on a local file — no cloud account needed.

It applies the same logic as the Beam pipeline (validate -> dedupe -> LLM
enrichment -> 15-min sliding windows -> spike/severity alerts with cooldown) to a
JSON Lines file, and writes the four output tables as JSON Lines files.

Examples (from the repository root):
  # demo data with a planted "broken release", offline keyword model
  python -m pipeline.demo_data --out demo_events.jsonl
  python -m pipeline.local_run demo_events.jsonl

  # real events captured by Stage 1, labelled by Gemini
  set GEMINI_API_KEY first, then:
  python -m pipeline.local_run events.jsonl --llm gemini
"""

import argparse
import json
import os
from collections import defaultdict

from core.alerts import (
    AlertConfig,
    alert_row,
    evaluate_severity,
    evaluate_window,
    new_state,
    sliding_window_starts,
)
from core.enrichment import cache_key  # noqa: F401  (re-exported for notebooks)
from core.llm_client import GeminiClient, KeywordClient, LRUCache, enrich_batch
from core.schema import (
    InvalidRecord,
    dead_letter_row,
    parse_timestamp,
    to_iso,
    validate_record,
)

BATCH_SIZE = 15


def read_records(path):
    """Yield (raw_line, parsed_or_None, error_or_None) for each line."""
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                yield line, json.loads(line), None
            except json.JSONDecodeError as err:
                yield line, None, f"invalid JSON: {err}"


def run(input_path, out_dir, client, config=AlertConfig()):
    os.makedirs(out_dir, exist_ok=True)
    dead_letter, valid, seen = [], [], set()

    # 1. Parse + validate, 2. dedupe on event_id
    for raw, record, error in read_records(input_path):
        if error:
            dead_letter.append(dead_letter_row("parse", error, raw))
            continue
        try:
            validate_record(record)
        except InvalidRecord as err:
            dead_letter.append(dead_letter_row("validate", err, raw))
            continue
        if record["event_id"] in seen:
            continue
        seen.add(record["event_id"])
        valid.append(record)

    # 3. LLM enrichment in batches, with cache
    cache, enriched = LRUCache(), []
    for i in range(0, len(valid), BATCH_SIZE):
        rows, failures = enrich_batch(valid[i:i + BATCH_SIZE], client, cache)
        enriched.extend(rows)
        dead_letter.extend(
            dead_letter_row("llm", msg, json.dumps(rec)) for rec, msg in failures
        )

    # 4. Sliding-window counts of bugs per (repo, area)
    counts = defaultdict(int)
    summaries = defaultdict(list)
    for row in enriched:
        if row["type"] != "bug":
            continue
        ts = parse_timestamp(row["created_at"])
        for start in sliding_window_starts(ts, config.window_size_s, config.window_period_s):
            key = (row["repo_name"], row["area"], start)
            counts[key] += 1
            summaries[key].append(row["summary"])

    # 5. Spike rule, in time order per key (as the stream would see them)
    states, alerts, aggregates = {}, [], []
    for (repo, area, start) in sorted(counts, key=lambda k: (k[2], k[0], k[1])):
        end = start + config.window_size_s
        count = counts[(repo, area, start)]
        state = states.setdefault((repo, area), new_state(config))
        state, decision = evaluate_window(state, config, repo, area, end, count)
        aggregates.append({
            "window_start": to_iso(start), "window_end": to_iso(end), "repo_name": repo,
            "area": area, "bug_count": count, "baseline": round(decision.baseline, 2),
        })
        if decision.status != "none":
            alerts.append(alert_row(decision, repo, area, start, end,
                                    summaries[(repo, area, start)]))

    # Severity rule, post by post
    for row in sorted(enriched, key=lambda r: r["created_at"]):
        ts = parse_timestamp(row["created_at"])
        key = (row["repo_name"], "security")
        state = states.setdefault(key, new_state(config))
        state, decision = evaluate_severity(state, config, row["repo_name"], row, ts)
        if decision.status != "none":
            alerts.append(alert_row(decision, row["repo_name"], "security", ts, ts,
                                    [row["summary"]]))

    outputs = {
        "enriched_events": enriched,
        "window_aggregates": aggregates,
        "alerts": alerts,
        "dead_letter": dead_letter,
    }
    for name, rows in outputs.items():
        with open(os.path.join(out_dir, f"{name}.jsonl"), "w", encoding="utf-8") as f:
            for row in rows:
                f.write(json.dumps(row, ensure_ascii=False) + "\n")
    return outputs


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("input", help="JSON Lines file of Stage 1 records")
    parser.add_argument("--out", default="local_output", help="output folder")
    parser.add_argument("--llm", choices=["keyword", "gemini"], default="keyword")
    args = parser.parse_args()

    client = GeminiClient() if args.llm == "gemini" else KeywordClient()
    outputs = run(args.input, args.out, client)

    print(f"enriched posts : {len(outputs['enriched_events'])}")
    print(f"windows counted: {len(outputs['window_aggregates'])}")
    print(f"dead-lettered  : {len(outputs['dead_letter'])}")
    print(f"alert rows     : {len(outputs['alerts'])}\n")
    for alert in outputs["alerts"]:
        flag = "NEW   " if alert["status"] == "new" else "update"
        print(f"[{flag}] {alert['rule']:<8} {alert['repo_name']} / {alert['area']}: "
              f"{alert['report_count']} reports (normal ~{alert['baseline']})")
        if alert["status"] == "new" and alert["top_summaries"]:
            print(f"         e.g. \"{alert['top_summaries'][0]}\"")
    print(f"\nTables written to {os.path.join(args.out, '')}")


if __name__ == "__main__":
    main()
