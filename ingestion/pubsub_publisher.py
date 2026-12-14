"""
DevPulse - Stage 2: publish GitHub events to Google Cloud Pub/Sub.

Same polling logic as Stage 1, but every clean record is published to a Pub/Sub
topic instead of a local file, so the streaming pipeline (Stage 3) can read it.

Two modes:
  live   — poll GitHub for N minutes, then exit. Cloud Scheduler starts it again
           every 10 minutes as a Cloud Run job (see terraform/). Restarts may send
           an event twice; that's fine — the pipeline dedupes on event_id.
  replay — publish a saved JSON Lines file (demo data, backfills, load tests).

Examples:
  python -m ingestion.pubsub_publisher --project my-proj --topic raw-events --minutes 9
  python -m ingestion.pubsub_publisher --project my-proj --topic raw-events \
      --replay demo_events.jsonl

Requires: pip install google-cloud-pubsub   and   gcloud auth application-default login
"""

import argparse
import json
import time

from ingestion.github_poller import TEXT_EVENTS, fetch_events, to_record


def make_publisher(project, topic):
    from google.cloud import pubsub_v1  # imported here so tests don't need it

    publisher = pubsub_v1.PublisherClient(
        batch_settings=pubsub_v1.types.BatchSettings(max_messages=100, max_latency=1.0)
    )
    return publisher, publisher.topic_path(project, topic)


def publish_records(publisher, topic_path, records):
    """Publish records and wait for all of them. Returns how many were sent."""
    futures = [
        publisher.publish(
            topic_path,
            json.dumps(record, ensure_ascii=False).encode("utf-8"),
            event_id=record["event_id"],           # attribute: lets consumers dedupe
            event_type=record["event_type"],
            event_ts=record["created_at"],         # Beam uses this as event time
        )
        for record in records
    ]
    for future in futures:
        future.result(timeout=60)
    return len(futures)


def run_live(publisher, topic_path, minutes):
    deadline = time.time() + minutes * 60
    seen, etag, total = set(), None, 0
    while time.time() < deadline:
        events, etag, wait = fetch_events(etag)
        batch = []
        for event in events:
            if event["id"] in seen or event["type"] not in TEXT_EVENTS:
                continue
            seen.add(event["id"])
            record = to_record(event)
            if record["text"]:
                batch.append(record)
        total += publish_records(publisher, topic_path, batch)
        print(f"published {len(batch)} (total {total}); next poll in {wait}s", flush=True)
        if time.time() + wait >= deadline:
            break
        time.sleep(wait)
    return total


def run_replay(publisher, topic_path, path, rate_per_second):
    with open(path, encoding="utf-8") as f:
        records = [json.loads(line) for line in f if line.strip()]
    sent = 0
    for i in range(0, len(records), 100):
        sent += publish_records(publisher, topic_path, records[i:i + 100])
        if rate_per_second:
            time.sleep(100 / rate_per_second)
    return sent


def main():
    parser = argparse.ArgumentParser(description="Publish GitHub events to Pub/Sub")
    parser.add_argument("--project", required=True)
    parser.add_argument("--topic", default="raw-events")
    parser.add_argument("--minutes", type=float, default=9,
                        help="live mode: how long to poll before exiting")
    parser.add_argument("--replay", help="publish this JSON Lines file instead of polling")
    parser.add_argument("--rate", type=float, default=0,
                        help="replay mode: max messages per second (0 = as fast as possible)")
    args = parser.parse_args()

    publisher, topic_path = make_publisher(args.project, args.topic)
    if args.replay:
        sent = run_replay(publisher, topic_path, args.replay, args.rate)
    else:
        sent = run_live(publisher, topic_path, args.minutes)
    print(f"done: {sent} messages published to {topic_path}")


if __name__ == "__main__":
    main()
