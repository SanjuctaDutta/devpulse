"""
DevPulse - Stage 1: fetch live GitHub events and save them locally.

What this script does, step by step:
  1. Asks GitHub "what just happened?" (the public Events API).
  2. Keeps only events that contain text (issues, pull requests, comments),
     because those are the ones an AI can read and tag later.
  3. Prints a short, readable line for each one.
  4. Saves every event to a file (events.jsonl), one event per line.
  5. Waits about 60 seconds and repeats, skipping events it has already seen.

How to run (from the repository root):
  python -m ingestion.github_poller

Optional (recommended): use a GitHub token so you get more requests per hour.
  Windows (PowerShell):  $env:GITHUB_TOKEN="your_token_here"
  Then run the script again in the same window.
  Create a token at: GitHub -> Settings -> Developer settings ->
  Personal access tokens -> Fine-grained tokens (no special permissions needed).

Stop it any time with Ctrl + C.
"""

import json
import os
import time
import urllib.error
import urllib.request

API_URL = "https://api.github.com/events?per_page=100"
OUTPUT_FILE = "events.jsonl"

# Only these event types carry human-written text worth enriching later.
TEXT_EVENTS = {"IssuesEvent", "IssueCommentEvent", "PullRequestEvent"}


def fetch_events(etag):
    """Call the GitHub Events API once.

    Returns (events, new_etag, wait_seconds).
    The ETag lets GitHub answer "nothing new" (status 304) without
    counting against your rate limit.
    """
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "devpulse",
    }
    token = os.environ.get("GITHUB_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if etag:
        headers["If-None-Match"] = etag

    request = urllib.request.Request(API_URL, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            events = json.loads(response.read().decode("utf-8"))
            new_etag = response.headers.get("ETag", etag)
            wait = int(response.headers.get("X-Poll-Interval", 60))
            return events, new_etag, wait
    except urllib.error.HTTPError as err:
        if err.code == 304:  # nothing new since last time
            return [], etag, int(err.headers.get("X-Poll-Interval", 60))
        if err.code in (403, 429):  # rate limited
            print("Rate limited by GitHub. Waiting 5 minutes. "
                  "(Setting GITHUB_TOKEN helps a lot.)")
            return [], etag, 300
        raise


def extract_text(event):
    """Pull the human-written title/body out of an event, if any."""
    payload = event.get("payload", {})
    event_type = event["type"]
    if event_type == "IssuesEvent":
        issue = payload.get("issue", {})
        return f"{issue.get('title', '')} {issue.get('body') or ''}"
    if event_type == "IssueCommentEvent":
        return (payload.get("comment", {}).get("body") or "")
    if event_type == "PullRequestEvent":
        pr = payload.get("pull_request", {})
        return f"{pr.get('title', '')} {pr.get('body') or ''}"
    return ""


def to_record(event):
    """Turn a raw GitHub event into the small, clean shape we store."""
    text = " ".join(extract_text(event).split())  # collapse whitespace
    return {
        "event_id": event["id"],
        "event_type": event["type"],
        "action": event.get("payload", {}).get("action"),
        "repo_name": event["repo"]["name"],
        "actor_login": event["actor"]["login"],
        "created_at": event["created_at"],
        "text": text[:2000],  # cap long bodies; the AI step will thank you
    }


def main():
    seen_ids = set()
    etag = None
    total_saved = 0
    print("Listening for GitHub events... (Ctrl + C to stop)\n")

    while True:
        events, etag, wait = fetch_events(etag)
        new_records = []
        for event in events:
            if event["id"] in seen_ids or event["type"] not in TEXT_EVENTS:
                continue
            seen_ids.add(event["id"])
            record = to_record(event)
            if record["text"]:
                new_records.append(record)

        # Print a readable line for each new event.
        for r in new_records:
            preview = r["text"][:90] + ("..." if len(r["text"]) > 90 else "")
            print(f"[{r['created_at']}] {r['event_type']:<18} "
                  f"{r['repo_name']:<35.35} {preview}")

        # Save them to a file, one JSON object per line.
        if new_records:
            with open(OUTPUT_FILE, "a", encoding="utf-8") as f:
                for r in new_records:
                    f.write(json.dumps(r, ensure_ascii=False) + "\n")
            total_saved += len(new_records)

        print(f"\n-- {len(new_records)} new text events this round, "
              f"{total_saved} saved in total. Next check in {wait} s --\n")
        time.sleep(wait)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print(f"\nStopped. Your events are in {OUTPUT_FILE}.")
