"""Generate demo events with a planted incident, to see alerts fire locally.

Story: over two hours, a few repos get a normal trickle of posts. At 14:00 the
project `acme/webapp` ships v5.2 and login bug reports start pouring in. One
security report also appears in `acme/api`.

  python -m pipeline.demo_data --out demo_events.jsonl
"""

import argparse
import json
import random
from datetime import datetime, timedelta, timezone

NORMAL_POSTS = [
    ("IssuesEvent", "Please add dark mode support to the dashboard"),
    ("IssuesEvent", "How do I configure the proxy settings?"),
    ("IssueCommentEvent", "Thanks, this works great now!"),
    ("PullRequestEvent", "Fix typo in README installation section"),
    ("IssuesEvent", "Page is slow when loading 10k rows"),
    ("IssuesEvent", "Button overlaps the footer on small screens"),
    ("IssueCommentEvent", "Is it possible to export to CSV?"),
]
LOGIN_BUGS = [
    "Can't log in after updating to v5.2",
    "Login broken since v5.2, password rejected",
    "Sign in fails with error 500 on v5.2",
    "OAuth login not working after upgrade",
    "Cannot login anymore, auth token error",
]
SECURITY_POST = "Security: API exposes other users' emails in /v1/profile response"


def generate(seed=7):
    rng = random.Random(seed)
    start = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)
    repos = ["acme/webapp", "acme/api", "octo/cli"]
    events, n = [], 0

    def add(event_type, repo, text, when):
        nonlocal n
        n += 1
        events.append({
            "event_id": f"demo-{n}",
            "event_type": event_type,
            "action": "opened" if event_type == "IssuesEvent" else "created",
            "repo_name": repo,
            "actor_login": f"user{rng.randint(1, 500)}",
            "created_at": when.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "text": text,
        })

    # Normal background traffic: 2 hours, a post every ~4 minutes per repo
    for minute in range(0, 120, 4):
        for repo in repos:
            event_type, text = rng.choice(NORMAL_POSTS)
            add(event_type, repo, text, start + timedelta(minutes=minute + rng.random() * 3))
    # A trickle of ordinary login bugs before the release (the baseline)
    for minute in (5, 35, 70, 95):
        add("IssuesEvent", "acme/webapp", "Login page logo looks blurry on retina, minor bug",
            start + timedelta(minutes=minute))
    # 14:00 release v5.2 -> 30 login bug reports in 25 minutes
    release = start + timedelta(hours=2)
    for i in range(30):
        add("IssuesEvent", "acme/webapp", rng.choice(LOGIN_BUGS),
            release + timedelta(minutes=rng.random() * 25))
    # One security report
    add("IssuesEvent", "acme/api", SECURITY_POST, release + timedelta(minutes=12))
    # A duplicate and a broken record, to show dedupe and the dead-letter table
    events.append(dict(events[0]))
    events.append({"event_id": "broken-1", "event_type": "IssuesEvent"})
    rng.shuffle(events)
    return events


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="demo_events.jsonl")
    args = parser.parse_args()
    events = generate()
    with open(args.out, "w", encoding="utf-8") as f:
        for event in events:
            f.write(json.dumps(event) + "\n")
    print(f"Wrote {len(events)} demo events to {args.out}")


if __name__ == "__main__":
    main()
