# Stage 1 — Ingestion, explained

**Goal:** collect live GitHub activity that contains human-written text, in a clean, consistent shape that later stages can rely on.

## What the poller does

1. **Asks GitHub what just happened.** It calls the public Events API (`/events`), which returns the latest public activity across all of GitHub.
2. **Keeps only text events.** Issues, issue comments and pull requests (`TEXT_EVENTS`). Stars, forks and pushes carry no text for the LLM to read.
3. **Cleans each event into a small record** (`to_record`): `event_id`, `event_type`, `action`, `repo_name`, `actor_login`, `created_at`, `text`. Long text is capped at 2,000 characters to control LLM cost later.
4. **Skips events it has already seen** (`seen_ids`). GitHub returns overlapping pages, so the same event can appear twice. This is the first, simplest form of *deduplication*.
5. **Saves to `events.jsonl`**, one JSON object per line. In Stage 2 these records go to Pub/Sub instead; the file stays useful as test data.
6. **Waits politely.** It respects GitHub's `X-Poll-Interval` header and sends an `ETag`, so "nothing new" answers (HTTP 304) don't use up the rate limit.

## Design choices you can explain in an interview

| Choice | Why |
| --- | --- |
| Filter to text events at the source | Cuts volume and cost before anything reaches the cloud |
| Stable record schema from day one | Every later stage (Beam, BigQuery) depends on the same fields |
| `event_id` kept on every record | It is the dedupe key all the way to BigQuery, which makes replays safe |
| ETag + poll interval | Being a good API citizen; avoids rate-limit bans |
| JSON Lines output | Easy to stream, append and replay; one bad line doesn't break the file |

## What's next (Stage 2)

Replace "append to a file" with "publish to a Pub/Sub topic", so the poller becomes a real streaming source and the Beam pipeline can read from it.
