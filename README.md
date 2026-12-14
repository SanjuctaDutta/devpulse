# DevPulse

**Real-time detection of broken releases in open-source projects.**
DevPulse reads new GitHub issues and comments as they are posted, uses an LLM to tag each one (type, product area, sentiment, summary), and raises an alert within minutes when a project suddenly gets a wave of bug reports — for example, right after a bad release.

> Built on Google Cloud: Pub/Sub · Dataflow (Apache Beam, streaming) · BigQuery · Gemini · Cloud Run · Airflow · Terraform

---

## The problem

Popular projects receive hundreds of issues and comments a day. GitHub can label single issues inside one repository, but it does not watch many projects at once or notice trends over time. When a release breaks something (login, installation, performance), maintainers often find out hours later.

DevPulse notices that **login bugs in a project jumped from ~2 to 12 in 15 minutes after v5.2** and tells the team what broke. The same pipeline works for app-store reviews or customer-support tickets.

## Architecture

```
Cloud Scheduler (every 10 min)
      │
Cloud Run job: GitHub poller ──► Pub/Sub topic: raw-events
                                        │
                         Dataflow (Apache Beam, streaming)
                           1. Parse + validate ──────────► dead_letter
                           2. Dedupe on event_id
                           3. ─────────────────────────────► raw_events
                           4. Batch → Gemini enrichment ───► enriched_events
                              {type, area, sentiment, summary}
                           5. Bugs → 15-min sliding windows, every 5 min
                           6. Spike detector (stateful) ───► window_aggregates
                           7. Severity detector (stateful)
                                        │
                                        ├──► alerts (BigQuery)
                                        └──► Pub/Sub alerts ──► Cloud Run function ──► Slack / logs

BigQuery views ──► Looker Studio dashboard
Airflow (daily) ──► freshness, dead-letter and LLM-quality checks + daily report
Terraform ──► every resource above · Cloud Monitoring ──► backlog and lag alerts
```

### Alert rules

| Rule | Fires when |
| --- | --- |
| **Spike** | Bug reports for a repo + area in the last 15 min are ≥ 3× normal **and** ≥ 10 |
| **Severity** | A single post is tagged `security` |

"Normal" is a moving average learned per repo and area while the stream runs (spike windows are excluded, so an incident doesn't become the new normal). After an alert fires, a **30-minute cooldown** updates the same incident instead of raising new alarms — important because overlapping sliding windows see the same reports up to three times.

## Try it in 30 seconds (no cloud account)

Requires Python 3.9+ — no extra packages.

```bash
git clone https://github.com/SanjuctaDutta/devpulse.git
cd devpulse
python -m pipeline.demo_data --out demo_events.jsonl   # 2 hours of traffic with a planted broken release
python -m pipeline.local_run demo_events.jsonl          # same logic as the cloud pipeline
```

Expected output (abridged):

```
[NEW   ] spike    acme/webapp / login: 10 reports (normal ~2.0)
         e.g. "Cannot login anymore, auth token error"
[update] spike    acme/webapp / login: 15 reports (normal ~2.0)
...
[NEW   ] severity acme/api / security: 1 reports (normal ~1.0)
```

The four output tables are written to `local_output/` as JSON Lines. Use real GitHub data with `python -m ingestion.github_poller` (Stage 1), then run `local_run` on the `events.jsonl` it creates. Add `--llm gemini` (with `GEMINI_API_KEY` set) to label posts with Gemini instead of the offline keyword model.

Run the tests: `python -m unittest -v`

## Deploy on Google Cloud

```bash
export PROJECT=your-gcp-project-id
make secrets        # GitHub token + Gemini key → Secret Manager
make build-poller   # poller container → Artifact Registry
make infra          # Terraform: Pub/Sub, BigQuery, Cloud Run, Scheduler, IAM, monitoring
make views          # BigQuery views for the dashboard
make pipeline       # start the Dataflow streaming job
make notifier       # alert forwarder (set SLACK_WEBHOOK_URL to post to Slack)
make replay-demo    # optional: push the demo incident through the cloud pipeline
make stop           # drain Dataflow + pause polling (keeps data, stops cost)
make teardown       # delete everything
```

## Project stages

| Stage | What it adds | Main files |
| --- | --- | --- |
| 1 | Poll GitHub, keep text events, clean records | `ingestion/github_poller.py` |
| 2 | Publish to Pub/Sub; Cloud Run job + replay mode | `ingestion/pubsub_publisher.py`, `ingestion/Dockerfile` |
| 3 | Beam: validate, dead-letter, dedupe, BigQuery | `core/schema.py`, `pipeline/streaming_pipeline.py` |
| 4 | LLM enrichment: batching, cache, retries, validation | `core/enrichment.py`, `core/llm_client.py` |
| 5 | Sliding windows, spike + severity rules, cooldown, views | `core/alerts.py`, `pipeline/transforms.py`, `sql/views/` |
| 6 | Airflow checks, Terraform, monitoring, notifier, CI | `airflow/`, `terraform/`, `functions/`, `.github/` |

## Repository layout

```
core/          pure-Python logic (schema, enrichment, alerts) — fully unit-tested
ingestion/     GitHub poller (Stage 1) and Pub/Sub publisher (Stage 2)
pipeline/      Beam streaming pipeline, local runner, demo data
sql/           BigQuery table schemas and dashboard views
airflow/dags/  daily data-quality checks and report
functions/     alert notifier (Pub/Sub → Slack)
terraform/     all GCP infrastructure
tests/         unit tests (run in GitHub Actions on every push)
```

**Design note:** all business logic lives in `core/` with no Beam or GCP imports. The Beam transforms are thin wrappers, so the behaviour is tested in milliseconds and the local runner and the cloud pipeline make the same decisions.

## Author

**Sanjucta Dutta** — Data Engineer (GCP, Apache Beam, Airflow, GenAI)
[LinkedIn](https://www.linkedin.com/in/sanjucta-dutta-8ab3b4241)
