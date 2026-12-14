# DevPulse

**Real-time detection of broken releases in open-source projects.**
DevPulse reads new GitHub issues and comments as they are posted, uses an LLM to tag each one (type, product area, sentiment, summary), and raises an alert within minutes when a project suddenly gets a wave of bug reports — for example, right after a bad release.

> Built on Google Cloud: Pub/Sub, Dataflow (Apache Beam, streaming), BigQuery, Airflow, Looker Studio, Terraform.

---

## The problem

Popular projects receive hundreds of issues and comments a day. GitHub can label single issues inside one repository, but it does not watch many projects at once or notice trends over time. When a release breaks something (login, installation, performance), maintainers often find out hours later.

DevPulse notices that **login bugs in a project jumped from 1 to 12 in 15 minutes after v5.2** and tells the team what broke. The same pipeline works for app-store reviews or customer-support tickets.

## How it works

```
GitHub Events API
      │  (Python poller, every ~60 s)
      ▼
Pub/Sub topic: raw-events
      │
      ▼
Dataflow (Apache Beam, streaming)
  1. Parse + validate  →  bad records to dead-letter table
  2. Dedupe on event_id
  3. LLM enrichment    →  {type, area, sentiment, summary}
  4. 15-min sliding windows, every 5 min, per repo + area
  5. Alert rules       →  spike / severity, 30-min cooldown
      │
      ▼
BigQuery: raw_events · enriched_events · window_aggregates · alerts
      │
      ├──► Looker Studio dashboard
      ├──► Pub/Sub alerts → email / Slack
      └──◄ Airflow (daily quality checks, baselines, backfills)
```

### Alert rules

| Rule | Fires when |
| --- | --- |
| **Spike** | Bug reports for a repo + area in the last 15 min are ≥ 3× normal **and** ≥ 10 |
| **Severity** | A single post is tagged `security` |

Overlapping windows count the same reports more than once, so after an alert fires, a 30-minute cooldown updates the existing incident instead of sending new alarms.

## Project status

| Stage | Scope | Status |
| --- | --- | --- |
| 1 | Ingestion: poll GitHub events, keep text events, save locally | ✅ Done |
| 2 | Publish events to Pub/Sub | ⏳ Next |
| 3 | Beam streaming pipeline: validate, dedupe, write to BigQuery | ⬜ |
| 4 | LLM enrichment with batching, caching and schema validation | ⬜ |
| 5 | Sliding windows, alert rules, dashboard | ⬜ |
| 6 | Airflow checks, Terraform, CI/CD, monitoring | ⬜ |

## Run Stage 1 locally

Requires Python 3.9+ — no extra packages.

```bash
git clone https://github.com/SanjuctaDutta/devpulse.git
cd devpulse
python -m ingestion.github_poller
```

Live events print to the terminal and are saved to `events.jsonl`. Stop with `Ctrl + C`.

**Optional:** set a GitHub token to raise the rate limit from 60 to 5,000 requests per hour (no special scopes needed):

```bash
# macOS / Linux
export GITHUB_TOKEN=your_token
# Windows PowerShell
$env:GITHUB_TOKEN="your_token"
```

Run the tests:

```bash
python -m unittest -v
```

## Repository layout

```
devpulse/
  ingestion/      # GitHub poller (→ Pub/Sub from Stage 2)
  pipeline/       # Apache Beam streaming pipeline (Stage 3+)
  airflow/dags/   # quality checks, baselines, backfills (Stage 6)
  sql/views/      # dashboard views (Stage 5)
  terraform/      # all GCP resources (Stage 6)
  tests/
  docs/
```

## Author

**Sanjucta Dutta** — Data Engineer (GCP, Apache Beam, Airflow, GenAI)
[LinkedIn](https://www.linkedin.com/in/sanjucta-dutta-8ab3b4241)
