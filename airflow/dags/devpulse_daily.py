"""DevPulse daily checks (Stage 6), for Cloud Composer or self-hosted Airflow.

Runs once a day and fails loudly if the data looks wrong:
  1. freshness   — new events arrived in the last 2 hours
  2. dead_letter — under 5% of yesterday's input failed
  3. llm_quality — under 2% of yesterday's enriched rows have an empty summary
Then writes one row of daily stats (volume, alerts, estimated LLM cost) to
`devpulse.daily_report`, which the dashboard can show.

Set the Airflow Variable `devpulse_project` to your GCP project id.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCheckOperator,
    BigQueryInsertJobOperator,
)

PROJECT = Variable.get("devpulse_project", default_var="your-gcp-project-id")
DS = f"`{PROJECT}.devpulse"
YESTERDAY = "DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)"

# Rough cost model: ~150 input + ~40 output tokens per post, flash-tier prices
# per million tokens. Update these to the current Gemini pricing page.
INPUT_USD_PER_M, OUTPUT_USD_PER_M = 0.10, 0.40

default_args = {
    "owner": "devpulse",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}

with DAG(
    dag_id="devpulse_daily",
    description="Data quality checks and daily report for DevPulse",
    schedule="30 0 * * *",            # 00:30 UTC = 06:00 IST
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args=default_args,
    tags=["devpulse"],
) as dag:

    freshness = BigQueryCheckOperator(
        task_id="freshness",
        use_legacy_sql=False,
        sql=f"""
            SELECT MAX(ingested_at) >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 HOUR)
            FROM {DS}.raw_events`
            WHERE DATE(created_at) >= {YESTERDAY}
        """,
    )

    dead_letter_rate = BigQueryCheckOperator(
        task_id="dead_letter_rate",
        use_legacy_sql=False,
        sql=f"""
            SELECT SAFE_DIVIDE(
                     (SELECT COUNT(*) FROM {DS}.dead_letter` WHERE DATE(failed_at) = {YESTERDAY}),
                     (SELECT COUNT(*) FROM {DS}.raw_events` WHERE DATE(created_at) = {YESTERDAY})
                   ) < 0.05
        """,
    )

    llm_quality = BigQueryCheckOperator(
        task_id="llm_quality",
        use_legacy_sql=False,
        sql=f"""
            SELECT COUNTIF(summary IS NULL OR summary = '') / GREATEST(COUNT(*), 1) < 0.02
            FROM {DS}.enriched_events`
            WHERE DATE(created_at) = {YESTERDAY}
        """,
    )

    daily_report = BigQueryInsertJobOperator(
        task_id="daily_report",
        configuration={"query": {"useLegacySql": False, "query": f"""
            CREATE TABLE IF NOT EXISTS {DS}.daily_report` (
              day DATE, raw_events INT64, enriched_events INT64, dead_letters INT64,
              bug_reports INT64, new_alerts INT64, est_llm_cost_usd FLOAT64);
            DELETE FROM {DS}.daily_report` WHERE day = {YESTERDAY};
            INSERT INTO {DS}.daily_report`
            SELECT
              {YESTERDAY},
              (SELECT COUNT(*) FROM {DS}.raw_events` WHERE DATE(created_at) = {YESTERDAY}),
              e.n, (SELECT COUNT(*) FROM {DS}.dead_letter` WHERE DATE(failed_at) = {YESTERDAY}),
              e.bugs,
              (SELECT COUNT(*) FROM {DS}.alerts`
                 WHERE status = 'new' AND DATE(window_end) = {YESTERDAY}),
              ROUND(e.n * (150 * {INPUT_USD_PER_M} + 40 * {OUTPUT_USD_PER_M}) / 1e6, 4)
            FROM (SELECT COUNT(*) AS n, COUNTIF(type = 'bug') AS bugs
                  FROM {DS}.enriched_events` WHERE DATE(created_at) = {YESTERDAY}) AS e;
        """}},
    )

    [freshness, dead_letter_rate, llm_quality] >> daily_report
