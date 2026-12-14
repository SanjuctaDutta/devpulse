"""DevPulse streaming pipeline (Stages 3–5) for Apache Beam / Google Cloud Dataflow.

  Pub/Sub raw-events
    -> parse + validate          (bad input -> dead_letter)
    -> dedupe on event_id        (safe against redelivery and poller restarts)
    -> raw_events                (BigQuery)
    -> batch -> LLM enrichment   (failures -> dead_letter)
    -> enriched_events           (BigQuery)
    -> bugs: 15-min sliding windows every 5 min, count per (repo, area)
    -> spike detector (stateful) -> window_aggregates + alerts
    -> security posts -> severity detector (stateful) -> alerts
    -> new alerts -> Pub/Sub alerts topic -> email / Slack

Run on Dataflow (see the Makefile for the full command):
  python -m pipeline.streaming_pipeline \
    --runner DataflowRunner --project $PROJECT --region $REGION \
    --temp_location gs://$BUCKET/tmp --setup_file ./setup.py --streaming \
    --input_subscription projects/$PROJECT/subscriptions/raw-events-dataflow \
    --dataset devpulse --alerts_topic projects/$PROJECT/topics/alerts --llm gemini
"""

import json
import logging

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms import trigger
from apache_beam.transforms.deduplicate import DeduplicatePerKey
from apache_beam.transforms.window import GlobalWindows, SlidingWindows
from apache_beam.utils.timestamp import Duration

from core.alerts import AlertConfig
from pipeline.transforms import (
    ALERTS,
    DEAD_LETTER,
    AttachWindow,
    CountWithSamples,
    EnrichWithLLM,
    ParseAndValidate,
    SeverityDetector,
    SpikeDetector,
    to_raw_row,
)


class DevPulseOptions(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument("--input_subscription", required=True)
        parser.add_argument("--dataset", default="devpulse")
        parser.add_argument("--alerts_topic", required=True)
        parser.add_argument("--llm", choices=["gemini", "keyword"], default="keyword")
        parser.add_argument("--gemini_model", default="gemini-2.0-flash")
        parser.add_argument("--gemini_secret", default="gemini-api-key")
        parser.add_argument("--batch_size", type=int, default=15)
        parser.add_argument("--allowed_lateness_s", type=int, default=600)


def bq_sink(project, dataset, table):
    """Append to a table that Terraform already created."""
    return beam.io.WriteToBigQuery(
        f"{project}:{dataset}.{table}",
        create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
        write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
    )


def build(pipeline, opts, project, config=AlertConfig()):
    # --- Stage 3: read, validate, dedupe, store raw --------------------------- #
    parsed = (
        pipeline
        | "Read Pub/Sub" >> beam.io.ReadFromPubSub(
            subscription=opts.input_subscription, timestamp_attribute="event_ts")
        | "Parse + validate" >> beam.ParDo(ParseAndValidate()).with_outputs(
            DEAD_LETTER, main="valid")
    )
    unique = (
        parsed.valid
        | "Key by event_id" >> beam.Map(lambda r: (r["event_id"], r))
        | "Dedupe 1h" >> DeduplicatePerKey(processing_time_duration=Duration(seconds=3600))
        | "Drop key" >> beam.Values()
    )
    _ = (unique
         | "To raw row" >> beam.Map(to_raw_row)
         | "Write raw_events" >> bq_sink(project, opts.dataset, "raw_events"))

    # --- Stage 4: LLM enrichment in batches ---------------------------------- #
    enriched = (
        unique
        | "Shard" >> beam.Map(lambda r: (hash(r["event_id"]) % 8, r))
        | "Batch" >> beam.GroupIntoBatches(opts.batch_size, max_buffering_duration_secs=30)
        | "Enrich" >> beam.ParDo(EnrichWithLLM(
            opts.llm, opts.gemini_model, project, opts.gemini_secret)).with_outputs(
                DEAD_LETTER, main="rows")
    )
    _ = enriched.rows | "Write enriched_events" >> bq_sink(project, opts.dataset,
                                                            "enriched_events")

    # --- Stage 5: sliding windows + spike detection --------------------------- #
    detected = (
        enriched.rows
        | "Bugs only" >> beam.Filter(lambda r: r["type"] == "bug")
        | "Key repo+area" >> beam.Map(lambda r: ((r["repo_name"], r["area"]), r["summary"]))
        | "Sliding 15m/5m" >> beam.WindowInto(
            SlidingWindows(size=config.window_size_s, period=config.window_period_s),
            trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)),
            accumulation_mode=trigger.AccumulationMode.ACCUMULATING,
            allowed_lateness=Duration(seconds=opts.allowed_lateness_s))
        | "Count + samples" >> beam.CombinePerKey(CountWithSamples())
        | "Attach window" >> beam.ParDo(AttachWindow())
        | "Back to global" >> beam.WindowInto(GlobalWindows())
        | "Spike detector" >> beam.ParDo(SpikeDetector(config)).with_outputs(
            ALERTS, main="aggregates")
    )
    _ = detected.aggregates | "Write window_aggregates" >> bq_sink(
        project, opts.dataset, "window_aggregates")

    severity_alerts = (
        enriched.rows
        | "Security only" >> beam.Filter(lambda r: r["type"] == "security")
        | "Key by repo" >> beam.Map(lambda r: (r["repo_name"], r))
        | "Severity detector" >> beam.ParDo(SeverityDetector(config))
    )

    alerts = (detected[ALERTS], severity_alerts) | "All alerts" >> beam.Flatten()
    _ = alerts | "Write alerts" >> bq_sink(project, opts.dataset, "alerts")
    _ = (alerts
         | "New alerts only" >> beam.Filter(lambda a: a["status"] == "new")
         | "To JSON" >> beam.Map(lambda a: json.dumps(a).encode("utf-8"))
         | "Notify" >> beam.io.WriteToPubSub(opts.alerts_topic))

    # --- Dead letters from every stage --------------------------------------- #
    _ = ((parsed[DEAD_LETTER], enriched[DEAD_LETTER])
         | "All dead letters" >> beam.Flatten()
         | "Write dead_letter" >> bq_sink(project, opts.dataset, "dead_letter"))


def run(argv=None):
    options = PipelineOptions(argv, save_main_session=True)
    options.view_as(StandardOptions).streaming = True
    opts = options.view_as(DevPulseOptions)
    project = options.get_all_options()["project"]
    with beam.Pipeline(options=options) as pipeline:
        build(pipeline, opts, project)


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
