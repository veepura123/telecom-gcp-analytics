import json
import logging
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions, StandardOptions
from apache_beam.transforms.window import FixedWindows

from validators import validate_recharge_record
from schemas import STREAMING_RECHARGE_SCHEMA, STREAMING_AGG_SCHEMA


VALID_TAG = "valid"
INVALID_TAG = "invalid"


class ParsePubSubMessage(beam.DoFn):
    """Deserialises a Pub/Sub message payload from JSON bytes."""

    def process(self, message):
        try:
            record = json.loads(message.decode("utf-8"))
            record.setdefault("source", "pubsub")
            yield record
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            logging.warning("Failed to parse message: %s — %s", message, e)


class ValidateAndTag(beam.DoFn):
    def process(self, record: dict):
        is_valid, error_message = validate_recharge_record(record)
        if is_valid:
            yield beam.pvalue.TaggedOutput(VALID_TAG, record)
        else:
            yield beam.pvalue.TaggedOutput(INVALID_TAG, {
                "record": record,
                "error_message": error_message,
                "error_ts": datetime.now(timezone.utc).isoformat(),
            })


class EnrichRecord(beam.DoFn):
    def process(self, record: dict):
        enriched = dict(record)
        enriched["ingestion_ts"] = datetime.now(timezone.utc).isoformat()
        # normalise fields to match batch schema
        enriched["amount"] = float(enriched.get("amount", 0) or 0)
        enriched["status"] = str(enriched.get("status", "")).upper()
        enriched["payment_method"] = str(enriched.get("payment_method", "")).upper()
        yield enriched


class WindowedRechargeAgg(beam.DoFn):
    """Emits per-window recharge aggregates for the streaming_recharge_agg table."""

    def process(self, element, window=beam.DoFn.WindowParam):
        key, records = element
        records = list(records)
        window_start = window.start.to_utc_datetime().isoformat()
        window_end = window.end.to_utc_datetime().isoformat()
        total = len(records)
        successes = sum(1 for r in records if r.get("status") == "SUCCESS")
        revenue = sum(float(r.get("amount", 0) or 0) for r in records if r.get("status") == "SUCCESS")
        yield {
            "window_start": window_start,
            "window_end": window_end,
            "payment_method": key,
            "total_transactions": total,
            "successful_transactions": successes,
            "failed_transactions": total - successes,
            "total_revenue": round(revenue, 2),
            "computed_ts": datetime.now(timezone.utc).isoformat(),
        }


class JobOptions(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument(
            "--input_subscription",
            required=True,
            help="Pub/Sub subscription, e.g. projects/PROJECT/subscriptions/SUB",
        )
        parser.add_argument(
            "--output_table",
            required=True,
            help="BigQuery table for valid records, e.g. project:dataset.table",
        )
        parser.add_argument(
            "--agg_table",
            required=True,
            help="BigQuery table for windowed aggregates, e.g. project:dataset.table",
        )
        parser.add_argument(
            "--dead_letter_topic",
            required=True,
            help="Pub/Sub topic for invalid records, e.g. projects/PROJECT/topics/TOPIC",
        )
        parser.add_argument(
            "--window_seconds",
            type=int,
            default=300,
            help="Fixed window size in seconds (default: 300 = 5 min)",
        )


def run(pipeline_options: PipelineOptions):
    job_opts = pipeline_options.view_as(JobOptions)
    pipeline_options.view_as(SetupOptions).save_main_session = True
    pipeline_options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=pipeline_options) as pipeline:
        messages = (
            pipeline
            | "Read from Pub/Sub" >> beam.io.ReadFromPubSub(
                subscription=job_opts.input_subscription,
            )
        )

        parsed = messages | "Parse JSON" >> beam.ParDo(ParsePubSubMessage())

        validated = parsed | "Validate and tag" >> beam.ParDo(ValidateAndTag()).with_outputs(
            VALID_TAG, INVALID_TAG
        )

        # ── valid path ────────────────────────────────────────────────────────
        enriched = (
            validated[VALID_TAG]
            | "Enrich valid records" >> beam.ParDo(EnrichRecord())
        )

        _ = enriched | "Write to BigQuery" >> beam.io.WriteToBigQuery(
            table=job_opts.output_table,
            schema=STREAMING_RECHARGE_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            # STORAGE_WRITE_API gives exactly-once semantics for streaming
            method=beam.io.WriteToBigQuery.Method.STORAGE_WRITE_API,
        )

        # ── windowed aggregates ───────────────────────────────────────────────
        _ = (
            enriched
            | "Window into fixed intervals" >> beam.WindowInto(
                FixedWindows(job_opts.window_seconds)
            )
            | "Key by payment_method" >> beam.Map(
                lambda r: (r.get("payment_method", "UNKNOWN"), r)
            )
            | "Group by payment_method" >> beam.GroupByKey()
            | "Compute window aggregates" >> beam.ParDo(WindowedRechargeAgg())
            | "Write aggregates to BigQuery" >> beam.io.WriteToBigQuery(
                table=job_opts.agg_table,
                schema=STREAMING_AGG_SCHEMA,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
                method=beam.io.WriteToBigQuery.Method.STORAGE_WRITE_API,
            )
        )

        # ── dead-letter path ──────────────────────────────────────────────────
        _ = (
            validated[INVALID_TAG]
            | "Serialize invalid records" >> beam.Map(lambda r: json.dumps(r).encode("utf-8"))
            | "Publish to dead-letter topic" >> beam.io.WriteToPubSub(
                topic=job_opts.dead_letter_topic
            )
        )


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run(PipelineOptions())
