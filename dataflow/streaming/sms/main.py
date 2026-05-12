import json
import logging
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions, StandardOptions
from apache_beam.transforms.window import FixedWindows

from validators import validate_sms_record
from schemas import STREAMING_SMS_SCHEMA, STREAMING_SMS_AGG_SCHEMA

VALID_TAG = "valid"
INVALID_TAG = "invalid"


def _mask_phone(phone: str) -> str:
    digits = "".join(ch for ch in str(phone) if ch.isdigit())
    if len(digits) < 7:
        return "*" * len(digits)
    return f"{digits[:3]}****{digits[-3:]}"


class ParsePubSubMessage(beam.DoFn):
    def process(self, message):
        try:
            record = json.loads(message.decode("utf-8"))
            record.setdefault("source", "pubsub")
            yield record
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            logging.warning("Failed to parse message: %s — %s", message, e)


class ValidateAndTag(beam.DoFn):
    def process(self, record: dict):
        is_valid, error_message = validate_sms_record(record)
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
        enriched["sender_number"] = _mask_phone(enriched.get("sender_number", ""))
        enriched["receiver_number"] = _mask_phone(enriched.get("receiver_number", ""))
        enriched["status"] = str(enriched.get("status", "")).upper()
        enriched["sms_type"] = str(enriched.get("sms_type", "P2P")).upper()
        enriched["message_length"] = int(enriched.get("message_length") or 0)
        yield enriched


class WindowedSmsAgg(beam.DoFn):
    def process(self, element, window=beam.DoFn.WindowParam):
        sms_type, records = element
        records = list(records)
        window_start = window.start.to_utc_datetime().isoformat()
        window_end = window.end.to_utc_datetime().isoformat()
        total = len(records)
        delivered = sum(1 for r in records if r.get("status") == "DELIVERED")
        lengths = [int(r.get("message_length") or 0) for r in records]
        yield {
            "window_start": window_start,
            "window_end": window_end,
            "sms_type": sms_type,
            "total_sms": total,
            "delivered_sms": delivered,
            "failed_sms": sum(1 for r in records if r.get("status") == "FAILED"),
            "delivery_rate_pct": round(delivered / total * 100, 2) if total else 0.0,
            "avg_message_length": round(sum(lengths) / len(lengths), 1) if lengths else 0.0,
            "unique_senders": len({r.get("sender_number") for r in records if r.get("sender_number")}),
            "computed_ts": datetime.now(timezone.utc).isoformat(),
        }


class JobOptions(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument("--input_subscription", required=True,
                            help="Pub/Sub subscription path")
        parser.add_argument("--output_table", required=True,
                            help="BigQuery table for valid SMS records")
        parser.add_argument("--agg_table", required=True,
                            help="BigQuery table for windowed aggregates")
        parser.add_argument("--dead_letter_topic", required=True,
                            help="Pub/Sub topic for invalid records")
        parser.add_argument("--window_seconds", type=int, default=300,
                            help="Fixed window size in seconds (default: 300)")


def run(pipeline_options: PipelineOptions):
    job_opts = pipeline_options.view_as(JobOptions)
    pipeline_options.view_as(SetupOptions).save_main_session = True
    pipeline_options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=pipeline_options) as pipeline:
        messages = pipeline | "Read from Pub/Sub" >> beam.io.ReadFromPubSub(
            subscription=job_opts.input_subscription,
        )

        parsed = messages | "Parse JSON" >> beam.ParDo(ParsePubSubMessage())

        validated = parsed | "Validate and tag" >> beam.ParDo(ValidateAndTag()).with_outputs(
            VALID_TAG, INVALID_TAG
        )

        enriched = validated[VALID_TAG] | "Enrich records" >> beam.ParDo(EnrichRecord())

        _ = enriched | "Write to BigQuery" >> beam.io.WriteToBigQuery(
            table=job_opts.output_table,
            schema=STREAMING_SMS_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            method=beam.io.WriteToBigQuery.Method.STORAGE_WRITE_API,
        )

        _ = (
            enriched
            | "Window into fixed intervals" >> beam.WindowInto(FixedWindows(job_opts.window_seconds))
            | "Key by sms_type" >> beam.Map(lambda r: (r.get("sms_type", "UNKNOWN"), r))
            | "Group by sms_type" >> beam.GroupByKey()
            | "Compute window aggregates" >> beam.ParDo(WindowedSmsAgg())
            | "Write aggregates to BigQuery" >> beam.io.WriteToBigQuery(
                table=job_opts.agg_table,
                schema=STREAMING_SMS_AGG_SCHEMA,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
                method=beam.io.WriteToBigQuery.Method.STORAGE_WRITE_API,
            )
        )

        _ = (
            validated[INVALID_TAG]
            | "Serialize invalid records" >> beam.Map(lambda r: json.dumps(r).encode("utf-8"))
            | "Publish to dead-letter topic" >> beam.io.WriteToPubSub(topic=job_opts.dead_letter_topic)
        )


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run(PipelineOptions())
