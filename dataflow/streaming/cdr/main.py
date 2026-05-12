import json
import logging
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions, StandardOptions
from apache_beam.transforms.window import FixedWindows

from validators import validate_cdr_record
from schemas import STREAMING_CDR_SCHEMA, STREAMING_CDR_AGG_SCHEMA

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
        is_valid, error_message = validate_cdr_record(record)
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
        enriched["caller_number"] = _mask_phone(enriched.get("caller_number", ""))
        enriched["receiver_number"] = _mask_phone(enriched.get("receiver_number", ""))
        enriched["call_type"] = str(enriched.get("call_type", "")).upper()
        enriched["call_duration_seconds"] = int(enriched.get("call_duration_seconds") or 0)
        enriched["call_cost"] = float(enriched.get("call_cost") or 0)
        yield enriched


class WindowedCdrAgg(beam.DoFn):
    def process(self, element, window=beam.DoFn.WindowParam):
        key, records = element
        records = list(records)
        call_type, cell_tower_id = key
        window_start = window.start.to_utc_datetime().isoformat()
        window_end = window.end.to_utc_datetime().isoformat()
        yield {
            "window_start": window_start,
            "window_end": window_end,
            "call_type": call_type,
            "cell_tower_id": cell_tower_id,
            "total_calls": len(records),
            "total_duration_seconds": sum(int(r.get("call_duration_seconds") or 0) for r in records),
            "total_cost": round(sum(float(r.get("call_cost") or 0) for r in records), 2),
            "unique_callers": len({r.get("caller_number") for r in records if r.get("caller_number")}),
            "computed_ts": datetime.now(timezone.utc).isoformat(),
        }


class JobOptions(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument("--input_subscription", required=True,
                            help="Pub/Sub subscription path")
        parser.add_argument("--output_table", required=True,
                            help="BigQuery table for valid CDR records")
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
            schema=STREAMING_CDR_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            method=beam.io.WriteToBigQuery.Method.STORAGE_WRITE_API,
        )

        _ = (
            enriched
            | "Window into fixed intervals" >> beam.WindowInto(FixedWindows(job_opts.window_seconds))
            | "Key by call_type + tower" >> beam.Map(
                lambda r: ((r.get("call_type", "UNKNOWN"), r.get("cell_tower_id", "UNKNOWN")), r)
            )
            | "Group by key" >> beam.GroupByKey()
            | "Compute window aggregates" >> beam.ParDo(WindowedCdrAgg())
            | "Write aggregates to BigQuery" >> beam.io.WriteToBigQuery(
                table=job_opts.agg_table,
                schema=STREAMING_CDR_AGG_SCHEMA,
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
