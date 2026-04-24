import csv
import json
import logging
from datetime import datetime, timezone
from io import StringIO

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions
from apache_beam.io.fileio import MatchFiles, ReadMatches

from masking import mask_recharge_record
from validators import validate_recharge_record
from schemas import RECHARGE_BQ_SCHEMA


class ParseCsvFile(beam.DoFn):
    def process(self, readable_file):
        file_path = readable_file.metadata.path
        with readable_file.open() as f:
            content = f.read().decode("utf-8")
            reader = csv.DictReader(StringIO(content))
            for row in reader:
                row["source_file"] = file_path
                yield row


class ValidateAndTagRecord(beam.DoFn):
    VALID_TAG = "valid"
    INVALID_TAG = "invalid"

    def process(self, record: dict):
        is_valid, error_message = validate_recharge_record(record)
        if is_valid:
            yield beam.pvalue.TaggedOutput(self.VALID_TAG, record)
        else:
            error_record = {
                "record": record,
                "error_message": error_message,
                "error_ts": datetime.now(timezone.utc).isoformat(),
            }
            yield beam.pvalue.TaggedOutput(self.INVALID_TAG, error_record)


class AddMetadata(beam.DoFn):
    def process(self, record: dict):
        enriched = dict(record)
        enriched["ingestion_ts"] = datetime.now(timezone.utc).isoformat()
        yield enriched


class JobOptions(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument(
            "--input_pattern",
            required=True,
            help="GCS input file path, e.g. gs://bucket/recharge/recharge.csv",
        )
        parser.add_argument(
            "--output_table",
            required=True,
            help="BigQuery table, e.g. project:dataset.table",
        )
        parser.add_argument(
            "--dead_letter_path",
            required=True,
            help="GCS dead-letter folder path",
        )


def run(pipeline_options: PipelineOptions):
    job_opts = pipeline_options.view_as(JobOptions)
    input_pattern = job_opts.input_pattern
    output_table = job_opts.output_table
    dead_letter_path = job_opts.dead_letter_path

    pipeline_options.view_as(SetupOptions).save_main_session = True

    with beam.Pipeline(options=pipeline_options) as pipeline:
        files = (
            pipeline
            | "Match input files" >> MatchFiles(input_pattern)
            | "Open matched files" >> ReadMatches()
        )

        parsed_rows = files | "Parse CSV files" >> beam.ParDo(ParseCsvFile())

        validated = parsed_rows | "Validate records" >> beam.ParDo(
            ValidateAndTagRecord()
        ).with_outputs(
            ValidateAndTagRecord.VALID_TAG,
            ValidateAndTagRecord.INVALID_TAG,
        )

        valid_rows = validated[ValidateAndTagRecord.VALID_TAG]
        invalid_rows = validated[ValidateAndTagRecord.INVALID_TAG]

        enriched_rows = (
            valid_rows
            | "Mask sensitive fields" >> beam.Map(mask_recharge_record)
            | "Add metadata" >> beam.ParDo(AddMetadata())
        )

        _ = enriched_rows | "Write valid rows to BigQuery" >> beam.io.WriteToBigQuery(
            table=output_table,
            schema=RECHARGE_BQ_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
        )

        _ = (
            invalid_rows
            | "Serialize invalid rows" >> beam.Map(json.dumps)
            | "Write invalid rows to GCS" >> beam.io.WriteToText(
                file_path_prefix=f"{dead_letter_path}/invalid_recharge",
                file_name_suffix=".jsonl",
                shard_name_template="-SSSSS-of-NNNNN",
            )
        )


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run(PipelineOptions())
