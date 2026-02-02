import json
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions

PROJECT_ID = "project-b773968f-9b94-4878-8c3"
REGION = "us-central1"

SUBSCRIPTION = "projects/project-b773968f-9b94-4878-8c3/subscriptions/events_raw_sub"

# Formato do Beam: "project:dataset.table"
BQ_TABLE = "project-b773968f-9b94-4878-8c3:audit_de.bronze_events"


class ParseJson(beam.DoFn):
    def process(self, element):
        record = json.loads(element.decode("utf-8"))
        yield {
            "event_id": record.get("event_id"),
            "event_ts": record.get("event_ts"),
            "user_id": record.get("user_id"),
            "event_type": record.get("event_type"),
            "amount": record.get("amount"),
            "ingestion_ts": record.get("ingestion_ts"),
        }


def run():
    options = PipelineOptions(
        project=PROJECT_ID,
        region=REGION,
        runner="DataflowRunner",
        streaming=True,
        save_main_session=True,
        job_name="pubsub-to-bq-bronze",
        temp_location=f"gs://{PROJECT_ID}-dataflow-temp/temp",
        staging_location=f"gs://{PROJECT_ID}-dataflow-temp/staging",
    )

    with beam.Pipeline(options=options) as p:
        (
            p
            | "Read from PubSub" >> beam.io.ReadFromPubSub(subscription=SUBSCRIPTION)
            | "Parse JSON" >> beam.ParDo(ParseJson())
            | "Write to BigQuery" >> beam.io.WriteToBigQuery(
                BQ_TABLE,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            )
        )


if __name__ == "__main__":
    run()
