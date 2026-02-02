Streaming Data Pipeline on Google Cloud

In this project, I built a real-time data pipeline on Google Cloud using managed services to ingest, process, and store event data following a Bronze / Silver / Gold architecture.

First, I created a Pub/Sub topic and subscription to receive streaming JSON events. These events represent user actions such as logins, purchases, clicks, and refunds, including timestamps and monetary values when applicable.

Next, I implemented a streaming pipeline using Apache Beam running on Dataflow. This job continuously reads messages from the Pub/Sub subscription, parses the JSON payload, and writes the raw events into a BigQuery table. This table represents the Bronze layer, where data is stored exactly as received, without transformations.

After that, I created a Silver layer in BigQuery. Using Scheduled Queries, I implemented an incremental load from the Bronze table into the Silver table. This step structures and curates the data while avoiding full table reprocessing by using a watermark strategy based on ingestion timestamps.

Then, I created the Gold layer, also using BigQuery Scheduled Queries. In this step, data from the Silver table is aggregated incrementally to produce analytics-ready metrics, such as daily event counts and total monetary values grouped by event type.

The final result is a complete streaming data pipeline with:

Real-time ingestion

Streaming processing with Dataflow

Layered data modeling (Bronze, Silver, Gold)

Incremental transformations optimized for cost and scalability

This project demonstrates practical data engineering concepts commonly used in production environments, including streaming architectures, BigQuery-based data modeling, and incremental processing patterns.