"""Bronze Structured Streaming ingestion: Kafka -> MinIO raw Parquet.

Reads each topic in KAFKA_TOPICS from Kafka (startingOffsets=earliest) using
Spark Structured Streaming and writes unmodified
raw messages to s3a://cicd-lakehouse/bronze/<topic>/ with a per-topic checkpoint
at s3a://cicd-lakehouse/_checkpoints/bronze/<topic>/.
"""

import argparse

from config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPICS, bronze_path, checkpoint_path
from pyspark.sql import functions as F
from spark_session import get_spark


def start_topic(spark, topic: str, *, live: bool):
    """Both execution modes share the same sink and checkpoint per topic."""
    target_path = bronze_path(topic)
    ckpt_path = checkpoint_path(f"bronze/{topic}")

    print("\n" + "-" * 60)
    print(f"BRONZE INGESTION: topic='{topic}'")
    print(f"  Target:     {target_path}")
    print(f"  Checkpoint: {ckpt_path}")
    print("-" * 60)

    stream_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
        # Select EXACTLY the 7 required Bronze columns in order, keeping raw_json untouched
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_json"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").cast("int").alias("kafka_partition"),
            F.col("offset").cast("long").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingested_at"),
        )
    )

    writer = (
        stream_df.writeStream.format("parquet")
        .outputMode("append")
        .option("path", target_path)
        .option("checkpointLocation", ckpt_path)
        .queryName(f"bronze_{topic}")
    )
    if live:
        return writer.trigger(processingTime="10 seconds").start()
    return writer.trigger(availableNow=True).start()


def stream_forever(spark):
    queries = []
    last_batch = {}
    try:
        for topic in KAFKA_TOPICS:
            queries.append(start_topic(spark, topic, live=True))
        print("Bronze streaming active on all topics (10 second triggers)", flush=True)
        # A failed query must restart the service, even if the other two are healthy.
        while not spark.streams.awaitAnyTermination(5):
            for query in queries:
                progress = query.lastProgress
                if (
                    progress
                    and progress["numInputRows"]
                    and last_batch.get(query.name) != progress["batchId"]
                ):
                    last_batch[query.name] = progress["batchId"]
                    print(
                        f"{query.name} batch={progress['batchId']} rows={progress['numInputRows']}",
                        flush=True,
                    )
        raise RuntimeError("A Bronze stream stopped unexpectedly")
    finally:
        for query in queries:
            if query.isActive:
                query.stop()


def ingest_topic(spark, topic: str) -> int:
    query = start_topic(spark, topic, live=False)
    query.awaitTermination()

    if query.exception() is not None:
        raise RuntimeError(f"Streaming query for '{topic}' failed: {query.exception()}")

    recent = query.recentProgress
    total_input_rows = sum(int(p.get("numInputRows", 0)) for p in recent)
    last_input_rows = int(recent[-1].get("numInputRows", 0)) if recent else 0

    print(
        f"[OK] Topic '{topic}' finished: batches={len(recent)}, "
        f"lastProgress.numInputRows={last_input_rows}, totalInputRows={total_input_rows}"
    )
    return total_input_rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--live", action="store_true", help="Keep all three topics streaming"
    )
    args = parser.parse_args()
    print("=" * 60)
    print("LAKEHOUSE BRONZE INGESTION (KAFKA -> MINIO PARQUET)")
    print("=" * 60)
    spark = get_spark("lakehouse-bronze-ingest")
    spark.sparkContext.setLogLevel("WARN")

    summary = {}

    try:
        if args.live:
            stream_forever(spark)
            return
        for topic in KAFKA_TOPICS:
            summary[topic] = ingest_topic(spark, topic)
    finally:
        spark.stop()

    print("\n" + "=" * 60)
    print("BRONZE INGESTION SUMMARY")
    print("=" * 60)
    for topic in KAFKA_TOPICS:
        print(f"  {topic}: numInputRows={summary.get(topic, 'NOT_RUN')}")

    print("BRONZE INGESTION COMPLETED SUCCESSFULLY")


if __name__ == "__main__":
    main()
