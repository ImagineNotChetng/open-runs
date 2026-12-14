"""Export this project's retained Kafka records and replay them into an empty broker."""

import argparse
import json
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4
from zipfile import ZIP_DEFLATED, ZipFile

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, NewTopic

TOPICS = ("builds", "tests", "deployments")

README = """# GitHub Actions Kafka history

The manifest lists the topics, retained record counts, and source offset ranges.
Each line of history.jsonl holds the original UTF-8 Kafka key and JSON value,
along with the original topic, partition, offset, and Kafka timestamp.

To seed Kafka from the root of the team repo, start Kafka and install the
project's Python dependencies:

    docker compose -f ingestion/compose.kafka.yml up -d kafka
    python -m pip install -r ingestion/requirements.txt

Extract kafka_history.py from this ZIP. With Kafka ready, run:

    python kafka_history.py replay github-actions-history.zip

Run the replay on your local, empty Kafka before starting the collector.
The replay creates missing topics and checks every Kafka delivery. It
preserves keys, JSON payloads, partition assignment, and partition order.
Kafka assigns offsets and timestamps on the destination broker. If replay
fails after publishing begins, use a fresh empty Kafka for the next attempt.

Mohamed can read these topics from the beginning with a new Spark checkpoint.
Use localhost:9092 from the host or kafka:19092 from the same Docker network.
The export represents the broker's retained records at snapshot time.
"""


def consumer_config(broker):
    return {
        "bootstrap.servers": broker,
        "broker.address.family": "v4",
        "group.id": f"ci-history-{uuid4().hex}",
        "enable.auto.commit": False,
        "allow.auto.create.topics": False,
        "auto.offset.reset": "error",
        "enable.partition.eof": True,
    }


def read_partition(consumer, topic, partition, earliest, end):
    if earliest == end:
        return
    consumer.assign([TopicPartition(topic, partition, earliest)])
    while True:
        message = consumer.poll(15)
        if message is None:
            raise RuntimeError(f"Timed out reading {topic}[{partition}] before offset {end}")
        error = message.error()
        if error:
            if error.code() == KafkaError._PARTITION_EOF and message.offset() >= end:
                return
            raise KafkaException(error)
        offset = message.offset()
        if offset >= end:
            return
        yield {
            "topic": topic,
            "partition": partition,
            "offset": offset,
            "timestamp_ms": message.timestamp()[1],
            "key": message.key().decode("utf-8"),
            "value": message.value().decode("utf-8"),
        }
        if offset == end - 1:
            return


def export_history(broker, path):
    if path.exists():
        raise FileExistsError(path)
    temporary = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    manifest = {"exported_at_utc": datetime.now(timezone.utc).isoformat(), "topics": {}}
    try:
        with closing(Consumer(consumer_config(broker))) as consumer:
            topics = consumer.list_topics(timeout=10).topics
            for name in TOPICS:
                if name not in topics:
                    if name == "deployments":
                        continue
                    raise RuntimeError(f"Missing topic {name}")
                metadata = topics[name]
                if metadata.error:
                    raise KafkaException(metadata.error)
                partitions = {}
                for partition in sorted(metadata.partitions):
                    earliest, end = consumer.get_watermark_offsets(
                        TopicPartition(name, partition), timeout=10
                    )
                    partitions[str(partition)] = {"first_offset": earliest, "end_offset": end}
                manifest["topics"][name] = {"partitions": partitions, "records": 0}

            with ZipFile(temporary, "x", compression=ZIP_DEFLATED) as archive:
                with archive.open("history.jsonl", "w") as data:
                    for topic, details in manifest["topics"].items():
                        for partition, bounds in details["partitions"].items():
                            for record in read_partition(
                                consumer, topic, int(partition), bounds["first_offset"], bounds["end_offset"]
                            ):
                                data.write((json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8"))
                                details["records"] += 1
                archive.writestr("manifest.json", json.dumps(manifest, indent=2) + "\n")
                archive.writestr("README.txt", README)
                archive.write(Path(__file__), "kafka_history.py")
        temporary.rename(path)
    finally:
        temporary.unlink(missing_ok=True)
    print(json.dumps(manifest, indent=2))


def replay_history(broker, path):
    with ZipFile(path) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        topics = manifest["topics"]
        expected = Counter({topic: details["records"] for topic, details in topics.items()})

        admin = AdminClient({"bootstrap.servers": broker, "broker.address.family": "v4"})
        existing = admin.list_topics(timeout=10).topics
        missing = [
            NewTopic(topic, num_partitions=len(details["partitions"]), replication_factor=1)
            for topic, details in topics.items() if topic not in existing
        ]
        if missing:
            for future in admin.create_topics(missing, request_timeout=15).values():
                future.result()

        with closing(Consumer(consumer_config(broker))) as consumer:
            for topic, details in topics.items():
                partitions = details["partitions"]
                if topic in existing and set(existing[topic].partitions) != set(map(int, partitions)):
                    raise RuntimeError(f"{topic} has a different partition count. Use a fresh broker.")
                for partition in partitions:
                    _, end = consumer.get_watermark_offsets(TopicPartition(topic, int(partition)), timeout=10)
                    if end:
                        raise RuntimeError(f"{topic}[{partition}] already has offsets. Use a fresh broker.")

        producer = Producer({
            "bootstrap.servers": broker,
            "broker.address.family": "v4",
            "acks": "all",
            "enable.idempotence": True,
        })
        delivered = Counter()
        errors = []

        def acknowledge(error, message):
            if error is None:
                delivered[message.topic()] += 1
            else:
                errors.append(str(error))

        with archive.open("history.jsonl") as data:
            for line in data:
                record = json.loads(line)
                while True:
                    try:
                        producer.produce(
                            record["topic"],
                            partition=record["partition"],
                            key=record["key"].encode("utf-8"),
                            value=record["value"].encode("utf-8"),
                            on_delivery=acknowledge,
                        )
                        break
                    except BufferError:
                        producer.poll(1)
                producer.poll(0)
        if producer.flush(60) or errors or delivered != expected:
            raise RuntimeError(f"Incomplete replay: {dict(delivered)}; first error: {errors[:1]}")
        print(f"Replayed {dict(delivered)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("export", "replay"))
    parser.add_argument("archive", type=Path)
    parser.add_argument("--broker", default="127.0.0.1:9092")
    args = parser.parse_args()
    action = export_history if args.command == "export" else replay_history
    action(args.broker, args.archive)


if __name__ == "__main__":
    main()
