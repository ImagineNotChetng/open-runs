import json
import os
from functools import lru_cache
from pathlib import Path

from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[2] / ".env")


@lru_cache(maxsize=1)
def get_producer(bootstrap_servers):
    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "github_ci_collector",
            "acks": "all",
            "enable.idempotence": True,
            "broker.address.family": "v4",
            "message.timeout.ms": 25000,
        }
    )


def publish_messages(messages):
    producer = get_producer(os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    delivered = []
    failed = []

    def delivery_report(error, message):

        if error is not None:
            failed.append(str(error))
            print(f"Delivery Failed: {error}")
        else:
            delivered.append(message)
            print(
                f"Delivered to {message.topic()} "
                f"partition={message.partition()} "
                f"offset={message.offset()}"
            )

    for topic, key, payload in messages:
        json_value = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        producer.produce(
            topic=topic,
            key=str(key).encode("utf-8"),
            value=json_value,
            on_delivery=delivery_report,
        )
        producer.poll(0)

    remaining = producer.flush(30)

    if remaining or failed or len(delivered) != len(messages):
        get_producer.cache_clear()
        raise RuntimeError("Some Kafka messages were not confirmed delivered")
    print(f"\nSuccessfully delivered: {len(delivered)}")
