"""Archive one retained NiFi response at an exact Kafka offset without commit."""
import argparse
import os

from confluent_kafka import Consumer, TopicPartition
from minio import Minio

from energy.ingestion.nifi_bridge import RESPONSE_TOPIC, persist_response


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offset", type=int, required=True)
    parser.add_argument("--partition", type=int, default=0)
    args = parser.parse_args()
    if args.offset < 0 or args.partition < 0:
        parser.error("offset and partition must be nonnegative")
    client = Minio(os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://"),
                   access_key=os.getenv("MINIO_ROOT_USER", "energy_local"),
                   secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
    consumer = Consumer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092"),
                         "group.id": "energy-nifi-archive-inspection-v1", "enable.auto.commit": False,
                         "auto.offset.reset": "error", "isolation.level": "read_committed"})
    try:
        consumer.assign([TopicPartition(RESPONSE_TOPIC, args.partition, args.offset)])
        message = consumer.poll(15)
        if message is None or message.error() or message.offset() != args.offset:
            raise ValueError("requested committed Kafka message is not available at that exact offset")
        persist_response(client, message, os.getenv("NIFI_RESPONSE_EPOCH", "local-v1"))
        print(f"Archived {RESPONSE_TOPIC} partition={args.partition} offset={args.offset}; consumer offset not committed.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
