from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from app.config import settings


def create_producer() -> Producer:
    # Wait for all in-sync replicas, and let the broker drop duplicates caused by client retries.
    return Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
        }
    )


def create_consumer() -> Consumer:
    # Offsets are committed by hand, after the work is saved, so a crash causes a redelivery
    # and never a lost document.
    return Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.consumer_group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )


def create_topics() -> None:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    topics = [
        NewTopic(settings.document_topic, settings.topic_partitions, 1),
        NewTopic(settings.dead_letter_topic, 1, 1),
    ]
    for future in admin.create_topics(topics).values():
        try:
            future.result(timeout=30)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
