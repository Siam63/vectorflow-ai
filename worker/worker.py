"""Consumes upload events and processes documents: python -m worker.worker

Start more copies to go faster. Kafka splits the topic's partitions between them.
"""

import json
import logging

from confluent_kafka import Consumer, KafkaException, Message, Producer

from app.config import settings
from app.database import SessionLocal
from app.messaging import create_consumer, create_producer
from worker.lifecycle import Shutdown, configure_logging
from worker.processor import Outcome, process_document

log = logging.getLogger("worker")


def _document_id(message: Message) -> int | None:
    try:
        return int(json.loads(message.value())["document_id"])
    except (KeyError, TypeError, ValueError):
        return None


def _dead_letter(producer: Producer, message: Message, reason: str) -> None:
    producer.produce(
        settings.dead_letter_topic,
        key=message.key(),
        value=message.value(),
        headers={"reason": reason},
    )
    if producer.flush(30):
        raise RuntimeError("the dead letter was not delivered")


def handle(message: Message, consumer: Consumer, producer: Producer) -> None:
    document_id = _document_id(message)
    if document_id is None:
        log.error("unreadable event at %s/%s", message.partition(), message.offset())
        _dead_letter(producer, message, "unreadable event")
    else:
        outcome = process_document(document_id, SessionLocal)
        log.info("document %s %s", document_id, outcome.value)
        if outcome is Outcome.FAILED:
            _dead_letter(producer, message, "processing failed")
    # Commit last. A crash before this line means the event is delivered again.
    try:
        consumer.commit(message, asynchronous=False)
    except KafkaException as error:
        # The partition moved to another worker. It will see the event again and skip it.
        log.warning("offset not committed: %s", error)


def main() -> None:
    configure_logging()
    shutdown = Shutdown()
    consumer = create_consumer()
    producer = create_producer()
    consumer.subscribe([settings.document_topic])
    log.info("worker started")
    try:
        while not shutdown.requested:
            message = consumer.poll(0.5)
            if message is None:
                continue
            if message.error():
                log.warning("kafka: %s", message.error())
                continue
            handle(message, consumer, producer)
    finally:
        consumer.close()
        log.info("worker stopped")


if __name__ == "__main__":
    main()
