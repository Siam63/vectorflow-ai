"""Moves events from the outbox table to Kafka: python -m worker.relay

The API never talks to Kafka. It writes the event next to the document, in one
transaction, so there is never a document without an event or the reverse. If Kafka
is down, uploads still work and the events wait here.
"""

import json
import logging

from confluent_kafka import KafkaException, Producer
from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from app.config import settings
from app.database import SessionLocal
from app.messaging import create_producer
from app.models import Document, OutboxEvent
from worker.lifecycle import Shutdown, configure_logging

log = logging.getLogger("relay")
BATCH = 200


def publish_batch(db: Session, producer: Producer) -> int:
    """Publish up to BATCH events and return how many the broker confirmed."""
    # SKIP LOCKED lets several relays run without sending the same rows.
    events = db.scalars(
        select(OutboxEvent)
        .where(OutboxEvent.published_at.is_(None))
        .order_by(OutboxEvent.id)
        .limit(BATCH)
        .with_for_update(skip_locked=True)
    ).all()

    delivered: list[OutboxEvent] = []

    def on_delivery(event: OutboxEvent):
        def callback(error, _message):
            if error:
                log.error("event %s was not delivered: %s", event.id, error)
            else:
                delivered.append(event)

        return callback

    for event in events:
        producer.produce(
            settings.document_topic,
            key=str(event.document_id),
            value=json.dumps(event.payload),
            on_delivery=on_delivery(event),
        )
    producer.flush(30)

    if delivered:
        db.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id.in_([e.id for e in delivered]))
            .values(published_at=func.now())
        )
        # A fast worker may already have moved the document on. Do not move it back.
        db.execute(
            update(Document)
            .where(
                Document.id.in_([e.document_id for e in delivered]),
                Document.status == "uploaded",
            )
            .values(status="queued")
        )
    db.commit()
    return len(delivered)


def main() -> None:
    configure_logging()
    shutdown = Shutdown()
    producer = create_producer()
    log.info("relay started")
    while not shutdown.requested:
        sent = 0
        try:
            with SessionLocal() as db:
                sent = publish_batch(db, producer)
        except KafkaException:
            log.exception("publish failed, will try again")
        if sent:
            log.info("published %s events", sent)
        if sent < BATCH:
            shutdown.wait(0.5)
    producer.flush(10)
    log.info("relay stopped")


if __name__ == "__main__":
    main()
