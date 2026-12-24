"""The whole path, with separate relay and worker processes and a Kafka broker.

Skipped unless KAFKA_BOOTSTRAP_SERVERS is set.
"""

import json
import os
import signal
import subprocess
import sys
import time
import uuid

import pytest
from confluent_kafka import Consumer
from sqlalchemy import func, select

from app.messaging import create_topics
from app.models import Chunk, Document, OutboxEvent
from tests.files import MAKERS

BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
pytestmark = pytest.mark.skipif(not BROKER, reason="KAFKA_BOOTSTRAP_SERVERS is not set")


def wait_for(check, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if result := check():
            return result
        time.sleep(0.2)
    pytest.fail("timed out")


@pytest.fixture
def start(monkeypatch):
    """Start a module as a real process, on topics that only this test uses."""
    run = uuid.uuid4().hex[:8]
    env = os.environ | {
        "KAFKA_DOCUMENT_TOPIC": f"uploaded-{run}",
        "KAFKA_DEAD_LETTER_TOPIC": f"failed-{run}",
        "KAFKA_CONSUMER_GROUP": f"workers-{run}",
    }
    subprocess.run([sys.executable, "-m", "app.setup"], env=env, check=True)
    processes = []

    def run_module(module):
        process = subprocess.Popen([sys.executable, "-m", module], env=env)
        processes.append(process)
        return process

    run_module.env = env
    yield run_module
    for process in processes:
        process.terminate()
    for process in processes:
        try:
            process.wait(15)
        except subprocess.TimeoutExpired:
            process.kill()


def count(db, status):
    db.rollback()
    return db.scalar(select(func.count()).select_from(Document).where(Document.status == status))


def test_uploads_are_processed_by_two_workers(upload, db, start, rng):
    for number in range(20):
        file_type = list(MAKERS)[number % 4]
        upload(MAKERS[file_type](rng), f"{number}.{file_type}")
    upload(b"broken", "broken.pdf")

    start("worker.relay")
    start("worker.worker")
    start("worker.worker")

    wait_for(lambda: count(db, "completed") == 20 and count(db, "failed") == 1)
    assert (
        db.scalar(
            select(func.count()).select_from(OutboxEvent).where(OutboxEvent.published_at.is_(None))
        )
        == 0
    )

    consumer = Consumer(
        {"bootstrap.servers": BROKER, "group.id": uuid.uuid4().hex, "auto.offset.reset": "earliest"}
    )
    consumer.subscribe([start.env["KAFKA_DEAD_LETTER_TOPIC"]])
    letter = wait_for(lambda: consumer.poll(1))
    failed_id = db.scalar(select(Document.id).where(Document.status == "failed"))
    assert json.loads(letter.value()) == {"document_id": failed_id}
    consumer.close()


def test_killing_a_worker_loses_nothing(upload, db, start, rng):
    for number in range(60):
        upload(MAKERS["pdf"](rng, 6), f"{number}.pdf")
    start("worker.relay")
    victim = start("worker.worker")
    wait_for(lambda: count(db, "completed") >= 3)
    victim.send_signal(signal.SIGKILL)
    victim.wait()
    assert count(db, "completed") < 60

    start("worker.worker")
    wait_for(lambda: count(db, "completed") == 60, 120)
    stored = db.scalar(select(func.count()).select_from(Chunk))
    assert stored == db.scalar(select(func.sum(Document.chunk_count)))


def test_uploads_work_while_kafka_is_down(upload, db):
    # No relay is running and nothing has contacted a broker. The event waits in the outbox.
    upload(b"a,b\n1,2\n", "a.csv")
    assert db.scalars(select(OutboxEvent)).one().published_at is None


def test_topics_can_be_created_twice():
    create_topics()
    create_topics()
