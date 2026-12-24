from concurrent.futures import Future

import pytest
from confluent_kafka import KafkaError, KafkaException

from app import messaging


def failed(code):
    future = Future()
    future.set_exception(KafkaException(KafkaError(code)))
    return future


def done():
    future = Future()
    future.set_result(None)
    return future


@pytest.fixture
def broker(monkeypatch):
    """Replaces the admin client. Each call to create_topics takes the next answer."""
    answers = []

    class Admin:
        def __init__(self, _config):
            pass

        def create_topics(self, _topics):
            return answers.pop(0)

    monkeypatch.setattr(messaging, "AdminClient", Admin)
    monkeypatch.setattr(messaging.time, "sleep", lambda _seconds: None)
    return answers


def test_connection_blip_is_tried_again(broker):
    exists = failed(KafkaError.TOPIC_ALREADY_EXISTS)
    broker += [{"a": done(), "b": failed(KafkaError._DESTROY_BROKER)}, {"a": exists, "b": done()}]
    messaging.create_topics()
    assert broker == []


def test_lasting_error_is_raised(broker):
    broker += [{"a": failed(KafkaError._TRANSPORT)} for _ in range(3)]
    with pytest.raises(KafkaException):
        messaging.create_topics(attempts=3)
