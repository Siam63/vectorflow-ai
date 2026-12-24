import json
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
from sqlalchemy import func, select

from app.database import SessionLocal
from app.models import Chunk, Document
from tests.files import make_pdf
from worker import processor
from worker.processor import Outcome, process_document


def run(document_id):
    return process_document(document_id, SessionLocal, sleep=lambda _seconds: None)


def test_document_is_completed_with_its_chunks(upload, client, rng):
    document_id = upload(make_pdf(rng), "report.pdf")["id"]
    assert run(document_id) is Outcome.COMPLETED

    body = client.get(f"/documents/{document_id}").json()
    chunks = client.get(f"/documents/{document_id}/chunks").json()
    assert body["status"] == "completed"
    assert body["chunk_count"] == len(chunks) > 1
    assert [c["position"] for c in chunks] == list(range(len(chunks)))


def test_second_delivery_changes_nothing(upload, db):
    document_id = upload(b"a,b\n1,2\n", "a.csv")["id"]
    assert run(document_id) is Outcome.COMPLETED
    assert run(document_id) is Outcome.SKIPPED
    assert db.get(Document, document_id).attempts == 1


def test_two_workers_on_one_document_store_it_once(upload, db, monkeypatch):
    document_id = upload(b"a,b\n1,2\n3,4\n", "a.csv")["id"]
    barrier = Barrier(2, timeout=10)
    original = processor.extract_text

    def together(*args):
        barrier.wait()  # both have claimed the document before either one saves
        return original(*args)

    monkeypatch.setattr(processor, "extract_text", together)
    with ThreadPoolExecutor(2) as pool:
        outcomes = list(pool.map(run, [document_id] * 2))

    assert sorted(o.value for o in outcomes) == ["completed", "skipped"]
    assert db.scalar(select(func.count()).select_from(Chunk)) == 1


def test_document_left_behind_by_a_crash_is_finished(upload, db):
    document_id = upload(b"a,b\n1,2\n", "a.csv")["id"]
    db.get(Document, document_id).status = "processing"
    db.commit()
    assert run(document_id) is Outcome.COMPLETED


def test_bad_file_fails_at_once_with_a_reason(upload, client):
    document_id = upload(b"not a pdf", "a.pdf")["id"]
    assert run(document_id) is Outcome.FAILED
    body = client.get(f"/documents/{document_id}").json()
    assert (body["status"], body["attempts"]) == ("failed", 1)
    assert "Could not read" in body["error"]


@pytest.mark.parametrize(
    ("failures", "outcome", "attempts"),
    [(2, Outcome.COMPLETED, 3), (3, Outcome.FAILED, 3)],
)
def test_temporary_errors_are_tried_three_times(
    upload, db, monkeypatch, failures, outcome, attempts
):
    document_id = upload(b"a,b\n1,2\n", "a.csv")["id"]
    original = processor.extract_text
    calls = []

    def flaky(*args):
        calls.append(1)
        if len(calls) <= failures:
            raise OSError("disk is busy")
        return original(*args)

    monkeypatch.setattr(processor, "extract_text", flaky)
    assert run(document_id) is outcome
    assert db.get(Document, document_id).attempts == attempts


def test_failed_document_can_be_retried(upload, client, db):
    document_id = upload(b"nope", "a.json")["id"]
    assert run(document_id) is Outcome.FAILED
    with open(db.get(Document, document_id).file_path, "w") as file:
        file.write('{"fixed": true}')
    client.post(f"/documents/{document_id}/retry")
    assert run(document_id) is Outcome.COMPLETED


def test_unknown_document_is_skipped():
    assert run(12345) is Outcome.SKIPPED


def test_special_characters_survive_storage(upload, client):
    value = "tab\there, back\\slash, \\N, quote ' and accents: é 漢 😀"
    document_id = upload(json.dumps({"v": value}).encode(), "a.json")["id"]
    assert run(document_id) is Outcome.COMPLETED
    assert client.get(f"/documents/{document_id}/chunks").json()[0]["content"] == f"v: {value}"
