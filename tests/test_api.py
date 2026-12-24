import pytest
from sqlalchemy import func, select

from app import document_service
from app.models import Document, OutboxEvent
from tests.files import make_csv


def test_upload_stores_file_document_and_event_together(upload, db, small_uploads, rng):
    content = make_csv(rng)
    body = upload(content, "trades.csv")

    assert body["status"] == "uploaded"
    assert body["size_bytes"] == len(content)
    document = db.get(Document, body["id"])
    assert open(document.file_path, "rb").read() == content
    event = db.scalars(select(OutboxEvent)).one()
    assert event.payload == {"document_id": body["id"]}
    assert event.published_at is None


@pytest.mark.parametrize("name", ["../../etc/passwd.csv", "..\\..\\evil.csv", "/abs/evil.csv"])
def test_upload_cannot_escape_the_upload_folder(upload, db, small_uploads, name):
    body = upload(b"a,b\n1,2\n", name)
    assert "/" not in body["filename"] and "\\" not in body["filename"]
    path = db.get(Document, body["id"]).file_path
    assert path.startswith(str(small_uploads))


def test_same_filename_does_not_overwrite(upload, db):
    first = upload(b"a\n1\n", "same.csv")
    upload(b"a\n2\n", "same.csv")
    assert open(db.get(Document, first["id"]).file_path, "rb").read() == b"a\n1\n"


def test_unsupported_type_is_rejected(client):
    response = client.post("/documents/upload", files={"file": ("run.exe", b"MZ")})
    assert response.status_code == 415


def test_large_file_is_rejected_and_leaves_nothing_behind(client, db, small_uploads):
    response = client.post("/documents/upload", files={"file": ("big.csv", b"x" * 200_001)})
    assert response.status_code == 413
    assert list(small_uploads.iterdir()) == []
    assert db.scalar(select(func.count()).select_from(Document)) == 0


def test_failed_transaction_removes_the_file(client, db, small_uploads, monkeypatch):
    def broken(*_args):
        raise RuntimeError("database went away")

    monkeypatch.setattr(document_service, "_enqueue", broken)
    with pytest.raises(RuntimeError):
        client.post("/documents/upload", files={"file": ("a.csv", b"a\n1\n")})
    assert list(small_uploads.iterdir()) == []
    assert db.scalar(select(func.count()).select_from(Document)) == 0


def test_list_filters_and_pages(upload, client):
    ids = [upload(b"a\n1\n", f"{n}.csv")["id"] for n in range(3)]
    page = client.get("/documents", params={"limit": 2}).json()
    assert [d["id"] for d in page] == [ids[2], ids[1]]
    assert client.get("/documents", params={"status": "completed"}).json() == []
    assert client.get("/documents", params={"status": "nonsense"}).status_code == 422


def test_missing_document_is_404(client):
    assert client.get("/documents/999").status_code == 404
    assert client.get("/documents/999/chunks").status_code == 404


def test_stats_counts_every_status(upload, client):
    upload(b"a\n1\n", "a.csv")
    assert client.get("/stats").json() == {
        "uploaded": 1,
        "queued": 0,
        "processing": 0,
        "completed": 0,
        "failed": 0,
    }


def test_only_failed_documents_can_be_retried(upload, client, db):
    document_id = upload(b"a\n1\n", "a.csv")["id"]
    assert client.post(f"/documents/{document_id}/retry").status_code == 409

    document = db.get(Document, document_id)
    document.status, document.error, document.attempts = "failed", "boom", 3
    db.commit()
    body = client.post(f"/documents/{document_id}/retry").json()
    assert (body["status"], body["error"], body["attempts"]) == ("uploaded", None, 0)
    assert db.scalar(select(func.count()).select_from(OutboxEvent)) == 2
