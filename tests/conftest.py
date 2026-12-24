"""Tests use a real PostgreSQL database, because the pipeline relies on row locks.

Set TEST_DATABASE_URL to a database whose tables may be dropped.
"""

import os
import random

import pytest

TEST_DATABASE_URL = os.getenv(
    "TEST_DATABASE_URL", "postgresql://vectorflow:vectorflow@localhost:5432/vectorflow_test"
)
os.environ["DATABASE_URL"] = TEST_DATABASE_URL

from fastapi.testclient import TestClient  # noqa: E402

from app import document_service  # noqa: E402
from app.config import Settings  # noqa: E402
from app.database import Base, SessionLocal, engine  # noqa: E402
from app.main import app  # noqa: E402


@pytest.fixture(autouse=True)
def clean_database():
    if not engine.url.database.endswith("_test"):
        pytest.exit("Refusing to drop tables: the test database name must end with _test")
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)


@pytest.fixture(autouse=True)
def small_uploads(tmp_path, monkeypatch):
    monkeypatch.setattr(
        document_service,
        "settings",
        Settings(upload_dir=str(tmp_path / "uploads"), max_upload_bytes=200_000),
    )
    return tmp_path / "uploads"


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def db():
    with SessionLocal() as session:
        yield session


@pytest.fixture
def rng():
    return random.Random(7)


@pytest.fixture
def upload(client):
    def send(content: bytes, name: str) -> dict:
        response = client.post("/documents/upload", files={"file": (name, content)})
        assert response.status_code == 202, response.text
        return response.json()

    return send
