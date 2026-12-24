"""What happens to one document. No Kafka in here, which keeps it easy to test."""

import logging
import time
from collections.abc import Callable
from enum import Enum

from sqlalchemy import delete, func, select, update
from sqlalchemy.orm import Session, sessionmaker

from app.config import settings
from app.models import Chunk, Document
from worker.chunker import chunk_text
from worker.extractors import ExtractionError, extract_text

log = logging.getLogger("worker")


class Outcome(Enum):
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"


def _claim(db: Session, document_id: int):
    """Mark the document as processing. None if it is missing or already finished."""
    row = db.execute(
        update(Document)
        .where(
            Document.id == document_id,
            Document.status.in_(("uploaded", "queued", "processing")),
        )
        .values(
            status="processing",
            attempts=Document.attempts + 1,
            started_at=func.coalesce(Document.started_at, func.clock_timestamp()),
        )
        .returning(Document.file_path, Document.file_type)
    ).first()
    db.commit()
    return row


def _copy_chunks(db: Session, document_id: int, chunks: list[str]) -> None:
    # COPY sends every row in one stream, which costs far less than building INSERT statements.
    # It uses the session's own connection, so it is part of the same transaction.
    connection = db.connection().connection.driver_connection
    with (
        connection.cursor() as cursor,
        cursor.copy("COPY chunks (document_id, position, content) FROM STDIN") as copy,
    ):
        for position, content in enumerate(chunks):
            copy.write_row((document_id, position, content))


def _save(db: Session, document_id: int, chunks: list[str]) -> bool:
    # Kafka can deliver an event twice, even to two workers at once. The row lock makes the
    # second one wait, and the status check makes it stop, so chunks are stored exactly once.
    status = db.scalar(select(Document.status).where(Document.id == document_id).with_for_update())
    if status != "processing":
        db.rollback()
        return False
    db.execute(delete(Chunk).where(Chunk.document_id == document_id))
    _copy_chunks(db, document_id, chunks)
    db.execute(
        update(Document)
        .where(Document.id == document_id)
        .values(
            status="completed",
            chunk_count=len(chunks),
            error=None,
            processed_at=func.clock_timestamp(),
        )
    )
    db.commit()
    return True


def _fail(db: Session, document_id: int, reason: str) -> None:
    db.execute(
        update(Document)
        .where(Document.id == document_id, Document.status == "processing")
        .values(status="failed", error=reason[:1000], processed_at=func.clock_timestamp())
    )
    db.commit()


def process_document(
    document_id: int,
    session_factory: sessionmaker,
    sleep: Callable[[float], None] = time.sleep,
) -> Outcome:
    """Extract, chunk and store one document.

    Bad files fail at once. Anything else is tried again with a growing delay. If the
    database is down the error goes up to the caller, which leaves the event uncommitted.
    """
    for attempt in range(1, settings.max_attempts + 1):
        with session_factory() as db:
            claimed = _claim(db, document_id)
            if claimed is None:
                return Outcome.SKIPPED
            try:
                content = extract_text(claimed.file_path, claimed.file_type)
                chunks = chunk_text(content, settings.chunk_size, settings.chunk_overlap)
                saved = _save(db, document_id, chunks)
                return Outcome.COMPLETED if saved else Outcome.SKIPPED
            except ExtractionError as error:
                db.rollback()
                _fail(db, document_id, str(error))
                return Outcome.FAILED
            except Exception as error:
                db.rollback()
                log.warning("document %s attempt %s failed: %s", document_id, attempt, error)
                if attempt == settings.max_attempts:
                    _fail(db, document_id, f"{type(error).__name__}: {error}")
                    return Outcome.FAILED
        sleep(0.5 * 2 ** (attempt - 1))
    raise AssertionError("unreachable")
