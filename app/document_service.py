import hashlib
import uuid
from pathlib import Path

from fastapi import UploadFile
from sqlalchemy import update
from sqlalchemy.orm import Session

from app.config import settings
from app.models import Document, OutboxEvent
from worker.extractors import SUPPORTED_TYPES

READ_SIZE = 1024 * 1024


class UnsupportedFileType(Exception):
    pass


class FileTooLarge(Exception):
    pass


def _enqueue(db: Session, document_id: int) -> None:
    db.add(OutboxEvent(document_id=document_id, payload={"document_id": document_id}))


def save_document(file: UploadFile, db: Session) -> Document:
    """Store the file, then record the document and its event in one transaction."""
    # Browsers may send a path. Keep the last part for display only, never as a disk path.
    filename = Path((file.filename or "").replace("\\", "/")).name
    file_type = Path(filename).suffix.lstrip(".").lower()
    if file_type not in SUPPORTED_TYPES:
        raise UnsupportedFileType(file_type)

    upload_dir = Path(settings.upload_dir)
    upload_dir.mkdir(parents=True, exist_ok=True)
    path = upload_dir / f"{uuid.uuid4().hex}.{file_type}"

    digest = hashlib.sha256()
    size = 0
    try:
        with open(path, "xb") as target:
            while block := file.file.read(READ_SIZE):
                size += len(block)
                if size > settings.max_upload_bytes:
                    raise FileTooLarge
                digest.update(block)
                target.write(block)

        document = Document(
            filename=filename,
            file_path=str(path),
            file_type=file_type,
            size_bytes=size,
            sha256=digest.hexdigest(),
            status="uploaded",
        )
        db.add(document)
        db.flush()
        _enqueue(db, document.id)
        db.commit()
    except BaseException:
        db.rollback()
        path.unlink(missing_ok=True)
        raise

    db.refresh(document)
    return document


def retry_document(document_id: int, db: Session) -> bool:
    """Send a failed document through the pipeline again. False if it is not in `failed`."""
    result = db.execute(
        update(Document)
        .where(Document.id == document_id, Document.status == "failed")
        .values(status="uploaded", attempts=0, error=None, started_at=None, processed_at=None)
    )
    if not result.rowcount:
        db.rollback()
        return False
    _enqueue(db, document_id)
    db.commit()
    return True
