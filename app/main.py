from typing import Literal

from fastapi import Depends, FastAPI, File, HTTPException, Query, UploadFile, status
from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from app.config import settings
from app.database import SessionLocal
from app.document_service import (
    FileTooLarge,
    UnsupportedFileType,
    retry_document,
    save_document,
)
from app.models import STATUSES, Chunk, Document
from app.schemas import ChunkResponse, DocumentResponse
from worker.extractors import SUPPORTED_TYPES

app = FastAPI(title="VectorFlow AI")

Status = Literal["uploaded", "queued", "processing", "completed", "failed"]


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def _get_or_404(document_id: int, db: Session) -> Document:
    document = db.get(Document, document_id)
    if document is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Document not found")
    return document


@app.get("/")
def root():
    return {"message": "VectorFlow AI API is running"}


@app.get("/health")
def health(db: Session = Depends(get_db)):
    db.execute(text("SELECT 1"))
    return {"status": "ok"}


@app.get("/stats")
def stats(db: Session = Depends(get_db)):
    """How many documents are in each state."""
    counts = dict(db.execute(select(Document.status, func.count()).group_by(Document.status)).all())
    return {name: counts.get(name, 0) for name in STATUSES}


@app.post(
    "/documents/upload",
    response_model=DocumentResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def upload_document(file: UploadFile = File(...), db: Session = Depends(get_db)):
    """Accept a file and return at once. Workers process it in the background."""
    try:
        return save_document(file, db)
    except UnsupportedFileType:
        raise HTTPException(
            status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
            f"Supported types: {', '.join(sorted(SUPPORTED_TYPES))}",
        )
    except FileTooLarge:
        raise HTTPException(413, f"File is larger than {settings.max_upload_bytes // 1024**2} MB")


@app.get("/documents", response_model=list[DocumentResponse])
def get_documents(
    status: Status | None = None,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
):
    query = select(Document).order_by(Document.id.desc()).limit(limit).offset(offset)
    if status:
        query = query.where(Document.status == status)
    return db.scalars(query).all()


@app.get("/documents/{document_id}", response_model=DocumentResponse)
def get_document(document_id: int, db: Session = Depends(get_db)):
    return _get_or_404(document_id, db)


@app.get("/documents/{document_id}/chunks", response_model=list[ChunkResponse])
def get_chunks(
    document_id: int,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
):
    _get_or_404(document_id, db)
    return db.scalars(
        select(Chunk)
        .where(Chunk.document_id == document_id)
        .order_by(Chunk.position)
        .limit(limit)
        .offset(offset)
    ).all()


@app.post(
    "/documents/{document_id}/retry",
    response_model=DocumentResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def retry(document_id: int, db: Session = Depends(get_db)):
    """Put a failed document back in the queue."""
    _get_or_404(document_id, db)
    if not retry_document(document_id, db):
        raise HTTPException(status.HTTP_409_CONFLICT, "Only failed documents can be retried")
    db.expire_all()
    return _get_or_404(document_id, db)
