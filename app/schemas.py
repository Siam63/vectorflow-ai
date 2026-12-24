from datetime import datetime

from pydantic import BaseModel, ConfigDict


class DocumentResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    filename: str
    file_type: str
    size_bytes: int
    status: str
    attempts: int
    chunk_count: int
    error: str | None = None
    created_at: datetime
    started_at: datetime | None = None
    processed_at: datetime | None = None


class ChunkResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    position: int
    content: str
