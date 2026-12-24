"""Settings, read once from the environment (or a local .env file)."""

import os
from dataclasses import dataclass, field

from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    database_url: str = field(default_factory=lambda: os.getenv("DATABASE_URL", ""))
    kafka_bootstrap_servers: str = field(
        default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    document_topic: str = field(
        default_factory=lambda: os.getenv("KAFKA_DOCUMENT_TOPIC", "document-uploaded")
    )
    dead_letter_topic: str = field(
        default_factory=lambda: os.getenv("KAFKA_DEAD_LETTER_TOPIC", "document-failed")
    )
    consumer_group: str = field(
        default_factory=lambda: os.getenv("KAFKA_CONSUMER_GROUP", "document-workers")
    )
    # The partition count is the ceiling on how many workers can run in parallel.
    topic_partitions: int = field(
        default_factory=lambda: int(os.getenv("KAFKA_TOPIC_PARTITIONS", "8"))
    )
    upload_dir: str = field(default_factory=lambda: os.getenv("UPLOAD_DIR", "storage/uploads"))
    max_upload_bytes: int = field(
        default_factory=lambda: int(os.getenv("MAX_UPLOAD_MB", "25")) * 1024 * 1024
    )
    chunk_size: int = field(default_factory=lambda: int(os.getenv("CHUNK_SIZE", "1000")))
    chunk_overlap: int = field(default_factory=lambda: int(os.getenv("CHUNK_OVERLAP", "150")))
    max_attempts: int = field(default_factory=lambda: int(os.getenv("MAX_ATTEMPTS", "3")))


settings = Settings()
