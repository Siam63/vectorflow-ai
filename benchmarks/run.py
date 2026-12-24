"""How does throughput change with the number of workers?

    python -m benchmarks.run --documents 400 --workers 1 2 4 8 --repeat 3

Each run gets fresh tables and topics. All events are in Kafka before the workers
start, and the clock runs from the first document picked up to the last one finished,
so process startup is not counted. The files are generated, with a fixed seed.

"Parsing only" is a control. It does the same extraction and chunking in the same number
of processes, without Kafka or a database, and shows how far this machine can scale at all.

This drops tables, so the name of the database in DATABASE_URL must end with _bench.
"""

import argparse
import json
import multiprocessing
import os
import platform
import random
import statistics
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path


def write_corpus(folder: Path, count: int) -> list[tuple[str, str, int]]:
    from tests.files import make_csv, make_json, make_pdf, make_xlsx

    rng = random.Random(42)
    makers = [
        ("pdf", lambda: make_pdf(rng, 8)),
        ("csv", lambda: make_csv(rng, 2000)),
        ("xlsx", lambda: make_xlsx(rng, 800)),
        ("json", lambda: make_json(rng, 1500)),
    ]
    corpus = []
    for number in range(count):
        file_type, make = makers[number % len(makers)]
        path = folder / f"{number}.{file_type}"
        path.write_bytes(make())
        corpus.append((str(path), file_type, path.stat().st_size))
    return corpus


def run_once(corpus: list[tuple[str, str, int]], workers: int) -> float:
    """Returns seconds taken."""
    from sqlalchemy import func, select

    from app.database import Base, SessionLocal, engine
    from app.messaging import create_producer
    from app.models import Document, OutboxEvent
    from worker.relay import publish_batch

    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with SessionLocal() as db:
        for path, file_type, size in corpus:
            document = Document(
                filename=Path(path).name,
                file_path=path,
                file_type=file_type,
                size_bytes=size,
                sha256="0" * 64,
                status="uploaded",
            )
            db.add(document)
            db.flush()
            db.add(OutboxEvent(document_id=document.id, payload={"document_id": document.id}))
        db.commit()
        producer = create_producer()
        while publish_batch(db, producer):
            pass

    processes = [
        subprocess.Popen([sys.executable, "-m", "worker.worker"], stderr=subprocess.DEVNULL)
        for _ in range(workers)
    ]
    try:
        with SessionLocal() as db:
            while True:
                time.sleep(0.5)
                if any(p.poll() is not None for p in processes):
                    raise RuntimeError("a worker stopped early")
                done = db.scalar(
                    select(func.count()).select_from(Document).where(Document.status == "completed")
                )
                failed = db.scalar(
                    select(func.count()).select_from(Document).where(Document.status == "failed")
                )
                if failed:
                    raise RuntimeError(f"{failed} documents failed")
                if done == len(corpus):
                    break
                db.rollback()
            first, last = db.execute(
                select(func.min(Document.started_at), func.max(Document.processed_at))
            ).one()
            return (last - first).total_seconds()
    finally:
        for process in processes:
            process.terminate()
        for process in processes:
            process.wait(30)


def _parse(item: tuple[str, str, int]) -> int:
    from worker.chunker import chunk_text
    from worker.extractors import extract_text

    return len(chunk_text(extract_text(item[0], item[1]), 1000, 150))


def parsing_only(corpus: list[tuple[str, str, int]], processes: int) -> float:
    """Returns documents per second."""
    with multiprocessing.get_context("spawn").Pool(processes) as pool:
        pool.map(_parse, corpus[: processes * 8], chunksize=1)  # imports are done after this
        start = time.perf_counter()
        for _ in pool.imap_unordered(_parse, corpus):
            pass
        return len(corpus) / (time.perf_counter() - start)


def child(arguments: argparse.Namespace) -> None:
    corpus = [tuple(item) for item in json.loads(Path(arguments.corpus).read_text())]
    from app.messaging import create_topics

    create_topics()
    print(run_once(corpus, arguments.workers[0]))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--documents", type=int, default=400)
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4, 8])
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--corpus", help=argparse.SUPPRESS)
    arguments = parser.parse_args()

    if not os.getenv("DATABASE_URL", "").endswith("_bench"):
        parser.error("the database name in DATABASE_URL must end with _bench")
    if arguments.corpus:
        return child(arguments)

    results = []
    with tempfile.TemporaryDirectory() as folder:
        corpus = write_corpus(Path(folder), arguments.documents)
        megabytes = sum(size for *_, size in corpus) / 1024**2
        listing = Path(folder) / "corpus.json"
        listing.write_text(json.dumps(corpus))
        print(f"{len(corpus)} documents, {megabytes:.1f} MB, {os.cpu_count()} CPU cores\n")
        print("| Workers | Documents/s | Speedup | Parsing only | Speedup |")
        print("| --- | --- | --- | --- | --- |")
        for workers in arguments.workers:
            rates = []
            for _ in range(arguments.repeat):
                # A new process for each run, so settings pick up that run's own topics.
                run = uuid.uuid4().hex[:8]
                env = os.environ | {
                    "KAFKA_DOCUMENT_TOPIC": f"bench-{run}",
                    "KAFKA_DEAD_LETTER_TOPIC": f"bench-failed-{run}",
                    "KAFKA_CONSUMER_GROUP": f"bench-{run}",
                }
                command = [sys.executable, "-m", "benchmarks.run", "--corpus", str(listing)]
                output = subprocess.run(
                    [*command, "--workers", str(workers)],
                    env=env,
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout
                rates.append(len(corpus) / float(output.split()[-1]))
            rate = statistics.median(rates)
            control = statistics.median(
                parsing_only(corpus, workers) for _ in range(arguments.repeat)
            )
            results.append(
                {
                    "workers": workers,
                    "documents_per_second": round(rate, 2),
                    "parsing_only_per_second": round(control, 2),
                }
            )
            speedup = rate / results[0]["documents_per_second"]
            ceiling = control / results[0]["parsing_only_per_second"]
            print(
                f"| {workers} | {rate:.1f} | {speedup:.1f}x | {control:.1f} | {ceiling:.1f}x |",
                flush=True,
            )

    if arguments.output:
        report = {
            "documents": len(corpus),
            "megabytes": round(megabytes, 1),
            "cpu_cores": os.cpu_count(),
            "python": platform.python_version(),
            "repeat": arguments.repeat,
            "results": results,
        }
        arguments.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
