# VectorFlow AI

An event-driven document processing service. Upload a PDF, CSV, Excel or JSON file and the API answers
right away. Kafka hands the file to a pool of workers, which extract the text, cut it into overlapping
chunks and store them in PostgreSQL, ready for semantic search.

**Working today:** uploads, event streaming, parallel workers, retries, dead letters.
**Not built yet:** embeddings, semantic search, RAG, a dashboard, cloud deployment.

## How it works

```text
Client ── upload ──> FastAPI ──> file storage
                        │
                        └──> PostgreSQL: document + outbox event (one transaction)
                                              │
                                            Relay
                                              │
                                              v
                                 Kafka: document-uploaded (8 partitions)
                                    │          │          │
                                 Worker     Worker     Worker   extract, chunk
                                    │          │          │
                                    └──> PostgreSQL: chunks + status
                                    └──> Kafka: document-failed (dead letters)
```

A document moves through `uploaded`, `queued`, `processing`, and then `completed` or `failed`.

## Design decisions

**The API never talks to Kafka.** Writing to a database and to Kafka separately can leave one done and
the other not. The API saves the document and its event in one transaction (the outbox pattern), and a
relay sends the event on. When Kafka is down, uploads still succeed and events wait.

**Delivery is at least once, results are stored once.** A worker commits its Kafka offset only after the
chunks are saved, so a crash means the event arrives again. A row lock and a status check make the second
delivery a no-op, even when two workers hold the same document.

**Bad files fail fast, temporary errors are retried.** A damaged PDF will never parse, so it fails on the
first attempt with a reason. Other errors get three attempts with a growing delay. Failed documents go to
a dead letter topic, and `POST /documents/{id}/retry` puts one back in the queue.

**More workers means more speed, up to a limit.** Kafka gives each partition to one worker, so 8 partitions
allow up to 8 busy workers. Parsing is CPU work, so the number of cores is usually the first limit.

**Known limits.** Files are on a local volume, so API and workers must share it (S3 would fix that). There
is no authentication, so do not expose it publicly. Tables are created directly, without migrations. If a
worker dies between marking a document failed and sending its dead letter, that letter is not sent; the
`failed` status in the database is the source of truth.

## Run it

You need Docker.

```sh
docker compose up --build --scale worker=4
./scripts/smoke.sh
```

API docs: http://localhost:8000/docs

| Endpoint | What it does |
| --- | --- |
| `POST /documents/upload` | Accept a file and queue it |
| `GET /documents` | List documents, with `status`, `limit` and `offset` |
| `GET /documents/{id}` | One document and its status |
| `GET /documents/{id}/chunks` | The extracted text, in chunks |
| `POST /documents/{id}/retry` | Send a failed document through again |
| `GET /stats` | Number of documents in each status |
| `GET /health` | Is the API up and connected to the database? |

## Test it

```sh
pip install -r requirements-dev.txt
docker compose up -d --wait postgres kafka
docker compose exec postgres createdb -U vectorflow vectorflow_test
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 pytest
```

The tests use a real database and broker. They include killing a worker in the middle of its work and
checking that every document still finishes with no duplicate chunks.

## Measure it

```sh
docker compose exec postgres createdb -U vectorflow vectorflow_bench
DATABASE_URL=postgresql://vectorflow:vectorflow@localhost:5432/vectorflow_bench \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
python -m benchmarks.run --documents 1000 --workers 1 2 4 8
```

CI runs this on every pull request and puts the table in the job summary. The files are generated, so
treat the results as a comparison between worker counts and not as a promise for real documents.

## Next

1. Embeddings for each chunk, stored in PostgreSQL with pgvector
2. Semantic search endpoint
3. Answers with sources (RAG)
4. S3 storage and a deployed demo
