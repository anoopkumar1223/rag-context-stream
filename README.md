# RAG Context Stream

RAG Context Stream is an event-driven document indexing pipeline that keeps a
PostgreSQL-based vector store synchronized with source documents.

It uses PostgreSQL change data capture to detect inserts, updates, and deletes,
streams the changes through Apache Kafka, creates vector embeddings with
[Ollama](https://ollama.com), and stores searchable chunks in pgvector.

## How it works

```text
PostgreSQL (documents)
        |
        | logical replication / WAL
        v
Debezium (Kafka Connect)
        |
        | cdc.public.documents
        v
Apache Kafka
        |
        v
Spring Boot embedding consumer
        |
        +--> Ollama: nomic-embed-text
        |
        v
PostgreSQL + pgvector (doc_chunks)
```

1. A row is created, updated, or deleted in the `documents` table.
2. PostgreSQL publishes the change through logical replication.
3. Debezium captures the change and publishes it to `cdc.public.documents`.
4. The Spring Boot consumer reads the event.
5. The consumer:
   - chunks document content
   - adds the document title for extra context
   - generates embeddings with `nomic-embed-text`
   - replaces or removes the corresponding pgvector chunks
6. The derived chunk index stays synchronized with the source database.

This repository currently implements document ingestion and indexing. It does
not yet include an HTTP search API or an answer-generation application.

## Technology

| Component | Technology | Purpose |
|---|---|---|
| Source database | PostgreSQL 16 | Stores authoritative documents |
| Change data capture | Debezium + Kafka Connect | Reads PostgreSQL changes |
| Message broker | Apache Kafka 3.9.1 | Buffers and distributes CDC events |
| Indexing consumer | Java 21 / Spring Boot 4 | Processes changes and manages chunks |
| Embeddings | Ollama, `nomic-embed-text` | Converts text into 768-dimensional vectors |
| Vector database | PostgreSQL 16 + pgvector | Stores chunk text and embeddings |
| Database migrations | Flyway | Creates source and vector database schemas |
| Local monitoring | Kafka UI | Inspects topics, connectors, and consumer groups |

## Services

The Docker Compose stack exposes these local services:

| Service | Address | Description |
|---|---|---|
| Source PostgreSQL | `localhost:5432` | `docs` database |
| Vector PostgreSQL | `localhost:5433` | `vectors` database |
| Kafka | `localhost:9092` | External broker listener |
| Kafka Connect | `http://localhost:8083` | Debezium REST API |
| Kafka UI | `http://localhost:8085` | Topics and connector UI |

## Data model

### Source document

The source `documents` table contains:

- `id`
- `title`
- `content`
- `source`
- `created_at`
- `updated_at`

The table uses `REPLICA IDENTITY FULL` so update and delete events include the
full row. A trigger maintains `updated_at` on updates.

### Vector chunk

The vector database's `doc_chunks` table contains:

- `document_id`
- `chunk_index`
- `title`
- `content`
- `embedding` (`vector(768)`)
- `source_updated_at`

Chunks use the pair `(document_id, chunk_index)` as a unique key. The
embedding column uses an HNSW cosine-similarity index.

## Prerequisites

- Docker Desktop or Docker Engine with Docker Compose
- Java 21
- Ollama
- Maven Wrapper (included in `consumer-embedder`)

Pull the embedding model before starting the pipeline:

```bash
ollama pull nomic-embed-text
ollama serve
```

On macOS or Linux, Ollama normally runs at `http://localhost:11434`.

## Quick start

Start the infrastructure stack:

```bash
docker compose up -d
```

This starts PostgreSQL, pgvector, Kafka, Kafka Connect, Flyway, and Kafka UI.
Flyway creates the schemas and seeds the source database.

Start the embedding consumer with Docker Compose:

```bash
docker compose --profile app up --build -d
```

You can also run the consumer locally from the IDE or with Maven:

```bash
cd consumer-embedder
./mvnw spring-boot:run
```

When running locally, ensure Kafka and the vector database remain reachable at:

```text
Kafka:       localhost:9092
Vector DB:   localhost:5433
Ollama:      localhost:11434
```

Open Kafka UI at <http://localhost:8085> to inspect:

- `cdc.public.documents`
- Debezium connector status
- Consumer groups and lag
- Failed-record dead-letter topics

## Configuration

The Spring Boot consumer reads these environment variables:

| Variable | Default | Purpose |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka address |
| `VECTOR_DB_URL` | `jdbc:postgresql://localhost:5433/vectors` | Vector database JDBC URL |
| `VECTOR_DB_USER` | `postgres` | Vector database user |
| `VECTOR_DB_PASSWORD` | `postgres` | Vector database password |
| `OLLAMA_BASE_URL` | `http://localhost:11434` | Ollama address |

Docker Compose runs the consumer with `KAFKA_BOOTSTRAP_SERVERS=kafka:29092` and
`VECTOR_DB_URL=jdbc:postgresql://vector-db:5432/vectors`.

Chunking and Kafka retry settings are in
[`application.yaml`](consumer-embedder/src/main/resources/application.yaml).
The defaults are:

- maximum chunk size: 1000 characters
- overlap: 150 characters
- embedding dimensions: 768
- consumer concurrency: 3
- initial Kafka offset: earliest

## CDC behavior

Debezium monitors `public.documents` using PostgreSQL's `pgoutput` logical
decoding plugin and the `documents_slot` replication slot.

The connector configuration:

- captures only `public.documents`
- publishes to `cdc.public.documents`
- uses the `documents_pub` publication
- uses an initial snapshot
- unwraps Debezium envelopes into the application row
- rewrites deletes so the consumer can identify them

The consumer group is `embedding-consumer`. Processing is acknowledged per
record after the vector database operation succeeds.

### Insert or update

The consumer:

1. receives the document row
2. splits the content into overlapping chunks
3. generates 768-dimensional embeddings
4. transactionally deletes old chunks
5. inserts the replacement chunk set

Replacing chunks makes reprocessing safe when a record is delivered more than
once. This is a delete-then-insert pattern at the document level.

### Delete

A delete event, or a Kafka tombstone, provides the document ID. The consumer
deletes every matching row from `doc_chunks`.

### Failed events

The Kafka error handler retries temporary failures with exponential backoff.
After the configured retry period, it publishes the record to
`cdc.public.documents.DLT`.

## Project structure

```text
.
├── docker-compose.yml
├── infra/
│   ├── source-db/migrations/       # Source documents schema and seed data
│   ├── vector-db/migrations/       # pgvector table and indexes
│   └── connect/                    # Debezium connector configuration
└── consumer-embedder/
    ├── src/main/java/
    │   └── com/example/consumerembedder/
    │       ├── cdc/                 # Kafka listener and event models
    │       ├── chunking/            # Text splitting
    │       ├── embedding/           # Ollama embedding client
    │       ├── indexing/            # CDC-to-vector orchestration
    │       └── store/              # pgvector database operations
    └── src/main/resources/
        └── application.yaml
```

## Development

Run the consumer tests:

```bash
cd consumer-embedder
./mvnw test
```

Build the consumer container:

```bash
docker compose build embedding-consumer
```

Stop the stack:

```bash
docker compose down
```

The source, vector, and Kafka Docker volumes are preserved after `docker compose
down`. To remove all local data and restart from scratch:

```bash
docker compose down -v
```

## Limitations

This setup is designed for local development and demonstrations:

- Kafka is a single broker with replication factor 1
- Kafka and PostgreSQL use local development credentials
- Ollama runs outside Docker Compose
- no authentication or TLS is configured
- no HTTP retrieval or RAG answer-generation endpoint is implemented
- no production distributed tracing or alerting is included
