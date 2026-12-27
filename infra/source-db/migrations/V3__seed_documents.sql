INSERT INTO documents (title, content, source) VALUES
(
  'Reliable Change Data Capture with PostgreSQL and Kafka',
  $$Change data capture (CDC) makes database changes available to downstream systems as they happen, rather than relying on scheduled exports or repeated queries. In this pipeline, PostgreSQL is the source of truth, Debezium reads committed changes from PostgreSQL logical replication, and Kafka distributes those changes to consumers. This separates the application that writes data from the systems that search, analyze, or transform it.

PostgreSQL records changes in its write-ahead log (WAL). Logical replication decodes relevant WAL records into row-level events. A replication slot tracks how far a consumer has read, allowing Debezium to resume after a restart. The slot is valuable for recovery, but it also means PostgreSQL may retain WAL until the consumer advances. Operators should monitor slot activity and retained WAL, especially if a connector is stopped for a long time.

A publication controls which tables are available for logical replication. A replication slot tracks the consumer's position in the change stream. These are related but distinct PostgreSQL objects: the publication selects data, while the slot preserves progress. In this example, a publication named documents_pub exposes the documents table, and Debezium uses a slot named documents_slot with PostgreSQL's pgoutput plugin.

Debezium converts database changes into Kafka records. A record key commonly contains the document ID, which lets consumers identify which entity changed. The record value contains the new row for inserts and updates, or information indicating a deletion. An initial snapshot can emit the rows that already exist before the connector begins streaming new changes. After the snapshot, the connector continues reading the WAL so later inserts, updates, and deletes are delivered as events.

Kafka Connect runs and manages the connector. Its configuration topic stores connector definitions, its offset topic stores source progress, and its status topic tracks connector and task state. These are internal topics, not application data topics. Debezium writes document events to a separate topic derived from the configured topic prefix and source table, such as cdc.public.documents.

Reliable CDC depends on preserving the relationship between database state and consumer progress. Kafka Connect stores source offsets so the connector can resume from a known position. Consumers should still be designed for at-least-once delivery: the same event may be processed again after a failure. Idempotent processing makes replay safe. For example, a consumer can replace all indexed chunks for a document rather than blindly appending duplicate chunks.

Schema and lifecycle changes also need attention. Adding a captured table may require updating the PostgreSQL publication and connector table filters. Renaming a column can affect downstream consumers that expect the previous field name. Deleting a document must remove its indexed chunks, not merely ignore the delete event. Monitoring should cover connector health, replication-slot lag, Kafka topic traffic, consumer lag, and failures in downstream processing. Together, these practices make CDC a dependable foundation for search indexes and other derived data.$$,
  'seed'
),
(
  'How Retrieval-Augmented Generation Uses Document Search',
  $$Retrieval-augmented generation (RAG) combines a search system with a language model. Instead of asking a model to answer only from its training data, an application first retrieves relevant passages from a collection of documents and includes those passages in the model's prompt. This can make answers more relevant to private or frequently updated information, while giving the model evidence to use when composing a response.

A typical ingestion pipeline begins when a document is created or changed. The system normalizes its text and splits it into smaller chunks. Chunking matters because an entire book or long report may exceed the model's input limits, and a single embedding for a very large document may blur together unrelated topics. Chunks should be large enough to preserve meaning but small enough to retrieve a focused passage. A little overlap between adjacent chunks helps keep context that falls near a boundary.

An embedding model converts each text chunk into a numeric vector. Texts with related meanings tend to have vectors that are close under a similarity measure such as cosine similarity. A vector database stores the vector together with useful metadata, such as the document ID, title, chunk number, and original text. The original text is essential: the vector helps locate relevant material, but the language model needs readable passages as context.

At query time, the application embeds the user's question using the same embedding model and searches for nearby document vectors. It may retrieve the top few chunks, filter by metadata, or combine vector search with keyword matching. The retrieved passages are then placed into a prompt alongside instructions to answer from the supplied evidence. A useful system can also return source titles or document identifiers so a person can inspect where the answer came from.

RAG quality depends on more than the language model. Poorly structured source documents, repeated boilerplate, overly large chunks, or missing metadata can produce weak retrieval. If the retrieved passages do not contain the answer, the model may guess unless it is instructed to say that the evidence is insufficient. Evaluation should therefore measure retrieval and answer quality separately: did the search find the right passages, and did the model use those passages accurately?

Freshness is another important concern. If source documents change, their old vectors and chunks must be replaced or removed. A CDC pipeline can publish inserts, updates, and deletes from the source database. The indexing consumer can then recompute embeddings for updated documents and delete chunks for removed documents. Processing should be idempotent so a replayed event does not create duplicate search results.

RAG is most effective when it is treated as a complete data pipeline rather than a prompt trick. The ingestion path must preserve document identity and update semantics. The retrieval path must return relevant, readable evidence. The generation path should be clear about the limits of that evidence. Monitoring document-processing errors, embedding latency, retrieval results, and user feedback helps teams discover where the system needs improvement.$$,
  'seed'
),
(
  'Operating a Small Kafka-Based Document Indexing Pipeline',
  $$A document indexing pipeline often contains several independent services: a source database, a change-data-capture connector, a message broker, a consumer, an embedding service, and a vector database. Keeping these responsibilities separate helps each component do one job. PostgreSQL stores authoritative documents, Debezium captures changes, Kafka buffers and distributes events, the consumer creates embeddings, and the vector store supports similarity search.

Startup order is important, but a running container does not necessarily mean a service is ready. A database container may need time to accept connections, Kafka may need to initialize its broker, and Kafka Connect may be running before its REST API is healthy. Health checks and dependency conditions help orchestration wait for readiness. One-shot initialization tasks can then run after their dependencies are available, such as applying database migrations or registering a connector through the Kafka Connect REST API.

Kafka Connect's internal topics should be treated as persistent cluster state. The configuration topic contains connector configuration, the offset topic records source progress, and the status topic tracks connector and task state. Deleting these topics can lose configuration or progress information. In a local single-broker setup, replication factors are commonly set to one because no second broker exists, but that setting does not provide fault tolerance.

The application topic carries a different kind of data: document change events. A consumer group lets multiple consumer instances coordinate work across topic partitions. Within a group, a partition is assigned to one consumer at a time. Increasing the number of consumers only increases parallelism when the topic has enough partitions. A single consumer group should have a stable identifier so it can resume its committed offsets after a restart.

Failures can occur at every boundary. The source database may be unavailable, the replication slot may fall behind, Kafka may reject writes, an embedding service may time out, or a vector database transaction may fail. Retries are useful for temporary errors, but they should be bounded or observable so a permanently invalid event does not retry invisibly forever. Logs should include document IDs and operation types, while avoiding unnecessary exposure of document contents.

Reprocessing is a normal operational need. A consumer may restart before committing an offset, causing an event to be delivered again. The indexing operation should therefore be idempotent: for an update, remove the document's old chunks and insert the new set as one transaction. For a deletion, remove all chunks associated with that document ID. This keeps the vector index aligned with the source even when events are replayed.

Useful health checks go beyond whether containers are running. Monitor Kafka Connect connector and task state, consumer-group lag, database connection failures, replication-slot activity, embedding request latency, and the number of indexed chunks. A small local pipeline may not need elaborate alerting, but these measurements make it much easier to diagnose a system that appears healthy while its search results are stale.$$,
  'seed'
),
(
  'This Project: RAG Context Stream Architecture',
  $$RAG Context Stream is a local, event-driven Retrieval-Augmented Generation (RAG) demonstration project. Its purpose is to keep a searchable vector index synchronized with PostgreSQL documents through database change data capture instead of periodically reprocessing the whole database. The repository combines PostgreSQL, Debezium, Apache Kafka, Java 21 with Spring Boot, Ollama, pgvector, Docker Compose, and Flyway.

The system has two PostgreSQL databases. The source database named docs at host port 5432 is the authoritative document store. It contains the documents table. The vector database named vectors at host port 5433 is the derived search store. It contains doc_chunks and 768-dimensional embeddings. The source database and vector database must be kept logically separate: documents is the source of truth, while doc_chunks is disposable derived data that can be rebuilt from CDC events.

Docker Compose runs PostgreSQL 16 for the source, pgvector for the vector database, Flyway migrations for both databases, Apache Kafka in KRaft mode, Kafka Connect with Debezium, Kafka UI, and an optional Spring Boot embedding consumer. Kafka uses internal listener kafka:29092 for containers and external listener localhost:9092 for applications running on the host.

The Debezium documents-source connector reads the source database's PostgreSQL logical replication stream and publishes transformed change records to cdc.public.documents. The Spring Boot embedding-consumer service listens to that topic. For inserts and updates, it removes the document's previous chunks, chunks the current title and content, requests embeddings from Ollama, and inserts the replacement chunks into pgvector. For deletes, it deletes every chunk associated with the document ID.

The project is an ingestion and indexing pipeline, not a complete chat application. It does not currently expose an HTTP query or answer-generation endpoint. Retrieval data can be inspected directly in the vector database or through future application code. The comment in application.yaml identifies Phase 2 as the planned point for search queries using nomic-embed-text's search_query prefix.$$,
  'project'
),
(
  'RAG Context Stream: End-to-End Document Change Flow',
  $$A document begins in the source PostgreSQL docs database in the documents table. The table stores id, title, content, source, created_at, and updated_at. V1__create_table_documents.sql enables REPLICA IDENTITY FULL so Debezium can receive the old full row for update and delete operations. A trigger named documents_set_updated_at automatically changes updated_at before every update.

The source database is configured with wal_level=logical. V2__debezium_access.sql creates a least-privilege role named debezium with replication access and SELECT permission on documents. The migration also creates publication documents_pub for the documents table. The Debezium connector uses pgoutput, database hostname source-db, and replication slot documents_slot. It captures only public.documents. Snapshot mode is initial, so a new first run emits existing rows and then continues streaming live WAL changes.

The Kafka topic is cdc.public.documents. It is built from topic.prefix cdc, the public schema, and the documents table. The connector uses JSON key and value converters with schemas disabled. It applies the ExtractNewRecordState transform so a normal application receives the row rather than Debezium's raw envelope. The transform adds __op (c, u, d, or r), __source_ts_ms, and, for delete events rewritten as records, __deleted=true.

The Spring Boot listener in DocumentChangeListener listens to app.topic cdc.public.documents using Kafka consumer group embedding-consumer. It reads each ConsumerRecord, verifies that the document id is present, handles delete events, and otherwise sends the event to DocumentIndexer.

DocumentIndexer chunks the content, prepends the document title to each chunk before embedding, calls Ollama's batch embed API, and asks ChunkRepository to replace the old chunks. ChunkRepository performs delete and insert work in a database transaction. This makes processing idempotent: reprocessing an insert or update removes all existing chunks for that document ID and writes the new set. A delete removes all chunks for the ID. Kafka records are acknowledged after successful processing, so replay after a failure can safely repeat replacement or deletion logic.$$,
  'project'
),
(
  'RAG Context Stream: Chunking, Ollama Embeddings, and pgvector',
  $$The Java TextChunker converts document content into searchable passages. Its default configuration is 1000 characters per chunk with 150 characters of overlap. The chunker strips surrounding whitespace and prefers paragraph breaks for cuts, then sentence endings, line breaks, and spaces. It deliberately avoids splitting a word and falls back to a hard character cut only when no better boundary exists. Paragraph separation and overlap help preserve context near chunk boundaries.

Before embedding, DocumentIndexer combines a title and chunk as title followed by two newline characters and the chunk. This gives nomic-embed-text some document-level context. OllamaEmbeddingClient calls POST /api/embed on the configured Ollama server. It sends nomic-embed-text by default, with the search_document: task prefix for each ingestion text. Its batch response must contain one embedding for every input and each vector must have 768 dimensions.

The default Ollama base URL is http://localhost:11434 when running Spring Boot on the host, or http://host.docker.internal:11434 for the Docker Compose app service. Ollama must be running outside the Compose stack in the current configuration. The 60-second HTTP timeout and virtual threads in Spring Boot allow embedding calls to be handled without tying up an ordinary thread.

The vector database migration creates the vector extension and doc_chunks table. Each row contains document_id, chunk_index, title, content, a vector(768) embedding, and source_updated_at. document_id plus chunk_index is unique. An index exists for document_id, and an HNSW cosine-similarity index exists for embeddings using vector_cosine_ops.

The replacement operation stores each chunk with a title and 768-dimensional PGvector value. It is designed around at-least-once Kafka delivery: the delete-and-insert transaction recreates a document's chunk set using stable chunk indices. An empty or blank document content causes the indexer to remove existing chunks without generating embeddings. The project stores readable chunk text and source metadata alongside vectors, not only numeric vectors.$$,
  'project'
),
(
  'RAG Context Stream: Docker Services and Local Commands',
  $$Run the complete infrastructure and optional Java app from the repository root with Docker Compose. docker compose up starts the core stack. docker compose --profile app up --build starts the infrastructure plus the embedding-consumer container. Kafka UI is available at http://localhost:8085. Kafka Connect's REST API is available at http://localhost:8083. The source PostgreSQL database is exposed at localhost:5432, and the vector PostgreSQL database is exposed at localhost:5433.

The source-db container is PostgreSQL 16 with logical decoding enabled. It is database docs, user postgres, password postgres. Flyway applies infra/source-db/migrations to create documents, the update trigger, the Debezium role, the publication, and seed records. The vector-db container runs pgvector/pgvector:pg16 with database vectors and the same local postgres credentials. Vector-db-migrate applies infra/vector-db/migrations.

Kafka is a single-node Apache Kafka 3.9.1 broker in KRaft mode, so no Zookeeper container is used. Kafka internal communication uses kafka:29092 and host access uses localhost:9092. Kafka stores internal state for Connect in _connect_configs, _connect_offsets, and _connect_statuses. Internal-topic replication factors are one for this single-broker development environment and do not provide fault tolerance.

Connect runs the Debezium PostgreSQL 3.0 image and registers or updates documents-source through connect-init using an idempotent PUT request. Kafka UI connects to the broker and Connect REST API for topic, message, connector, and consumer-group inspection.

The embedding consumer can run as a Docker profile or in an IDE. Spring application name is embedding-consumer, virtual threads are enabled, Kafka consumer group is embedding-consumer, auto-offset-reset is earliest, max-poll-records is 50, and listener concurrency is 3. Kafka is assumed to have three partitions. Record acknowledgments commit after each successfully processed record.

Useful verification steps are to add or update a row in the source documents table, observe cdc.public.documents in Kafka UI or from a Kafka client, and inspect doc_chunks in the vector database. A delete should be visible as a delete event and should remove matching doc_chunks rows. Connector status, the replication slot, consumer lag, and Ollama availability are the primary health boundaries when indexing stops working.$$,
  'project'
),
(
  'RAG Context Stream: Source Schema, Connector Configuration, and Operations',
  $$The documents table is the source entity for this project. It has id BIGSERIAL, title TEXT, content TEXT, source TEXT, created_at TIMESTAMPTZ, and updated_at TIMESTAMPTZ. Titles and content are required. The documents_set_updated_at trigger updates updated_at on modifications. Replica identity full ensures update and delete CDC payloads contain enough old-row information.

The Debezium role has only replication and SELECT privileges for the documents table. This is intentional least-privilege access. Publication documents_pub exposes only documents. Replication slot documents_slot preserves Debezium's source position. Operators should monitor retained WAL: stopping the connector or allowing consumer failures can leave changes unconsumed and allow PostgreSQL to retain WAL for the slot.

The connector configuration in infra/connect/documents-source.json sets tasks.max to 1, plugin.name to pgoutput, database credentials for source-db and docs, table.include.list to public.documents, publication.autocreate.mode disabled, and snapshot.mode initial. The key and value converters serialize plain JSON without schemas. The unwrap transform rewrites the Debezium envelope for application-friendly values and rewrites deletes with __deleted=true.

Flyway migrations are ordered V1 for documents, V2 for Debezium access and publication, and V3 for seed records. Restarting a fully initialized stack should not reset persistent Docker volumes unless they are intentionally removed. Remove documents_slot or connector state only with an operational plan because those objects affect CDC position and WAL retention.

The Docker Compose Kafka setup is suitable for local development, not production fault tolerance. It uses a single Kafka broker and replication factor one for all managed and internal topics. There is no authentication, TLS, distributed Kafka cluster, persistent Ollama container, query API, or answer-generation layer configured in the repository.

The main recovery pattern is at-least-once replay: Kafka offsets are committed after successful processing, and ChunkRepository replaces or deletes derived chunks transactionally. Embedding generation is outside the transaction, so Ollama latency does not hold a vector database connection. If embedding or database insertion fails, the record is not acknowledged successfully and the consumer can retry or send it to the dead-letter topic according to the application's Kafka error configuration. Logs should use document IDs and operations while avoiding unnecessary raw document content.$$,
  'project'
);