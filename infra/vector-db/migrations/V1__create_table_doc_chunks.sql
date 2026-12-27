CREATE EXTENSION IF NOT EXISTS vector;


-- One row per chunk of a source document. 768 = nomic-embed-text dimensions.
CREATE TABLE doc_chunks (
   id                 BIGSERIAL PRIMARY KEY,
   document_id        BIGINT      NOT NULL,
   chunk_index        INT         NOT NULL,
   title              TEXT,
   content            TEXT        NOT NULL,
   embedding          vector(768) NOT NULL,
   source_updated_at  TIMESTAMPTZ,
   created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
   UNIQUE (document_id, chunk_index)
);


CREATE INDEX doc_chunks_document_id_idx ON doc_chunks (document_id);
CREATE INDEX doc_chunks_embedding_idx ON doc_chunks USING hnsw (embedding vector_cosine_ops);
