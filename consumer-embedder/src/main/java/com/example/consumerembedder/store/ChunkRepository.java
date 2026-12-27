package com.example.consumerembedder.store;

import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import com.pgvector.PGvector;

@Repository
public class ChunkRepository {

   private final JdbcTemplate jdbc;

   public ChunkRepository(JdbcTemplate jdbc) {
       this.jdbc = jdbc;
   }

   /**
    * Replaces all chunks of a document in one transaction. Delete-then-insert makes the
    * operation idempotent, so reprocessing the same event (at-least-once delivery) is safe.
    */
   @Transactional
   public void replaceChunks(long documentId, String title, List<String> chunks, List<float[]> embeddings,
           OffsetDateTime sourceUpdatedAt) {
       jdbc.update("DELETE FROM doc_chunks WHERE document_id = ?", documentId);

       Timestamp updatedAt = sourceUpdatedAt == null ? null : Timestamp.from(sourceUpdatedAt.toInstant());
       List<Object[]> rows = new ArrayList<>(chunks.size());
       for (int i = 0; i < chunks.size(); i++) {
           rows.add(new Object[] {documentId, i, title, chunks.get(i), new PGvector(embeddings.get(i)), updatedAt});
       }
       jdbc.batchUpdate("""
               INSERT INTO doc_chunks (document_id, chunk_index, title, content, embedding, source_updated_at)
               VALUES (?, ?, ?, ?, ?, ?)
               """, rows);
   }

   public int deleteByDocumentId(long documentId) {
       return jdbc.update("DELETE FROM doc_chunks WHERE document_id = ?", documentId);
   }
}
