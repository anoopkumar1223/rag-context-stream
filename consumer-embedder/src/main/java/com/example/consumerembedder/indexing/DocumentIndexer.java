package com.example.consumerembedder.indexing;

import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.example.consumerembedder.cdc.DocumentChangeEvent;
import com.example.consumerembedder.chunking.TextChunker;
import com.example.consumerembedder.embedding.OllamaEmbeddingClient;
import com.example.consumerembedder.store.ChunkRepository;

/** Turns a document change into chunks + embeddings in the vector store. */
@Service
public class DocumentIndexer {

    private static final Logger log = LoggerFactory.getLogger(DocumentIndexer.class);

    private final TextChunker chunker;
    private final OllamaEmbeddingClient embeddingClient;
    private final ChunkRepository repository;

    public DocumentIndexer(TextChunker chunker, OllamaEmbeddingClient embeddingClient, ChunkRepository repository) {
        this.chunker = chunker;
        this.embeddingClient = embeddingClient;
        this.repository = repository;
    }

    public void index(DocumentChangeEvent event) {
        List<String> chunks = chunker.chunk(event.content());
        if (chunks.isEmpty()) {
            int removed = repository.deleteByDocumentId(event.id());
            log.info("Document {} has no content, removed {} chunks", event.id(), removed);
            return;
        }

        // The title is embedded with every chunk so each chunk carries its document's context.
        List<String> textsToEmbed = chunks.stream().map(chunk -> withTitle(event.title(), chunk)).toList();
        List<float[]> embeddings = embeddingClient.embedDocuments(textsToEmbed);

        // Embedding happens outside the DB transaction, so a slow Ollama call does not hold a connection.
        repository.replaceChunks(event.id(), event.title(), chunks, embeddings, event.updatedAt());
        log.info("Indexed document {} (op={}) into {} chunks", event.id(), event.op(), chunks.size());
    }

    public void delete(long documentId) {
        int removed = repository.deleteByDocumentId(documentId);
        log.info("Deleted document {}, removed {} chunks", documentId, removed);
    }

    private static String withTitle(String title, String chunk) {
        return title == null || title.isBlank() ? chunk : title + "\n\n" + chunk;
    }
}
