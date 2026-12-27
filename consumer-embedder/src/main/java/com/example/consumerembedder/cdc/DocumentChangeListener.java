package com.example.consumerembedder.cdc;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.example.consumerembedder.indexing.DocumentIndexer;

import tools.jackson.databind.json.JsonMapper;

@Component
public class DocumentChangeListener {

    private static final Logger log = LoggerFactory.getLogger(DocumentChangeListener.class);

    private final JsonMapper jsonMapper;
    private final DocumentIndexer indexer;

    public DocumentChangeListener(JsonMapper jsonMapper, DocumentIndexer indexer) {
        this.jsonMapper = jsonMapper;
        this.indexer = indexer;
    }

    @KafkaListener(topics = "${app.topic}")
    public void onMessage(ConsumerRecord<String, String> record) {
        log.debug("Received {}-{}@{} key={}", record.topic(), record.partition(), record.offset(), record.key());


        // Tombstone (null value): the row was deleted. Only the key tells us which one.
        if (record.value() == null) {
            DocumentKey key = jsonMapper.readValue(record.key(), DocumentKey.class);
            indexer.delete(requireId(key.id()));
            return;
        }

        DocumentChangeEvent event = jsonMapper.readValue(record.value(), DocumentChangeEvent.class);
        requireId(event.id());
        if (event.isDelete()) {
            indexer.delete(event.id());
        } else {
            indexer.index(event);
        }
    }

    private static long requireId(Long id) {
        if (id == null) {
            throw new IllegalArgumentException("Event has no document id");
        }
        return id;
    }
}
