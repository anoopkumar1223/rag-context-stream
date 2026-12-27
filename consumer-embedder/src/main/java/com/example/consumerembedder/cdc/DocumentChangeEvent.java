package com.example.consumerembedder.cdc;

import java.time.OffsetDateTime;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * A row of {@code documents} as emitted by Debezium after the ExtractNewRecordState transform.
 * The {@code __} fields are added by the transform: {@code __op} is c (create), u (update),
 * d (delete) or r (snapshot read); {@code __deleted} is "true" for deletes.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record DocumentChangeEvent(
        Long id,
        String title,
        String content,
        String source,
        @JsonProperty("updated_at") OffsetDateTime updatedAt,
        @JsonProperty("__op") String op,
        @JsonProperty("__deleted") String deleted,
        @JsonProperty("__source_ts_ms") Long sourceTsMs) {

    public boolean isDelete() {
        return "true".equals(deleted) || "d".equals(op);
    }
}
