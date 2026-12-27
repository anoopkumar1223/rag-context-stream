package com.example.consumerembedder.cdc;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/** Kafka record key written by Debezium: the primary key of the row, e.g. {"id":1}. */
@JsonIgnoreProperties(ignoreUnknown = true)
public record DocumentKey(Long id) {
}
