package com.example.consumerembedder.config;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("app")
public record AppProperties(String topic, Ollama ollama, Chunking chunking, Retry retry) {

    public record Ollama(String baseUrl, String model, int dimensions, String documentPrefix, Duration timeout) {
    }

    public record Chunking(int maxChars, int overlapChars) {
    }

    public record Retry(Duration initialInterval, double multiplier, Duration maxInterval, Duration maxElapsedTime) {
    }
}
