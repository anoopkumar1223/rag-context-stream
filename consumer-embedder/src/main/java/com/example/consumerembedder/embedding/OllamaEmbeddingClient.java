package com.example.consumerembedder.embedding;

import java.net.http.HttpClient;
import java.util.List;

import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import com.example.consumerembedder.config.AppProperties;

/** Calls Ollama's {@code POST /api/embed}, which embeds a batch of inputs in one request. */
@Component
public class OllamaEmbeddingClient {

    private final RestClient restClient;
    private final AppProperties.Ollama config;

    public OllamaEmbeddingClient(RestClient.Builder builder, AppProperties props) {
        this.config = props.ollama();
        var httpClient = HttpClient.newBuilder().connectTimeout(config.timeout()).build();
        var requestFactory = new JdkClientHttpRequestFactory(httpClient);
        requestFactory.setReadTimeout(config.timeout());
        this.restClient = builder.baseUrl(config.baseUrl()).requestFactory(requestFactory).build();
    }

    /** Returns one embedding per input, in the same order. */
    public List<float[]> embedDocuments(List<String> texts) {
        if (texts.isEmpty()) {
            return List.of();
        }
        List<String> inputs = texts.stream().map(t -> config.documentPrefix() + t).toList();

        EmbedResponse response = restClient.post()
                .uri("/api/embed")
                .body(new EmbedRequest(config.model(), inputs))
                .retrieve()
                .body(EmbedResponse.class);

        if (response == null || response.embeddings() == null || response.embeddings().size() != texts.size()) {
            throw new IllegalStateException("Ollama returned an unexpected number of embeddings");
        }
        for (float[] embedding : response.embeddings()) {
            if (embedding.length != config.dimensions()) {
                throw new IllegalStateException("Expected " + config.dimensions() + " dimensions from model "
                        + config.model() + " but got " + embedding.length);
            }
        }
        return response.embeddings();
    }

    record EmbedRequest(String model, List<String> input) {
    }

    record EmbedResponse(String model, List<float[]> embeddings) {
    }
}
