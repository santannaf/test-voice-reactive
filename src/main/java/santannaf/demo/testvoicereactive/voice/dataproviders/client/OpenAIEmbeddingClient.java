package santannaf.demo.testvoicereactive.voice.dataproviders.client;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import santannaf.demo.testvoicereactive.voice.config.OpenAIProperties;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Service
public class OpenAIEmbeddingClient {

    private static final Logger log = LoggerFactory.getLogger(OpenAIEmbeddingClient.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int QUERY_CACHE_MAX = 256;

    private final WebClient webClient;
    private final OpenAIProperties properties;
    private final Map<String, float[]> queryCache = Collections.synchronizedMap(
            new LinkedHashMap<>(QUERY_CACHE_MAX, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, float[]> eldest) {
                    return size() > QUERY_CACHE_MAX;
                }
            });

    public OpenAIEmbeddingClient(@Qualifier("openAIWebClient") WebClient openAIWebClient,
                                 OpenAIProperties properties) {
        this.webClient = openAIWebClient;
        this.properties = properties;
    }

    public Mono<float[]> embed(String input) {
        if (properties.notConfigured()) {
            return Mono.error(new IllegalStateException("OPENAI_API_KEY not configured"));
        }
        if (input == null || input.isBlank()) {
            return Mono.error(new IllegalArgumentException("input must not be blank"));
        }

        var cacheKey = input.trim().toLowerCase();
        var cached = queryCache.get(cacheKey);
        if (cached != null) {
            log.info("OPENAI_EMBED_CACHE_HIT inputLength={} cacheSize={}", input.length(), queryCache.size());
            return Mono.just(cached);
        }

        ObjectNode body = MAPPER.createObjectNode();
        body.put("model", properties.embeddingModel());
        body.put("input", input);
        body.put("dimensions", properties.embeddingDimensions());

        log.info("OPENAI_EMBED_REQUEST model={} dimensions={} inputLength={} cacheSize={}",
                properties.embeddingModel(), properties.embeddingDimensions(), input.length(), queryCache.size());

        return webClient.post()
                .uri("/v1/embeddings")
                .bodyValue(body.toString())
                .retrieve()
                .bodyToMono(String.class)
                .map(this::parseEmbedding)
                .doOnNext(vec -> {
                    queryCache.put(cacheKey, vec);
                    log.info("OPENAI_EMBED_RESPONSE dimensions={} cacheSize={}", vec.length, queryCache.size());
                })
                .doOnError(error -> log.error("OPENAI_EMBED_ERROR message={}", error.getMessage(), error));
    }

    public Mono<List<float[]>> embedBatch(List<String> inputs) {
        if (properties.notConfigured()) {
            return Mono.error(new IllegalStateException("OPENAI_API_KEY not configured"));
        }
        if (inputs == null || inputs.isEmpty()) {
            return Mono.just(List.of());
        }

        ObjectNode body = MAPPER.createObjectNode();
        body.put("model", properties.embeddingModel());
        body.put("dimensions", properties.embeddingDimensions());
        ArrayNode arr = body.putArray("input");
        inputs.forEach(arr::add);

        log.info("OPENAI_EMBED_BATCH_REQUEST model={} dimensions={} count={}",
                properties.embeddingModel(), properties.embeddingDimensions(), inputs.size());

        return webClient.post()
                .uri("/v1/embeddings")
                .bodyValue(body.toString())
                .retrieve()
                .bodyToMono(String.class)
                .map(this::parseEmbeddingBatch)
                .doOnNext(vecs -> log.info("OPENAI_EMBED_BATCH_RESPONSE count={}", vecs.size()))
                .doOnError(error -> log.error("OPENAI_EMBED_BATCH_ERROR message={}", error.getMessage(), error));
    }

    private float[] parseEmbedding(String body) {
        try {
            JsonNode root = MAPPER.readTree(body);
            JsonNode data = root.get("data");
            if (data == null || !data.isArray() || data.isEmpty()) {
                throw new IllegalStateException("OpenAI response missing data array");
            }
            JsonNode emb = data.get(0).get("embedding");
            return toFloatArray(emb);
        } catch (Exception e) {
            throw new IllegalStateException("Could not parse OpenAI embedding response: " + e.getMessage(), e);
        }
    }

    private List<float[]> parseEmbeddingBatch(String body) {
        try {
            JsonNode root = MAPPER.readTree(body);
            JsonNode data = root.get("data");
            if (data == null || !data.isArray()) {
                throw new IllegalStateException("OpenAI response missing data array");
            }
            return java.util.stream.StreamSupport.stream(data.spliterator(), false)
                    .map(item -> toFloatArray(item.get("embedding")))
                    .toList();
        } catch (Exception e) {
            throw new IllegalStateException("Could not parse OpenAI batch embedding response: " + e.getMessage(), e);
        }
    }

    private float[] toFloatArray(JsonNode node) {
        if (node == null || !node.isArray()) {
            throw new IllegalStateException("embedding field is not an array");
        }
        float[] vec = new float[node.size()];
        for (int i = 0; i < node.size(); i++) {
            vec[i] = (float) node.get(i).asDouble();
        }
        return vec;
    }
}
