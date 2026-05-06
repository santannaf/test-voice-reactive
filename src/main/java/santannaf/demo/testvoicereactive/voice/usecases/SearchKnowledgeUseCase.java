package santannaf.demo.testvoicereactive.voice.usecases;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import santannaf.demo.testvoicereactive.voice.config.KnowledgeProperties;
import santannaf.demo.testvoicereactive.voice.dataproviders.client.OpenAIEmbeddingClient;
import santannaf.demo.testvoicereactive.voice.dataproviders.repository.KnowledgeRepository;
import santannaf.demo.testvoicereactive.voice.entities.KnowledgeChunk;
import santannaf.demo.testvoicereactive.voice.entities.SearchParams;
import santannaf.demo.testvoicereactive.voice.entities.SearchResult;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;

@Service
public class SearchKnowledgeUseCase {

    private static final Logger log = LoggerFactory.getLogger(SearchKnowledgeUseCase.class);

    private final KnowledgeRepository repository;
    private final OpenAIEmbeddingClient embeddingClient;
    private final KnowledgeProperties properties;

    public SearchKnowledgeUseCase(KnowledgeRepository repository,
                                  OpenAIEmbeddingClient embeddingClient,
                                  KnowledgeProperties properties) {
        this.repository = repository;
        this.embeddingClient = embeddingClient;
        this.properties = properties;
    }

    public SearchParams defaults() {
        return SearchParams.of(
                properties.defaultTopK(),
                properties.defaultThreshold(),
                properties.defaultMaxContextChars()
        );
    }

    public Mono<SearchOutcome> search(String query, SearchParams params) {
        if (query == null || query.isBlank()) {
            return Mono.just(new SearchOutcome(query, params, List.of(), ""));
        }
        var snapshot = repository.snapshot();
        if (snapshot.isEmpty()) {
            log.warn("KNOWLEDGE_SEARCH_EMPTY_CACHE query={}", query);
            return Mono.just(new SearchOutcome(query, params, List.of(), ""));
        }

        var started = System.nanoTime();
        return embeddingClient.embed(query)
                .map(queryVec -> rankBruteForce(snapshot, queryVec, params))
                .map(results -> {
                    var elapsedMs = (System.nanoTime() - started) / 1_000_000.0;
                    var context = buildContext(results, params.maxContextChars());
                    log.info("KNOWLEDGE_SEARCH_DONE query={} topK={} threshold={} returned={} elapsedMs={}",
                            query, params.topK(), params.threshold(), results.size(), elapsedMs);
                    return new SearchOutcome(query, params, results, context);
                });
    }

    private List<SearchResult> rankBruteForce(List<KnowledgeChunk> all, float[] queryVec, SearchParams params) {
        if (queryVec.length == 0) return List.of();
        var queryNorm = norm(queryVec);
        if (queryNorm == 0.0) return List.of();

        var rawHeap = new PriorityQueue<>(params.topK(), Comparator.comparingDouble(SearchResult::score));

        for (var chunk : all) {
            var emb = chunk.embedding();
            if (emb == null || emb.length != queryVec.length) continue;
            var score = cosine(queryVec, emb, queryNorm);

            if (rawHeap.size() < params.topK()) {
                rawHeap.offer(new SearchResult(chunk, score));
            } else if (rawHeap.peek() != null && rawHeap.peek().score() < score) {
                rawHeap.poll();
                rawHeap.offer(new SearchResult(chunk, score));
            }
        }

        var rankedRaw = new ArrayList<>(rawHeap);
        rankedRaw.sort((a, b) -> Double.compare(b.score(), a.score()));

        if (log.isInfoEnabled()) {
            var preview = new StringBuilder();
            for (var r : rankedRaw) {
                if (!preview.isEmpty()) preview.append("|");
                preview.append(String.format("%.3f:%s", r.score(), r.chunk().section()));
            }
            log.info("KNOWLEDGE_SEARCH_TOPK_RAW threshold={} entries={}", params.threshold(), preview);
        }

        return rankedRaw.stream()
                .filter(r -> r.score() >= params.threshold())
                .toList();
    }

    private static double cosine(float[] q, float[] v, double qNorm) {
        double dot = 0.0;
        double vSq = 0.0;
        for (int i = 0; i < q.length; i++) {
            dot += q[i] * v[i];
            vSq += v[i] * v[i];
        }
        var denom = qNorm * Math.sqrt(vSq);
        return denom == 0.0 ? 0.0 : dot / denom;
    }

    private static double norm(float[] v) {
        double sq = 0.0;
        for (float f : v) sq += f * f;
        return Math.sqrt(sq);
    }

    private static String buildContext(List<SearchResult> results, int maxChars) {
        if (results.isEmpty()) return "";
        var sb = new StringBuilder();
        for (var r : results) {
            var entry = "[score=" + String.format("%.3f", r.score()) + " section=" + r.chunk().section() + "]\n"
                    + r.chunk().content() + "\n\n";
            if (sb.length() + entry.length() > maxChars) {
                var remaining = maxChars - sb.length();
                if (remaining > 50) {
                    sb.append(entry, 0, remaining);
                }
                break;
            }
            sb.append(entry);
        }
        return sb.toString().trim();
    }

    public record SearchOutcome(String query, SearchParams params, List<SearchResult> results, String context) {}
}
