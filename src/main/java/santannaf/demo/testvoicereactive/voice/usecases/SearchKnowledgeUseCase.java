package santannaf.demo.testvoicereactive.voice.usecases;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import santannaf.demo.testvoicereactive.voice.config.KnowledgeProperties;
import santannaf.demo.testvoicereactive.voice.dataproviders.client.OpenAIEmbeddingClient;
import santannaf.demo.testvoicereactive.voice.dataproviders.repository.KnowledgeRepository;
import santannaf.demo.testvoicereactive.voice.entities.KnowledgeChunk;
import santannaf.demo.testvoicereactive.voice.entities.KnowledgeVector;
import santannaf.demo.testvoicereactive.voice.entities.SearchParams;
import santannaf.demo.testvoicereactive.voice.entities.SearchResult;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Service
public class SearchKnowledgeUseCase {

    private static final Logger log = LoggerFactory.getLogger(SearchKnowledgeUseCase.class);
    private static final int BM25_RESCUE_RANK = 3;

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
        var bm25Pool = Math.max(params.topK() * 5, 20);

        var embedMono = embeddingClient.embed(query);
        var bm25Mono = repository.bm25Search(query, bm25Pool).collectList();

        return Mono.zip(embedMono, bm25Mono)
                .map(tuple -> {
                    var queryVec = tuple.getT1();
                    var bm25Hits = tuple.getT2();
                    var denseRanking = denseRank(snapshot, queryVec, params);
                    var fused = fuseRRF(denseRanking, bm25Hits, params, snapshot);
                    var elapsedMs = (System.nanoTime() - started) / 1_000_000.0;
                    var context = buildContext(fused, params.maxContextChars());
                    log.info("KNOWLEDGE_SEARCH_DONE query={} topK={} threshold={} returned={} elapsedMs={}",
                            query, params.topK(), params.threshold(), fused.size(), elapsedMs);
                    return new SearchOutcome(query, params, fused, context);
                });
    }

    private List<DenseHit> denseRank(List<KnowledgeVector> all, float[] queryVec, SearchParams ignored) {
        if (queryVec.length == 0) return List.of();
        var queryNorm = norm(queryVec);
        if (queryNorm == 0.0) return List.of();

        var bestPerChunk = new HashMap<Long, DenseHit>();
        var floor = properties.scoreFloor();

        for (var vec : all) {
            var emb = vec.embedding();
            if (emb == null || emb.length != queryVec.length) continue;
            var score = cosine(queryVec, emb, queryNorm);
            if (score < floor) continue;

            var current = bestPerChunk.get(vec.knowledgeId());
            if (current == null || score > current.score()) {
                bestPerChunk.put(vec.knowledgeId(), new DenseHit(vec.knowledgeId(), score, vec.kind()));
            }
        }

        var ranked = new ArrayList<>(bestPerChunk.values());
        ranked.sort((a, b) -> Double.compare(b.score(), a.score()));

        if (log.isInfoEnabled()) {
            var preview = new StringBuilder();
            for (var h : ranked) {
                if (!preview.isEmpty()) preview.append("|");
                preview.append(String.format("%.3f:%d:%s", h.score(), h.knowledgeId(), h.kind()));
            }
            log.info("KNOWLEDGE_HYBRID_DENSE floor={} entries={}", floor, preview);
        }

        return ranked;
    }

    private List<SearchResult> fuseRRF(List<DenseHit> denseRanking,
                                       List<KnowledgeRepository.BM25Hit> bm25Hits,
                                       SearchParams params,
                                       List<KnowledgeVector> snapshot) {
        var k = Math.max(1, properties.rrfK());

        var denseRankByChunk = new HashMap<Long, Integer>();
        var denseScoreByChunk = new HashMap<Long, Double>();
        for (int i = 0; i < denseRanking.size(); i++) {
            var hit = denseRanking.get(i);
            denseRankByChunk.put(hit.knowledgeId(), i + 1);
            denseScoreByChunk.put(hit.knowledgeId(), hit.score());
        }

        var bm25RankByChunk = new LinkedHashMap<Long, Integer>();
        for (int i = 0; i < bm25Hits.size(); i++) {
            bm25RankByChunk.put(bm25Hits.get(i).knowledgeId(), i + 1);
        }

        if (log.isInfoEnabled()) {
            var bm25Preview = new StringBuilder();
            for (var hit : bm25Hits) {
                if (!bm25Preview.isEmpty()) bm25Preview.append("|");
                bm25Preview.append(String.format("%.4f:%d", hit.score(), hit.knowledgeId()));
            }
            log.info("KNOWLEDGE_HYBRID_BM25 returned={} entries={}", bm25Hits.size(), bm25Preview);
        }

        var union = new HashSet<Long>();
        union.addAll(denseRankByChunk.keySet());
        union.addAll(bm25RankByChunk.keySet());

        record FusedEntry(long knowledgeId, double fusedScore, double denseScore, int bm25Rank) {}

        var fusedList = new ArrayList<FusedEntry>(union.size());
        for (var id : union) {
            var denseRank = denseRankByChunk.get(id);
            var bm25Rank = bm25RankByChunk.get(id);
            double fused = 0.0;
            if (denseRank != null) fused += 1.0 / (k + denseRank);
            if (bm25Rank != null) fused += 1.0 / (k + bm25Rank);
            fusedList.add(new FusedEntry(
                    id,
                    fused,
                    denseScoreByChunk.getOrDefault(id, 0.0),
                    bm25Rank == null ? Integer.MAX_VALUE : bm25Rank
            ));
        }

        fusedList.sort(Comparator.comparingDouble(FusedEntry::fusedScore).reversed());

        if (log.isInfoEnabled()) {
            var preview = new StringBuilder();
            for (var f : fusedList) {
                if (!preview.isEmpty()) preview.append("|");
                preview.append(String.format("%.4f:%d:dense=%.3f:bm25Rank=%d",
                        f.fusedScore(), f.knowledgeId(), f.denseScore(),
                        f.bm25Rank() == Integer.MAX_VALUE ? -1 : f.bm25Rank()));
            }
            log.info("KNOWLEDGE_HYBRID_FUSED rrfK={} entries={}", k, preview);
        }

        var originalsByChunk = buildOriginalIndex(snapshot);
        var results = new ArrayList<SearchResult>();
        for (var entry : fusedList) {
            if (results.size() >= params.topK()) break;
            var passesThreshold = entry.denseScore() >= params.threshold();
            var rescuedByBm25 = entry.bm25Rank() <= BM25_RESCUE_RANK;
            if (!passesThreshold && !rescuedByBm25) continue;

            var chunk = originalsByChunk.get(entry.knowledgeId());
            if (chunk == null) continue;
            results.add(new SearchResult(chunk, entry.denseScore()));
        }
        return results;
    }

    private Map<Long, KnowledgeChunk> buildOriginalIndex(List<KnowledgeVector> snapshot) {
        var byId = new HashMap<Long, KnowledgeChunk>();
        for (var v : snapshot) {
            if (v.kind() != KnowledgeVector.Kind.ORIGINAL) continue;
            byId.put(v.knowledgeId(), new KnowledgeChunk(
                    v.knowledgeId(),
                    v.source(),
                    v.section(),
                    v.content(),
                    v.embedding()
            ));
        }
        return byId;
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

    private record DenseHit(long knowledgeId, double score, KnowledgeVector.Kind kind) {}

    public record SearchOutcome(String query, SearchParams params, List<SearchResult> results, String context) {}
}
