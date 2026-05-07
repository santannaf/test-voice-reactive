package santannaf.demo.testvoicereactive.voice.dataproviders.repository;

import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import santannaf.demo.testvoicereactive.voice.entities.KnowledgeVector;

import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@Repository
public class KnowledgeRepository {

    private static final Logger log = LoggerFactory.getLogger(KnowledgeRepository.class);

    private final ConnectionFactory connectionFactory;
    private final CopyOnWriteArrayList<KnowledgeVector> cache = new CopyOnWriteArrayList<>();

    public KnowledgeRepository(ConnectionFactory connectionFactory) {
        this.connectionFactory = connectionFactory;
    }

    public Mono<Long> deleteBySource(String source) {
        return Mono.usingWhen(
                Mono.from(connectionFactory.create()),
                connection -> Mono.from(connection.createStatement(
                                        "DELETE FROM search_knowledge WHERE source = $1")
                                .bind(0, source)
                                .execute())
                        .flatMap(result -> Mono.from(result.getRowsUpdated())),
                Connection::close
        );
    }

    public Mono<Long> insert(String source, String section, String content, float[] embedding) {
        var vectorLiteral = toVectorLiteral(embedding);
        return Mono.usingWhen(
                Mono.from(connectionFactory.create()),
                connection -> Mono.from(connection.createStatement(
                                        "INSERT INTO search_knowledge (source, section, content, embedding) " +
                                                "VALUES ($1, $2, $3, CAST($4 AS vector)) RETURNING id")
                                .bind(0, source)
                                .bind(1, section == null ? "" : section)
                                .bind(2, content)
                                .bind(3, vectorLiteral)
                                .execute())
                        .flatMap(result -> Mono.from(result.map((row, meta) -> row.get(0, Long.class)))),
                Connection::close
        );
    }

    public Mono<Long> insertParaphrase(long knowledgeId, String text, float[] embedding) {
        var vectorLiteral = toVectorLiteral(embedding);
        return Mono.usingWhen(
                Mono.from(connectionFactory.create()),
                connection -> Mono.from(connection.createStatement(
                                        "INSERT INTO search_knowledge_paraphrase (knowledge_id, text, embedding) " +
                                                "VALUES ($1, $2, CAST($3 AS vector)) RETURNING id")
                                .bind(0, knowledgeId)
                                .bind(1, text)
                                .bind(2, vectorLiteral)
                                .execute())
                        .flatMap(result -> Mono.from(result.map((row, meta) -> row.get(0, Long.class)))),
                Connection::close
        );
    }

    public Flux<KnowledgeVector> loadAllVectors() {
        var sql = """
                SELECT id AS knowledge_id, source, section, content,
                       'ORIGINAL' AS kind, content AS text, embedding::text AS embedding_text
                FROM search_knowledge
                UNION ALL
                SELECT k.id AS knowledge_id, k.source, k.section, k.content,
                       'PARAPHRASE' AS kind, p.text AS text, p.embedding::text AS embedding_text
                FROM search_knowledge_paraphrase p
                JOIN search_knowledge k ON k.id = p.knowledge_id
                """;
        return Flux.usingWhen(
                Mono.from(connectionFactory.create()),
                connection -> Flux.from(connection.createStatement(sql).execute())
                        .flatMap(result -> result.map((row, meta) -> new KnowledgeVector(
                                row.get("knowledge_id", Long.class),
                                row.get("source", String.class),
                                row.get("section", String.class),
                                row.get("content", String.class),
                                KnowledgeVector.Kind.valueOf(row.get("kind", String.class)),
                                row.get("text", String.class),
                                parseVectorLiteral(row.get("embedding_text", String.class))
                        ))),
                Connection::close
        );
    }

    public Flux<BM25Hit> bm25Search(String query, int topK) {
        var sql = """
                SELECT id,
                       ts_rank_cd(content_tsv, websearch_to_tsquery('portuguese', $1)) AS score
                FROM search_knowledge
                WHERE content_tsv @@ websearch_to_tsquery('portuguese', $1)
                ORDER BY score DESC
                LIMIT $2
                """;
        return Flux.usingWhen(
                Mono.from(connectionFactory.create()),
                connection -> Flux.from(connection.createStatement(sql)
                                .bind(0, query)
                                .bind(1, topK)
                                .execute())
                        .flatMap(result -> result.map((row, meta) -> new BM25Hit(
                                row.get("id", Long.class),
                                row.get("score", Number.class).doubleValue()
                        ))),
                Connection::close
        );
    }

    public Mono<Void> reloadCache() {
        return loadAllVectors()
                .collectList()
                .doOnNext(list -> {
                    cache.clear();
                    cache.addAll(list);
                    var distinctChunks = new HashSet<Long>();
                    for (var v : list) distinctChunks.add(v.knowledgeId());
                    log.info("KNOWLEDGE_CACHE_RELOAD totalVectors={} distinctChunks={}",
                            list.size(), distinctChunks.size());
                })
                .then();
    }

    public List<KnowledgeVector> snapshot() {
        return List.copyOf(cache);
    }

    public int distinctChunkCount() {
        var ids = new HashSet<Long>();
        for (var v : cache) ids.add(v.knowledgeId());
        return ids.size();
    }

    private static String toVectorLiteral(float[] vec) {
        StringBuilder sb = new StringBuilder(vec.length * 10);
        sb.append('[');
        for (int i = 0; i < vec.length; i++) {
            if (i > 0) sb.append(',');
            sb.append(vec[i]);
        }
        sb.append(']');
        return sb.toString();
    }

    private static float[] parseVectorLiteral(String literal) {
        if (literal == null || literal.length() < 2) {
            return new float[0];
        }
        var trimmed = literal.charAt(0) == '[' && literal.charAt(literal.length() - 1) == ']'
                ? literal.substring(1, literal.length() - 1)
                : literal;
        if (trimmed.isBlank()) return new float[0];
        var parts = trimmed.split(",");
        var vec = new float[parts.length];
        for (int i = 0; i < parts.length; i++) {
            vec[i] = Float.parseFloat(parts[i].trim());
        }
        return vec;
    }

    public record BM25Hit(Long knowledgeId, double score) {}
}
