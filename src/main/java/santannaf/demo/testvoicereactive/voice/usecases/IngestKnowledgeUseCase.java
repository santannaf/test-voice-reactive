package santannaf.demo.testvoicereactive.voice.usecases;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import santannaf.demo.testvoicereactive.voice.config.KnowledgeProperties;
import santannaf.demo.testvoicereactive.voice.dataproviders.client.OpenAIChatClient;
import santannaf.demo.testvoicereactive.voice.dataproviders.client.OpenAIEmbeddingClient;
import santannaf.demo.testvoicereactive.voice.dataproviders.repository.KnowledgeRepository;

import java.util.ArrayList;
import java.util.List;

@Service
public class IngestKnowledgeUseCase {

    private static final Logger log = LoggerFactory.getLogger(IngestKnowledgeUseCase.class);

    private final KnowledgeRepository repository;
    private final OpenAIEmbeddingClient embeddingClient;
    private final OpenAIChatClient chatClient;
    private final KnowledgeProperties properties;

    public IngestKnowledgeUseCase(KnowledgeRepository repository,
                                  OpenAIEmbeddingClient embeddingClient,
                                  OpenAIChatClient chatClient,
                                  KnowledgeProperties properties) {
        this.repository = repository;
        this.embeddingClient = embeddingClient;
        this.chatClient = chatClient;
        this.properties = properties;
    }

    public Mono<IngestReport> ingest(String source, String markdown) {
        if (markdown == null || markdown.isBlank()) {
            return Mono.error(new IllegalArgumentException("markdown content is empty"));
        }
        var chunks = chunkByH2(markdown);
        if (chunks.isEmpty()) {
            return Mono.error(new IllegalArgumentException("no sections found (need ## headers)"));
        }

        var paraphrasesPerChunk = Math.max(0, properties.paraphrasesPerChunk());
        log.info("KNOWLEDGE_INGEST_START source={} chunkCount={} paraphrasesPerChunk={}",
                source, chunks.size(), paraphrasesPerChunk);

        return repository.deleteBySource(source)
                .doOnNext(removed -> log.info("KNOWLEDGE_INGEST_DELETE_PREVIOUS source={} removed={}", source, removed))
                .thenMany(Flux.fromIterable(chunks))
                .concatMap(chunk -> ingestSingleChunk(source, chunk, paraphrasesPerChunk))
                .reduce(new IngestCounters(0, 0), IngestCounters::merge)
                .flatMap(counters -> repository.reloadCache()
                        .thenReturn(new IngestReport(source, counters.chunks(), counters.paraphrases())));
    }

    private Mono<IngestCounters> ingestSingleChunk(String source, Chunk chunk, int paraphrasesPerChunk) {
        var paraphraseSource = paraphrasesPerChunk == 0
                ? Mono.just(List.<String>of())
                : chatClient.paraphrase(chunk.section(), chunk.content(), paraphrasesPerChunk)
                .onErrorResume(error -> {
                    log.warn("KNOWLEDGE_INGEST_PARAPHRASE_FAILED section={} message={}",
                            chunk.section(), error.getMessage());
                    return Mono.just(List.of());
                });

        return paraphraseSource.flatMap(paraphrases -> {
            var inputs = new ArrayList<String>(1 + paraphrases.size());
            inputs.add(chunk.content());
            inputs.addAll(paraphrases);

            return embeddingClient.embedBatch(inputs)
                    .flatMap(embeddings -> {
                        if (embeddings.isEmpty()) {
                            return Mono.error(new IllegalStateException("empty embedding batch for section " + chunk.section()));
                        }
                        var originalEmbedding = embeddings.getFirst();
                        return repository.insert(source, chunk.section(), chunk.content(), originalEmbedding)
                                .flatMap(knowledgeId -> persistParaphrases(knowledgeId, paraphrases, embeddings))
                                .map(savedParaphrases -> new IngestCounters(1, savedParaphrases));
                    });
        });
    }

    private Mono<Integer> persistParaphrases(long knowledgeId, List<String> paraphrases, List<float[]> embeddings) {
        if (paraphrases.isEmpty()) return Mono.just(0);
        if (embeddings.size() < paraphrases.size() + 1) {
            log.warn("KNOWLEDGE_INGEST_EMBEDDING_SIZE_MISMATCH knowledgeId={} paraphrases={} embeddings={}",
                    knowledgeId, paraphrases.size(), embeddings.size());
        }
        return Flux.range(0, paraphrases.size())
                .concatMap(i -> {
                    var embeddingIndex = i + 1;
                    if (embeddingIndex >= embeddings.size()) return Mono.empty();
                    return repository.insertParaphrase(knowledgeId, paraphrases.get(i), embeddings.get(embeddingIndex));
                })
                .count()
                .map(Long::intValue);
    }

    private List<Chunk> chunkByH2(String markdown) {
        var lines = markdown.split("\\r?\\n");
        var chunks = new ArrayList<Chunk>();
        String currentSection = null;
        var buffer = new StringBuilder();

        for (String line : lines) {
            if (line.startsWith("## ") && !line.startsWith("### ")) {
                flushChunk(chunks, currentSection, buffer);
                currentSection = line.substring(3).trim();
                buffer.setLength(0);
                buffer.append(line).append('\n');
            } else {
                buffer.append(line).append('\n');
            }
        }
        flushChunk(chunks, currentSection, buffer);

        return chunks.stream()
                .filter(c -> c.section() != null && !c.content().isBlank())
                .toList();
    }

    private void flushChunk(List<Chunk> target, String section, StringBuilder buffer) {
        if (section == null) return;
        var content = buffer.toString().trim();
        if (content.isEmpty()) return;
        target.add(new Chunk(section, content));
    }

    private record Chunk(String section, String content) {}

    private record IngestCounters(int chunks, int paraphrases) {
        IngestCounters merge(IngestCounters other) {
            return new IngestCounters(this.chunks + other.chunks, this.paraphrases + other.paraphrases);
        }
    }

    public record IngestReport(String source, int insertedChunks, int insertedParaphrases) {}
}
