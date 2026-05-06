package santannaf.demo.testvoicereactive.voice.usecases;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import santannaf.demo.testvoicereactive.voice.dataproviders.client.OpenAIEmbeddingClient;
import santannaf.demo.testvoicereactive.voice.dataproviders.repository.KnowledgeRepository;

import java.util.ArrayList;
import java.util.List;

@Service
public class IngestKnowledgeUseCase {

    private static final Logger log = LoggerFactory.getLogger(IngestKnowledgeUseCase.class);

    private final KnowledgeRepository repository;
    private final OpenAIEmbeddingClient embeddingClient;

    public IngestKnowledgeUseCase(KnowledgeRepository repository,
                                  OpenAIEmbeddingClient embeddingClient) {
        this.repository = repository;
        this.embeddingClient = embeddingClient;
    }

    public Mono<IngestReport> ingest(String source, String markdown) {
        if (markdown == null || markdown.isBlank()) {
            return Mono.error(new IllegalArgumentException("markdown content is empty"));
        }
        var chunks = chunkByH2(markdown);
        if (chunks.isEmpty()) {
            return Mono.error(new IllegalArgumentException("no sections found (need ## headers)"));
        }

        log.info("KNOWLEDGE_INGEST_START source={} chunkCount={}", source, chunks.size());

        var contents = chunks.stream().map(Chunk::content).toList();

        return repository.deleteBySource(source)
                .doOnNext(removed -> log.info("KNOWLEDGE_INGEST_DELETE_PREVIOUS source={} removed={}", source, removed))
                .then(embeddingClient.embedBatch(contents))
                .flatMap(embeddings -> persistAll(source, chunks, embeddings))
                .flatMap(inserted -> repository.reloadCache().thenReturn(new IngestReport(source, inserted)));
    }

    private Mono<Integer> persistAll(String source, List<Chunk> chunks, List<float[]> embeddings) {
        if (chunks.size() != embeddings.size()) {
            return Mono.error(new IllegalStateException(
                    "chunk/embedding size mismatch chunks=" + chunks.size() + " embeddings=" + embeddings.size()));
        }
        return Flux.range(0, chunks.size())
                .concatMap(i -> repository.insert(
                        source,
                        chunks.get(i).section(),
                        chunks.get(i).content(),
                        embeddings.get(i)))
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

    public record IngestReport(String source, int insertedChunks) {}
}
