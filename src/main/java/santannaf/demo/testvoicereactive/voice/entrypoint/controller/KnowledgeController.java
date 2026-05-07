package santannaf.demo.testvoicereactive.voice.entrypoint.controller;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.MediaType;
import org.springframework.http.codec.multipart.FilePart;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RequestPart;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import santannaf.demo.testvoicereactive.voice.dataproviders.repository.KnowledgeRepository;
import santannaf.demo.testvoicereactive.voice.entities.SearchParams;
import santannaf.demo.testvoicereactive.voice.usecases.IngestKnowledgeUseCase;
import santannaf.demo.testvoicereactive.voice.usecases.SearchKnowledgeUseCase;

import java.nio.charset.StandardCharsets;
import java.util.Map;

@RestController
@RequestMapping("/api/knowledge")
public class KnowledgeController {

    private static final Logger log = LoggerFactory.getLogger(KnowledgeController.class);

    private final IngestKnowledgeUseCase ingestUseCase;
    private final SearchKnowledgeUseCase searchUseCase;
    private final KnowledgeRepository repository;

    public KnowledgeController(IngestKnowledgeUseCase ingestUseCase,
                               SearchKnowledgeUseCase searchUseCase,
                               KnowledgeRepository repository) {
        this.ingestUseCase = ingestUseCase;
        this.searchUseCase = searchUseCase;
        this.repository = repository;
    }

    @PostMapping(value = "/upload", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public Mono<Map<String, Object>> upload(@RequestPart("file") FilePart filePart) {
        var source = filePart.filename();
        log.info("KNOWLEDGE_UPLOAD_RECEIVED filename={}", source);

        return DataBufferUtils.join(filePart.content())
                .map(KnowledgeController::readAll)
                .flatMap(content -> ingestUseCase.ingest(source, content))
                .map(report -> Map.<String, Object>of(
                        "source", report.source(),
                        "insertedChunks", report.insertedChunks(),
                        "insertedParaphrases", report.insertedParaphrases(),
                        "cacheChunks", repository.distinctChunkCount(),
                        "cacheVectors", repository.snapshot().size()
                ))
                .doOnError(error -> log.error("KNOWLEDGE_UPLOAD_ERROR filename={} message={}",
                        source, error.getMessage(), error));
    }

    @GetMapping("/search")
    public Mono<Map<String, Object>> search(@RequestParam("query") String query,
                                            @RequestParam(value = "topK", required = false) Integer topK,
                                            @RequestParam(value = "threshold", required = false) Double threshold,
                                            @RequestParam(value = "maxContextChars", required = false) Integer maxContextChars) {
        var defaults = searchUseCase.defaults();
        var params = SearchParams.of(
                topK == null ? defaults.topK() : topK,
                threshold == null ? defaults.threshold() : threshold,
                maxContextChars == null ? defaults.maxContextChars() : maxContextChars
        );
        return searchUseCase.search(query, params)
                .map(outcome -> Map.of(
                        "query", outcome.query(),
                        "params", Map.of(
                                "topK", outcome.params().topK(),
                                "threshold", outcome.params().threshold(),
                                "maxContextChars", outcome.params().maxContextChars()
                        ),
                        "matches", outcome.results().stream().map(r -> Map.of(
                                "section", r.chunk().section(),
                                "score", r.score(),
                                "content", r.chunk().content()
                        )).toList(),
                        "context", outcome.context()
                ));
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        return Map.of(
                "cacheChunks", repository.distinctChunkCount(),
                "cacheVectors", repository.snapshot().size()
        );
    }

    @PostMapping("/reload")
    public Mono<Map<String, Object>> reload() {
        log.info("KNOWLEDGE_CACHE_RELOAD_TRIGGERED");
        return repository.reloadCache()
                .thenReturn(Map.of(
                        "cacheChunks", repository.distinctChunkCount(),
                        "cacheVectors", repository.snapshot().size()
                ));
    }

    private static String readAll(DataBuffer buffer) {
        try {
            byte[] bytes = new byte[buffer.readableByteCount()];
            buffer.read(bytes);
            return new String(bytes, StandardCharsets.UTF_8);
        } finally {
            DataBufferUtils.release(buffer);
        }
    }
}
