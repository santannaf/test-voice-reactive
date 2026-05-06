package santannaf.demo.testvoicereactive.voice.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import santannaf.demo.testvoicereactive.voice.dataproviders.client.OpenAIEmbeddingClient;
import santannaf.demo.testvoicereactive.voice.dataproviders.repository.KnowledgeRepository;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

@Component
public class KnowledgeCacheWarmup {

    private static final Logger log = LoggerFactory.getLogger(KnowledgeCacheWarmup.class);
    private static final String EMBED_WARMUP_INPUT = "warmup keepalive";

    private final KnowledgeRepository repository;
    private final OpenAIEmbeddingClient embeddingClient;

    public KnowledgeCacheWarmup(KnowledgeRepository repository, OpenAIEmbeddingClient embeddingClient) {
        this.repository = repository;
        this.embeddingClient = embeddingClient;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void warmup() {
        log.info("KNOWLEDGE_CACHE_WARMUP_START");
        repository.reloadCache()
                .doOnError(error -> log.warn("KNOWLEDGE_CACHE_WARMUP_FAILED message={}", error.getMessage()))
                .onErrorResume(_ -> Mono.empty())
                .then(Mono.defer(this::prewarmOpenAi))
                .subscribe();
    }

    @Scheduled(fixedDelay = 90_000L, initialDelay = 90_000L)
    public void keepalivePrewarm() {
        var started = Instant.now();
        log.debug("OPENAI_PREWARM_TICK_START input={}", EMBED_WARMUP_INPUT);
        embeddingClient.embedBatch(List.of(EMBED_WARMUP_INPUT))
                .doOnSuccess(vecs -> log.info("OPENAI_PREWARM_TICK_DONE count={} elapsedMs={}",
                        vecs.size(), Duration.between(started, Instant.now()).toMillis()))
                .doOnError(error -> log.warn("OPENAI_PREWARM_TICK_FAILED message={}", error.getMessage()))
                .onErrorResume(_ -> Mono.empty())
                .subscribe();
    }

    private Mono<Void> prewarmOpenAi() {
        var started = Instant.now();
        log.info("OPENAI_PREWARM_START input={}", EMBED_WARMUP_INPUT);
        return embeddingClient.embed(EMBED_WARMUP_INPUT)
                .doOnSuccess(vec -> log.info("OPENAI_PREWARM_DONE dimensions={} elapsedMs={}",
                        vec.length, Duration.between(started, Instant.now()).toMillis()))
                .doOnError(error -> log.warn("OPENAI_PREWARM_FAILED message={}", error.getMessage()))
                .onErrorResume(_ -> Mono.empty())
                .then();
    }
}
