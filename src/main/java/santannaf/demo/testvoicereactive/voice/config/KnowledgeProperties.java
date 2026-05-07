package santannaf.demo.testvoicereactive.voice.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "test-voice.knowledge")
public record KnowledgeProperties(
        int defaultTopK,
        double defaultThreshold,
        int defaultMaxContextChars,
        double scoreFloor,
        int paraphrasesPerChunk,
        int rrfK
) {
}
