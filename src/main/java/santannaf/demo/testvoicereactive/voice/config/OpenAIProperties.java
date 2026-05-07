package santannaf.demo.testvoicereactive.voice.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "test-voice.openai")
public record OpenAIProperties(
        String apiKey,
        String baseUrl,
        String embeddingModel,
        int embeddingDimensions,
        String chatModel
) {
    public boolean notConfigured() {
        return apiKey == null || apiKey.isBlank();
    }
}
