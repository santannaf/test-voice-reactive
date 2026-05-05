package santannaf.demo.testvoicereactive.voice.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "test-voice.elevenlabs")
public record ElevenLabsProperties(
        String apiKey,
        String agentId,
        String signedUrlBaseUrl,
        String conversationUrl,
        String inputFormat,
        String outputFormat
) {

    public boolean configured() {
        return hasText(apiKey) && hasText(agentId);
    }

    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }
}
