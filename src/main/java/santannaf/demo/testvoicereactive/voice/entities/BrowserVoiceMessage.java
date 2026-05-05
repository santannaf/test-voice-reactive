package santannaf.demo.testvoicereactive.voice.entities;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

public sealed interface BrowserVoiceMessage {

    ObjectMapper MAPPER = new ObjectMapper();

    record Start() implements BrowserVoiceMessage {}

    record Audio(String base64Audio) implements BrowserVoiceMessage {}

    record Stop() implements BrowserVoiceMessage {}

    record Unknown(String type) implements BrowserVoiceMessage {}

    static BrowserVoiceMessage fromJson(String json) {
        try {
            JsonNode node = MAPPER.readTree(json);
            var type = node.has("type") ? node.get("type").asString() : "unknown";
            return switch (type) {
                case "start" -> new Start();
                case "audio" -> new Audio(text(node, "audio", ""));
                case "stop" -> new Stop();
                default -> new Unknown(type);
            };
        } catch (Exception e) {
            return new Unknown("invalid-json");
        }
    }

    private static String text(JsonNode node, String field, String fallback) {
        return node.has(field) && !node.get(field).isNull() ? node.get(field).asString() : fallback;
    }
}
