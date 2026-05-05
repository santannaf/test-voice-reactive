package santannaf.demo.testvoicereactive.voice.usecases;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

@Service
public class StoryToolProcessor {

    public static final String CHOOSE_MAIN_CHARACTER = "choose_main_character";

    private static final Logger log = LoggerFactory.getLogger(StoryToolProcessor.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    // Executor local da client tool chamada pela ElevenLabs.
    public ToolExecution handle(String toolCallId, String toolName, String parametersJson) {
        log.info("STORY_TOOL_CALL_RECEIVED toolName={} toolCallId={} parameters={}",
                toolName, toolCallId, parametersJson);

        if (!CHOOSE_MAIN_CHARACTER.equals(toolName)) {
            log.warn("STORY_TOOL_UNKNOWN toolName={} toolCallId={}", toolName, toolCallId);
            return error(toolCallId, toolName, "Unknown tool: " + toolName);
        }

        var characterName = parseCharacterName(parametersJson);
        if (characterName == null || characterName.isBlank()) {
            log.warn("STORY_TOOL_INVALID toolName={} toolCallId={} reason=missing_character_name",
                    toolName, toolCallId);
            return error(toolCallId, toolName, "character_name is required");
        }

        var normalizedName = normalizeCharacterName(characterName);
        if (normalizedName.length() < 2) {
            log.warn("STORY_TOOL_INVALID toolName={} toolCallId={} reason=too_short normalizedName={}",
                    toolName, toolCallId, normalizedName);
            return error(toolCallId, toolName, "character_name must have at least 2 characters");
        }

        var result = MAPPER.createObjectNode();
        result.put("success", true);
        result.put("main_character_name", normalizedName);
        result.put("response_text", "Personagem principal definido: " + normalizedName
                + ". Continue a historia infantil usando esse nome como protagonista.");

        log.info("STORY_TOOL_SUCCESS toolName={} toolCallId={} mainCharacter={}",
                toolName, toolCallId, normalizedName);
        return success(toolCallId, toolName, result.toString());
    }

    private String parseCharacterName(String parametersJson) {
        try {
            var node = MAPPER.readTree(parametersJson == null || parametersJson.isBlank() ? "{}" : parametersJson);
            if (node.has("character_name")) return node.get("character_name").asString();
            if (node.has("name")) return node.get("name").asString();
            return null;
        } catch (Exception e) {
            log.warn("STORY_TOOL_PARSE_ERROR message={} rawParameters={}", e.getMessage(), parametersJson);
            return null;
        }
    }

    private String normalizeCharacterName(String characterName) {
        return characterName
                .trim()
                .replaceAll("\\s+", " ")
                .replaceAll("[^\\p{L}\\p{N} .'-]", "");
    }

    private ToolExecution success(String toolCallId, String toolName, String resultJson) {
        return new ToolExecution(toolCallId, toolName, resultJson, false);
    }

    private ToolExecution error(String toolCallId, String toolName, String message) {
        ObjectNode result = MAPPER.createObjectNode();
        result.put("success", false);
        result.put("response_text", message);
        return new ToolExecution(toolCallId, toolName, result.toString(), true);
    }

    public record ToolExecution(String toolCallId, String toolName, String resultJson, boolean error) {}
}
