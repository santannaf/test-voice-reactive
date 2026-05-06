package santannaf.demo.testvoicereactive.voice.usecases;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import santannaf.demo.testvoicereactive.voice.entities.SearchParams;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@Service
public class KnowledgeToolProcessor {

    public static final String SEARCH_KNOWLEDGE = "search_knowledge";

    private static final Logger log = LoggerFactory.getLogger(KnowledgeToolProcessor.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final SearchKnowledgeUseCase searchUseCase;

    public KnowledgeToolProcessor(SearchKnowledgeUseCase searchUseCase) {
        this.searchUseCase = searchUseCase;
    }

    public Mono<ToolExecution> handle(String toolCallId, String toolName, String parametersJson) {
        log.info("KNOWLEDGE_TOOL_CALL_RECEIVED toolName={} toolCallId={} parameters={}",
                toolName, toolCallId, parametersJson);

        if (!SEARCH_KNOWLEDGE.equals(toolName)) {
            return Mono.just(error(toolCallId, toolName, "Unknown tool: " + toolName));
        }

        var query = parseQuery(parametersJson);
        if (query == null || query.isBlank()) {
            return Mono.just(error(toolCallId, toolName, "query is required"));
        }

        var params = parseParams(parametersJson);

        return searchUseCase.search(query, params)
                .map(outcome -> success(toolCallId, toolName, buildResultJson(outcome)))
                .onErrorResume(throwable -> {
                    log.error("KNOWLEDGE_TOOL_ERROR toolName={} toolCallId={} message={}",
                            toolName, toolCallId, throwable.getMessage(), throwable);
                    return Mono.just(error(toolCallId, toolName, "search_failed: " + throwable.getMessage()));
                });
    }

    private String parseQuery(String parametersJson) {
        try {
            var node = MAPPER.readTree(parametersJson == null || parametersJson.isBlank() ? "{}" : parametersJson);
            if (node.has("query")) return node.get("query").asString();
            return null;
        } catch (Exception e) {
            log.warn("KNOWLEDGE_TOOL_PARSE_ERROR message={} rawParameters={}", e.getMessage(), parametersJson);
            return null;
        }
    }

    private SearchParams parseParams(String parametersJson) {
        var defaults = searchUseCase.defaults();
        try {
            var node = MAPPER.readTree(parametersJson == null || parametersJson.isBlank() ? "{}" : parametersJson);
            int topK = node.has("top_k") ? node.get("top_k").asInt(defaults.topK()) : defaults.topK();
            double threshold = node.has("threshold") ? node.get("threshold").asDouble(defaults.threshold()) : defaults.threshold();
            int maxCtx = node.has("max_context_chars") ? node.get("max_context_chars").asInt(defaults.maxContextChars()) : defaults.maxContextChars();
            return SearchParams.of(topK, threshold, maxCtx);
        } catch (Exception e) {
            return defaults;
        }
    }

    private String buildResultJson(SearchKnowledgeUseCase.SearchOutcome outcome) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("success", true);
        root.put("query", outcome.query());
        root.put("results_count", outcome.results().size());
        if (outcome.context().isBlank()) {
            root.put("context", "");
            root.put("response_text", "Nao encontrei informacao relevante na base sobre essa pergunta.");
        } else {
            root.put("context", outcome.context());
            root.put("response_text", "Use o conteudo do campo 'context' para responder ao usuario, sem inventar dados.");
        }

        ArrayNode arr = root.putArray("matches");
        for (var r : outcome.results()) {
            ObjectNode m = MAPPER.createObjectNode();
            m.put("section", r.chunk().section());
            m.put("score", r.score());
            arr.add(m);
        }

        return root.toString();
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
