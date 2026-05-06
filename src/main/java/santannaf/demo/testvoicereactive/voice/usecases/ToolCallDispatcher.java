package santannaf.demo.testvoicereactive.voice.usecases;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

@Service
public class ToolCallDispatcher {

    private static final Logger log = LoggerFactory.getLogger(ToolCallDispatcher.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final StoryToolProcessor storyToolProcessor;
    private final KnowledgeToolProcessor knowledgeToolProcessor;

    public ToolCallDispatcher(StoryToolProcessor storyToolProcessor,
                              KnowledgeToolProcessor knowledgeToolProcessor) {
        this.storyToolProcessor = storyToolProcessor;
        this.knowledgeToolProcessor = knowledgeToolProcessor;
    }

    public Mono<Execution> dispatch(String toolCallId, String toolName, String parametersJson) {
        if (KnowledgeToolProcessor.SEARCH_KNOWLEDGE.equals(toolName)) {
            return knowledgeToolProcessor.handle(toolCallId, toolName, parametersJson)
                    .map(e -> new Execution(e.toolCallId(), e.toolName(), e.resultJson(), e.error()));
        }
        if (StoryToolProcessor.CHOOSE_MAIN_CHARACTER.equals(toolName)) {
            var e = storyToolProcessor.handle(toolCallId, toolName, parametersJson);
            return Mono.just(new Execution(e.toolCallId(), e.toolName(), e.resultJson(), e.error()));
        }

        log.warn("TOOL_DISPATCH_UNKNOWN toolName={} toolCallId={}", toolName, toolCallId);
        return Mono.just(unknown(toolCallId, toolName));
    }

    private Execution unknown(String toolCallId, String toolName) {
        ObjectNode result = MAPPER.createObjectNode();
        result.put("success", false);
        result.put("response_text", "Unknown tool: " + toolName);
        return new Execution(toolCallId, toolName, result.toString(), true);
    }

    public record Execution(String toolCallId, String toolName, String resultJson, boolean error) {}
}
