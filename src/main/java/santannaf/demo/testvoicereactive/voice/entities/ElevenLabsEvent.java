package santannaf.demo.testvoicereactive.voice.entities;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

public sealed interface ElevenLabsEvent {

    ObjectMapper MAPPER = new ObjectMapper();

    record ConversationInitiationMetadata(String conversationId) implements ElevenLabsEvent {}

    record Audio(String base64) implements ElevenLabsEvent {}

    record Ping(int eventId) implements ElevenLabsEvent {}

    record UserTranscript(String text) implements ElevenLabsEvent {}

    record AgentResponse(String text) implements ElevenLabsEvent {}

    record ClientToolCall(String toolCallId, String toolName, String parametersJson, String rawJson) implements ElevenLabsEvent {}

    record ClientToolResult(String toolCallId, String toolName, String resultJson, boolean error) implements ElevenLabsEvent {}

    record Interruption() implements ElevenLabsEvent {}

    record AgentResponseDone() implements ElevenLabsEvent {}

    record ErrorEvent(String message) implements ElevenLabsEvent {}

    record Unknown(String type, String rawJson) implements ElevenLabsEvent {}

    static ElevenLabsEvent fromJson(String json) {
        try {
            JsonNode node = MAPPER.readTree(json);
            var type = node.has("type") ? node.get("type").asString() : "no-type";
            return switch (type) {
                case "conversation_initiation_metadata" -> new ConversationInitiationMetadata(
                        text(nested(node, "conversation_initiation_metadata_event"), "conversation_id", "")
                );
                case "audio" -> new Audio(text(nested(node, "audio_event"), "audio_base_64", ""));
                case "ping" -> new Ping(integer(nested(node, "ping_event"), "event_id", 0));
                case "user_transcript" -> new UserTranscript(
                        text(nested(node, "user_transcription_event"), "user_transcript", "")
                );
                case "agent_response" -> new AgentResponse(
                        text(nested(node, "agent_response_event"), "agent_response", "")
                );
                case "client_tool_call" -> {
                    var event = nested(node, "client_tool_call");
                    yield new ClientToolCall(
                            text(event, "tool_call_id", ""),
                            text(event, "tool_name", ""),
                            event.has("parameters") ? event.get("parameters").toString() : "{}",
                            json
                    );
                }
                case "interruption" -> new Interruption();
                case "agent_response_done" -> new AgentResponseDone();
                default -> new Unknown(type, json);
            };
        } catch (Exception e) {
            return new ErrorEvent("Failed to parse ElevenLabs event: " + e.getMessage());
        }
    }

    default String toBrowserJson() {
        try {
            ObjectNode node = MAPPER.createObjectNode();
            switch (this) {
                case ConversationInitiationMetadata event -> {
                    node.put("type", "ready");
                    node.put("conversationId", event.conversationId());
                }
                case Audio event -> {
                    node.put("type", "audio");
                    node.put("audio", event.base64());
                }
                case Ping event -> {
                    node.put("type", "ping");
                    node.put("eventId", event.eventId());
                }
                case UserTranscript event -> {
                    node.put("type", "user_transcript");
                    node.put("text", event.text());
                }
                case AgentResponse event -> {
                    node.put("type", "agent_response");
                    node.put("text", event.text());
                }
                case ClientToolCall event -> {
                    node.put("type", "client_tool_call");
                    node.put("toolCallId", event.toolCallId());
                    node.put("toolName", event.toolName());
                    node.put("parameters", event.parametersJson());
                    node.put("raw", event.rawJson());
                }
                case ClientToolResult event -> {
                    node.put("type", "client_tool_result");
                    node.put("toolCallId", event.toolCallId());
                    node.put("toolName", event.toolName());
                    node.put("result", event.resultJson());
                    node.put("error", event.error());
                }
                case Interruption ignored -> node.put("type", "interruption");
                case AgentResponseDone ignored -> node.put("type", "agent_response_done");
                case ErrorEvent event -> {
                    node.put("type", "error");
                    node.put("message", event.message());
                }
                case Unknown event -> {
                    node.put("type", "unknown");
                    node.put("eventType", event.type());
                    node.put("raw", event.rawJson());
                }
            }
            return node.toString();
        } catch (Exception e) {
            return "{\"type\":\"error\",\"message\":\"Failed to serialize browser event\"}";
        }
    }

    private static JsonNode nested(JsonNode node, String field) {
        return node.has(field) && node.get(field).isObject() ? node.get(field) : MAPPER.createObjectNode();
    }

    private static String text(JsonNode node, String field, String fallback) {
        return node.has(field) && !node.get(field).isNull() ? node.get(field).asString() : fallback;
    }

    private static int integer(JsonNode node, String field, int fallback) {
        return node.has(field) && node.get(field).canConvertToInt() ? node.get(field).asInt() : fallback;
    }
}
