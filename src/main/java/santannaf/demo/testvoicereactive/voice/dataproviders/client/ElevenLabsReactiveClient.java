package santannaf.demo.testvoicereactive.voice.dataproviders.client;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.netty.http.client.HttpClient;
import reactor.netty.http.client.WebsocketClientSpec;
import santannaf.demo.testvoicereactive.voice.config.ElevenLabsProperties;
import santannaf.demo.testvoicereactive.voice.entities.BrowserVoiceMessage;
import santannaf.demo.testvoicereactive.voice.entities.ElevenLabsEvent;
import santannaf.demo.testvoicereactive.voice.usecases.ToolCallDispatcher;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

@Service
public class ElevenLabsReactiveClient {

    private static final Logger log = LoggerFactory.getLogger(ElevenLabsReactiveClient.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int MAX_WEBSOCKET_FRAME_BYTES = 2 * 1024 * 1024;

    private final WebClient webClient;
    private final HttpClient httpClient;
    private final ElevenLabsProperties properties;
    private final ToolCallDispatcher toolCallDispatcher;

    public ElevenLabsReactiveClient(@org.springframework.beans.factory.annotation.Qualifier("elevenLabsWebClient") WebClient elevenLabsWebClient,
                                    HttpClient elevenLabsHttpClient,
                                    ElevenLabsProperties properties,
                                    ToolCallDispatcher toolCallDispatcher) {
        this.webClient = elevenLabsWebClient;
        this.httpClient = elevenLabsHttpClient;
        this.properties = properties;
        this.toolCallDispatcher = toolCallDispatcher;
    }

    public Flux<ElevenLabsEvent> openConversation(BrowserVoiceMessage.Start start,
                                                  Flux<BrowserVoiceMessage> browserMessages) {
        // Valida configuração antes de tentar abrir o WebSocket remoto da ElevenLabs.
        log.info("ELEVENLABS_OPEN_REQUEST configured={} apiKeyPresent={} agentIdPresent={}",
                properties.configured(),
                hasText(properties.apiKey()),
                hasText(properties.agentId()));

        if (!properties.configured()) {
            log.warn("ELEVENLABS_CONFIG_MISSING apiKeyPresent={} agentIdPresent={}",
                    hasText(properties.apiKey()), hasText(properties.agentId()));
            return Flux.just(new ElevenLabsEvent.ErrorEvent(
                    "Configure ELEVENLABS_API_KEY and ELEVENLABS_AGENT_ID before opening the conversation"
            ));
        }

        return obtainWebSocketUri()
                .flatMapMany(uri -> connect(uri, start, browserMessages))
                .timeout(Duration.ofMinutes(20))
                .onErrorResume(error -> {
                    log.error("ELEVENLABS_CONVERSATION_ERROR message={}", error.getMessage(), error);
                    return Flux.just(new ElevenLabsEvent.ErrorEvent(error.getMessage()));
                });
    }

    private Flux<ElevenLabsEvent> connect(URI uri,
                                          BrowserVoiceMessage.Start start,
                                          Flux<BrowserVoiceMessage> browserMessages) {
        var pongSink = Sinks.many().multicast().<String>onBackpressureBuffer();
        var toolResultSink = Sinks.many().multicast().<String>onBackpressureBuffer();
        var openedAt = Instant.now();
        var outboundCount = new AtomicInteger();
        var inboundCount = new AtomicInteger();
        var audioOutboundCount = new AtomicInteger();
        var audioInboundCount = new AtomicInteger();
        var timings = SessionTimings.empty();

        // Primeira mensagem exigida pela ElevenLabs para iniciar a conversa.
        Flux<String> initiation = Mono.fromCallable(() -> buildInitiationJson(start)).flux();

        // Chunks PCM/base64 vindos do navegador viram user_audio_chunk para a ElevenLabs.
        Flux<String> browserAudio = browserMessages
                .takeUntil(message -> message instanceof BrowserVoiceMessage.Stop)
                .handle((message, sink) -> {
                    if (message instanceof BrowserVoiceMessage.Audio(String base64Audio) && !base64Audio.isBlank()) {
                        var index = audioOutboundCount.incrementAndGet();
                        var now = Instant.now();
                        if (timings.firstUserAudioAt().compareAndSet(null, now)) {
                            log.info("ELEVENLABS_FIRST_USER_AUDIO base64Length={}", base64Audio.length());
                        }
                        timings.lastUserAudioAt().set(now);
                        if (index <= 5 || index % 100 == 0) {
                            log.debug("ELEVENLABS_AUDIO_FROM_BROWSER audioIndex={} base64Length={}",
                                    index, base64Audio.length());
                        }
                        sink.next(buildAudioJson(base64Audio));
                    }
                });

        // Junta inicio da conversa, audio do usuário, pongs e resultados de tools no canal de saída.
        Flux<String> outboundPayloads = Flux.merge(initiation, browserAudio, pongSink.asFlux(), toolResultSink.asFlux())
                .doOnSubscribe(_ -> log.info("ELEVENLABS_OUTBOUND_SUBSCRIBED uri={}", maskUri(uri)))
                .doOnNext(payload -> {
                    var idx = outboundCount.incrementAndGet();
                    var type = payloadType(payload);
                    if ("user_audio_chunk".equals(type) || "pong".equals(type)) {
                        log.debug("ELEVENLABS_OUTBOUND_SEND index={} type={} payloadLength={}",
                                idx, type, payload.length());
                    } else {
                        log.info("ELEVENLABS_OUTBOUND_SEND index={} type={} payloadLength={}",
                                idx, type, payload.length());
                    }
                })
                .doOnComplete(() -> log.info("ELEVENLABS_OUTBOUND_COMPLETE sentCount={} audioSentCount={}",
                        outboundCount.get(), audioOutboundCount.get()))
                .doOnCancel(() -> log.warn("ELEVENLABS_OUTBOUND_CANCELLED sentCount={} audioSentCount={}",
                        outboundCount.get(), audioOutboundCount.get()))
                .doOnError(error -> log.error("ELEVENLABS_OUTBOUND_ERROR message={}", error.getMessage(), error))
                .doFinally(_ -> {
                    pongSink.tryEmitComplete();
                    toolResultSink.tryEmitComplete();
                });

        log.info("ELEVENLABS_WS_OPENING uri={}", maskUri(uri));
        log.debug("ELEVENLABS_PIPELINE_BUILD action=create_websocket_spec maxFrameBytes={}", MAX_WEBSOCKET_FRAME_BYTES);

        // Abre o WebSocket da ElevenLabs e transforma eventos remotos em objetos da aplicação.
        return httpClient.websocket(WebsocketClientSpec.builder()
                        .handlePing(true)
                        .maxFramePayloadLength(MAX_WEBSOCKET_FRAME_BYTES)
                        .build())
                .uri(uri)
                .handle((inbound, outbound) -> {
                    log.debug("ELEVENLABS_PIPELINE_HANDLE action=wire_inbound_outbound uri={}", maskUri(uri));
                    Mono<Void> send = outbound.sendString(outboundPayloads).then();
                    Flux<ElevenLabsEvent> receive = inbound.receive()
                            .asString()
                            .doOnSubscribe(_ -> log.debug("ELEVENLABS_INBOUND_SUBSCRIBED uri={}", maskUri(uri)))
                            .doOnNext(this::logInboundPayload)
                            .doOnNext(raw -> logRawInbound(raw, inboundCount))
                            .map(raw -> parseProviderEvent(raw, inboundCount))
                            .flatMap(event -> handleProviderEvent(event, pongSink, toolResultSink, timings))
                            .doOnNext(event -> logEvent(event, audioInboundCount))
                            .doOnComplete(() -> log.info("ELEVENLABS_INBOUND_COMPLETE inboundCount={} audioInboundCount={}",
                                    inboundCount.get(), audioInboundCount.get()))
                            .doOnCancel(() -> log.warn("ELEVENLABS_INBOUND_CANCELLED inboundCount={} audioInboundCount={}",
                                    inboundCount.get(), audioInboundCount.get()))
                            .doOnError(error -> log.error("ELEVENLABS_INBOUND_ERROR message={}", error.getMessage(), error));

                    return receive.mergeWith(send.thenMany(Mono.empty()));
                })
                .doOnSubscribe(_ -> log.info("ELEVENLABS_WS_SUBSCRIBED uri={}", maskUri(uri)))
                .doOnComplete(() -> log.info("ELEVENLABS_WS_COMPLETE uri={} durationMs={} inboundCount={} outboundCount={} audioIn={} audioOut={}",
                        maskUri(uri),
                        Duration.between(openedAt, Instant.now()).toMillis(),
                        inboundCount.get(),
                        outboundCount.get(),
                        audioInboundCount.get(),
                        audioOutboundCount.get()))
                .doOnCancel(() -> log.warn("ELEVENLABS_WS_CANCELLED uri={} durationMs={} inboundCount={} outboundCount={} audioIn={} audioOut={}",
                        maskUri(uri),
                        Duration.between(openedAt, Instant.now()).toMillis(),
                        inboundCount.get(),
                        outboundCount.get(),
                        audioInboundCount.get(),
                        audioOutboundCount.get()))
                .doOnError(error -> log.error("ELEVENLABS_WS_ERROR uri={} message={}",
                        maskUri(uri), error.getMessage(), error));
    }

    private Mono<URI> obtainWebSocketUri() {
        log.info("ELEVENLABS_SIGNED_URL_REQUEST baseUrl={} agentIdPresent={}",
                properties.signedUrlBaseUrl(), hasText(properties.agentId()));
        return webClient.get()
                .uri(uriBuilder -> uriBuilder
                        .path("/v1/convai/conversation/get-signed-url")
                        .queryParam("agent_id", properties.agentId())
                        .build())
                .retrieve()
                .bodyToMono(String.class)
                .doOnNext(body -> log.debug("ELEVENLABS_SIGNED_URL_RESPONSE bodyLength={} preview={}",
                        body.length(), previewPayload(body)))
                .map(this::extractSignedUrl)
                .doOnNext(uri -> log.info("ELEVENLABS_SIGNED_URL_SELECTED uri={}", maskUri(uri)))
                .onErrorResume(error -> {
                    log.warn("ELEVENLABS_SIGNED_URL_ERROR fallback=public message={}", error.getMessage(), error);
                    return Mono.just(publicConversationUri());
                });
    }

    private URI extractSignedUrl(String body) {
        try {
            JsonNode node = MAPPER.readTree(body);
            if (node.has("signed_url") && !node.get("signed_url").asString().isBlank()) {
                return URI.create(node.get("signed_url").asString());
            }
        } catch (Exception error) {
            log.warn("ELEVENLABS_SIGNED_URL_PARSE_ERROR message={}", error.getMessage(), error);
        }
        return publicConversationUri();
    }

    private URI publicConversationUri() {
        return URI.create(properties.conversationUrl() + "?agent_id=" + properties.agentId());
    }

    private String buildInitiationJson(BrowserVoiceMessage.Start ignored) {
        try {
            ObjectNode root = MAPPER.createObjectNode();
            root.put("type", "conversation_initiation_client_data");

            // Define os formatos esperados pelo navegador e pelo agente.
            Map<String, Object> tts = Map.of("agent_output_audio_format", properties.outputFormat());
            Map<String, Object> asr = Map.of("user_input_audio_format", properties.inputFormat());
            Map<String, Object> override = Map.of("tts", tts, "asr", asr);
            root.set("conversation_config_override", MAPPER.valueToTree(override));

            var json = root.toString();
            log.debug("ELEVENLABS_INITIATION_BUILT payloadLength={} preview={}",
                    json.length(), previewPayload(json));
            return json;
        } catch (Exception error) {
            throw new IllegalStateException("Could not build ElevenLabs initiation payload", error);
        }
    }

    private String buildAudioJson(String base64Audio) {
        ObjectNode node = MAPPER.createObjectNode();
        // Formato esperado pela API WebSocket da ElevenLabs para audio do usuario.
        node.put("user_audio_chunk", base64Audio);
        return node.toString();
    }

    private String buildClientToolResultJson(ToolCallDispatcher.Execution execution) {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("type", "client_tool_result");
        node.put("tool_call_id", execution.toolCallId());
        node.put("result", execution.resultJson());
        node.put("is_error", execution.error());
        return node.toString();
    }

    private String buildPongJson(int eventId) {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("type", "pong");
        node.put("event_id", eventId);
        return node.toString();
    }

    private Flux<ElevenLabsEvent> handleProviderEvent(ElevenLabsEvent event,
                                                      Sinks.Many<String> pongSink,
                                                      Sinks.Many<String> toolResultSink,
                                                      SessionTimings timings) {
        if (event instanceof ElevenLabsEvent.Ping(int eventId)) {
            log.debug("ELEVENLABS_PING_RECEIVED eventId={} action=send_pong", eventId);
            // A ElevenLabs envia ping pela propria conversa; respondemos com pong no mesmo socket.
            pongSink.tryEmitNext(buildPongJson(eventId));
            return Flux.just(event);
        }

        if (event instanceof ElevenLabsEvent.UserTranscript(String text)) {
            var now = Instant.now();
            var firstAudio = timings.firstUserAudioAt().get();
            log.info("ELEVENLABS_EVENT_USER_TRANSCRIPT text={}", text);
            if (firstAudio != null) {
                log.info("LATENCY_FIRST_AUDIO_TO_TRANSCRIPT_MS ms={}",
                        Duration.between(firstAudio, now).toMillis());
            }
            // Boundary do turn: reseta firstUserAudio/lastUserAudio/toolCall/toolResult/agentResponse e marca novo userTranscript.
            timings.firstUserAudioAt().set(null);
            timings.lastUserAudioAt().set(null);
            timings.toolCallAt().set(null);
            timings.toolResultAt().set(null);
            timings.agentResponseAt().set(null);
            timings.userTranscriptAt().set(now);
            return Flux.just(event);
        }

        if (event instanceof ElevenLabsEvent.ClientToolCall(
                String toolCallId, String toolName, String parametersJson, String rawJson
        )) {
            var receivedAt = Instant.now();
            timings.toolCallAt().set(receivedAt);
            log.debug("ELEVENLABS_TOOL_CALL_RAW_PAYLOAD payload={}", previewPayload(rawJson));
            log.info("ELEVENLABS_TOOL_CALL_RECEIVED toolName={} toolCallId={} parameters={}",
                    toolName, toolCallId, parametersJson);
            var firstAudio = timings.firstUserAudioAt().get();
            if (firstAudio != null) {
                log.info("LATENCY_AUDIO_TO_TOOL_CALL_MS toolName={} ms={}",
                        toolName, Duration.between(firstAudio, receivedAt).toMillis());
            }
            var lastAudio = timings.lastUserAudioAt().get();
            if (lastAudio != null) {
                log.info("LATENCY_VAD_TO_TOOL_CALL_MS toolName={} ms={}",
                        toolName, Duration.between(lastAudio, receivedAt).toMillis());
            }
            return toolCallDispatcher.dispatch(toolCallId, toolName, parametersJson)
                    .flatMapMany(execution -> {
                        var resolvedAt = Instant.now();
                        timings.toolResultAt().set(resolvedAt);
                        log.info("LATENCY_TOOL_DISPATCH_MS toolName={} ms={}",
                                execution.toolName(), Duration.between(receivedAt, resolvedAt).toMillis());
                        var resultPayload = buildClientToolResultJson(execution);
                        log.info("ELEVENLABS_TOOL_RESULT_ENQUEUE toolName={} toolCallId={} error={}",
                                execution.toolName(), execution.toolCallId(), execution.error());
                        log.debug("ELEVENLABS_TOOL_RESULT_PAYLOAD payload={}", previewPayload(resultPayload));
                        toolResultSink.tryEmitNext(resultPayload);
                        return Flux.just(event, new ElevenLabsEvent.ClientToolResult(
                                execution.toolCallId(),
                                execution.toolName(),
                                execution.resultJson(),
                                execution.error()
                        ));
                    });
        }

        if (event instanceof ElevenLabsEvent.AgentResponse(String text)) {
            var now = Instant.now();
            timings.agentResponseAt().set(now);
            log.info("ELEVENLABS_EVENT_AGENT_RESPONSE text={}", text);
            var toolTs = timings.toolResultAt().get();
            if (toolTs != null) {
                log.info("LATENCY_TOOL_TO_AGENT_RESPONSE_MS ms={}",
                        Duration.between(toolTs, now).toMillis());
            }
            var userTs = timings.userTranscriptAt().get();
            if (userTs != null) {
                log.info("LATENCY_USER_TO_AGENT_RESPONSE_MS ms={}",
                        Duration.between(userTs, now).toMillis());
            }
            return Flux.just(event);
        }

        return Flux.just(event);
    }

    private record SessionTimings(
            AtomicReference<Instant> firstUserAudioAt,
            AtomicReference<Instant> lastUserAudioAt,
            AtomicReference<Instant> userTranscriptAt,
            AtomicReference<Instant> toolCallAt,
            AtomicReference<Instant> toolResultAt,
            AtomicReference<Instant> agentResponseAt) {

        static SessionTimings empty() {
            return new SessionTimings(
                    new AtomicReference<>(),
                    new AtomicReference<>(),
                    new AtomicReference<>(),
                    new AtomicReference<>(),
                    new AtomicReference<>(),
                    new AtomicReference<>());
        }
    }

    private void logInboundPayload(String raw) {
        if (raw.contains("\"type\":\"audio\"") || raw.contains("\"audio_event\"")) {
            return;
        }
        if (raw.contains("\"type\":\"ping\"")) {
            return;
        }
        if (raw.contains("\"type\":\"conversation_initiation_metadata\"")) {
            logConversationInitiationMetadata(raw);
            return;
        }
        log.info("ELEVENLABS_INBOUND_RAW_PAYLOAD payload={}", previewPayload(raw));
    }

    private void logConversationInitiationMetadata(String raw) {
        log.info("ELEVENLABS_INIT_METADATA_FULL_PAYLOAD payload={}", raw);
        try {
            JsonNode root = MAPPER.readTree(raw);
            JsonNode metadata = root.path("conversation_initiation_metadata_event");
            JsonNode agent = metadata.path("agent");
            JsonNode tools = agent.path("tools");
            if (tools.isMissingNode() || tools.isNull()) {
                tools = metadata.path("tools");
            }
            if (tools.isArray()) {
                log.info("ELEVENLABS_INIT_METADATA_TOOLS_COUNT count={}", tools.size());
                tools.forEach(tool -> log.info("ELEVENLABS_INIT_METADATA_TOOL name={} type={} description={}",
                        tool.path("name").asString(""),
                        tool.path("type").asString(""),
                        tool.path("description").asString("")));
            } else {
                log.warn("ELEVENLABS_INIT_METADATA_TOOLS_ABSENT note=tools_field_not_found_in_metadata");
            }
        } catch (Exception error) {
            log.warn("ELEVENLABS_INIT_METADATA_PARSE_ERROR message={}", error.getMessage());
        }
    }

    private void logRawInbound(String raw, AtomicInteger inboundCount) {
        var index = inboundCount.incrementAndGet();
        log.debug("ELEVENLABS_PIPELINE_INBOUND action=receive_raw index={} rawLength={} payloadType={}",
                index, raw.length(), payloadType(raw));
    }

    private ElevenLabsEvent parseProviderEvent(String raw, AtomicInteger inboundCount) {
        var event = ElevenLabsEvent.fromJson(raw);
        log.debug("ELEVENLABS_PIPELINE_INBOUND action=parse_raw index={} eventType={}",
                inboundCount.get(), event.getClass().getSimpleName());
        return event;
    }

    private void logEvent(ElevenLabsEvent event, AtomicInteger audioInboundCount) {
        switch (event) {
            case ElevenLabsEvent.Audio audio -> {
                var index = audioInboundCount.incrementAndGet();
                if (index <= 5 || index % 50 == 0) {
                    log.debug("ELEVENLABS_EVENT_AUDIO audioIndex={} base64Length={}", index, audio.base64().length());
                }
            }
            case ElevenLabsEvent.Ping ping -> log.debug("ELEVENLABS_EVENT_PING eventId={}", ping.eventId());
            case ElevenLabsEvent.AgentResponse ignored -> { /* logged in handleProviderEvent */ }
            case ElevenLabsEvent.UserTranscript ignored -> { /* logged in handleProviderEvent */ }
            case ElevenLabsEvent.ClientToolCall ignored -> { /* logged in handleProviderEvent */ }
            case ElevenLabsEvent.ClientToolResult result ->
                    log.info("ELEVENLABS_EVENT_CLIENT_TOOL_RESULT_SENT toolName={} toolCallId={} error={}",
                            result.toolName(), result.toolCallId(), result.error());
            case ElevenLabsEvent.ConversationInitiationMetadata metadata ->
                    log.info("ELEVENLABS_EVENT_CONVERSATION_READY conversationId={}", metadata.conversationId());
            case ElevenLabsEvent.ErrorEvent error -> log.warn("ELEVENLABS_EVENT_ERROR message={}", error.message());
            default -> log.debug("ELEVENLABS_EVENT_OTHER type={}", event.getClass().getSimpleName());
        }
    }

    private String payloadType(String payload) {
        try {
            JsonNode node = MAPPER.readTree(payload);
            if (node.has("type")) return node.get("type").asString();
            if (node.has("user_audio_chunk")) return "user_audio_chunk";
        } catch (Exception ignored) {
        }
        return "unknown";
    }

    private String maskUri(URI uri) {
        var raw = uri.toString();
        return raw.replaceAll("conversation_signature=[^&]+", "conversation_signature=<omitted>")
                .replaceAll("agent_id=[^&]+", "agent_id=<present>");
    }

    private String previewPayload(String payload) {
        if (payload.contains("\"type\":\"audio\"") || payload.contains("\"audio_event\"")) {
            return "{\"type\":\"audio\",\"audio\":\"<base64 omitted>\"}";
        }
        var sanitized = payload
                .replaceAll("\"audio\":\"[^\"]+\"", "\"audio\":\"<base64 omitted>\"")
                .replaceAll("\"audio_base_64\":\"[^\"]+\"", "\"audio_base_64\":\"<base64 omitted>\"")
                .replaceAll("\"user_audio_chunk\":\"[^\"]+\"", "\"user_audio_chunk\":\"<base64 omitted>\"")
                .replaceAll("\"signed_url\":\"[^\"]+\"", "\"signed_url\":\"<signed url omitted>\"");
        return sanitized.length() > 700 ? sanitized.substring(0, 700) + "..." : sanitized;
    }

    private boolean hasText(String value) {
        return value != null && !value.isBlank();
    }
}
