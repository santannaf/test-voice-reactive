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
import santannaf.demo.testvoicereactive.voice.usecases.StoryToolProcessor;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

@Service
public class ElevenLabsReactiveClient {

    private static final Logger log = LoggerFactory.getLogger(ElevenLabsReactiveClient.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int MAX_WEBSOCKET_FRAME_BYTES = 2 * 1024 * 1024;

    private final WebClient webClient;
    private final HttpClient httpClient;
    private final ElevenLabsProperties properties;
    private final StoryToolProcessor storyToolProcessor;

    public ElevenLabsReactiveClient(WebClient elevenLabsWebClient,
                                    HttpClient elevenLabsHttpClient,
                                    ElevenLabsProperties properties,
                                    StoryToolProcessor storyToolProcessor) {
        this.webClient = elevenLabsWebClient;
        this.httpClient = elevenLabsHttpClient;
        this.properties = properties;
        this.storyToolProcessor = storyToolProcessor;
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

        // Primeira mensagem exigida pela ElevenLabs para iniciar a conversa.
        Flux<String> initiation = Mono.fromCallable(() -> buildInitiationJson(start)).flux();

        // Chunks PCM/base64 vindos do navegador viram user_audio_chunk para a ElevenLabs.
        Flux<String> browserAudio = browserMessages
                .takeUntil(message -> message instanceof BrowserVoiceMessage.Stop)
                .handle((message, sink) -> {
                    if (message instanceof BrowserVoiceMessage.Audio(String base64Audio) && !base64Audio.isBlank()) {
                        var index = audioOutboundCount.incrementAndGet();
                        if (index <= 5 || index % 50 == 0) {
                            log.info("ELEVENLABS_AUDIO_FROM_BROWSER audioIndex={} base64Length={}",
                                    index, base64Audio.length());
                        }
                        sink.next(buildAudioJson(base64Audio));
                    }
                });

        // Junta inicio da conversa, audio do usuário, pongs e resultados de tools no canal de saída.
        Flux<String> outboundPayloads = Flux.merge(initiation, browserAudio, pongSink.asFlux(), toolResultSink.asFlux())
                .doOnSubscribe(_ -> log.info("ELEVENLABS_PIPELINE_OUTBOUND action=start_sending_payloads"))
                .doOnSubscribe(_ -> log.info("ELEVENLABS_OUTBOUND_SUBSCRIBED uri={}", maskUri(uri)))
                .doOnNext(payload -> log.debug("ELEVENLABS_SEND index={} type={} payloadLength={} preview={}",
                        outboundCount.incrementAndGet(), payloadType(payload), payload.length(), previewPayload(payload)))
                .doOnNext(payload -> log.info("ELEVENLABS_PIPELINE_OUTBOUND action=send_payload type={} payloadLength={}",
                        payloadType(payload), payload.length()))
                .doOnComplete(() -> log.info("ELEVENLABS_OUTBOUND_COMPLETE sentCount={} audioSentCount={}",
                        outboundCount.get(), audioOutboundCount.get()))
                .doOnComplete(() -> log.info("ELEVENLABS_PIPELINE_OUTBOUND action=send_complete"))
                .doOnCancel(() -> log.warn("ELEVENLABS_OUTBOUND_CANCELLED sentCount={} audioSentCount={}",
                        outboundCount.get(), audioOutboundCount.get()))
                .doOnCancel(() -> log.warn("ELEVENLABS_PIPELINE_OUTBOUND action=send_cancelled"))
                .doOnError(error -> log.error("ELEVENLABS_OUTBOUND_ERROR message={}", error.getMessage(), error))
                .doOnError(error -> log.error("ELEVENLABS_PIPELINE_OUTBOUND action=send_error message={}",
                        error.getMessage(), error))
                .doFinally(_ -> {
                    pongSink.tryEmitComplete();
                    toolResultSink.tryEmitComplete();
                });

        log.info("ELEVENLABS_WS_OPENING uri={}", maskUri(uri));
        log.info("ELEVENLABS_PIPELINE_BUILD action=create_websocket_spec maxFrameBytes={}", MAX_WEBSOCKET_FRAME_BYTES);

        // Abre o WebSocket da ElevenLabs e transforma eventos remotos em objetos da aplicação.
        return httpClient.websocket(WebsocketClientSpec.builder()
                        .handlePing(true)
                        .maxFramePayloadLength(MAX_WEBSOCKET_FRAME_BYTES)
                        .build())
                .uri(uri)
                .handle((inbound, outbound) -> {
                    log.info("ELEVENLABS_PIPELINE_HANDLE action=wire_inbound_outbound uri={}", maskUri(uri));
                    Mono<Void> send = outbound.sendString(outboundPayloads).then();
                    Flux<ElevenLabsEvent> receive = inbound.receive()
                            .asString()
                            .doOnSubscribe(_ -> log.info("ELEVENLABS_INBOUND_SUBSCRIBED uri={}", maskUri(uri)))
                            .doOnNext(this::logInboundPayload)
                            .doOnNext(raw -> logRawInbound(raw, inboundCount))
                            .map(raw -> parseProviderEvent(raw, inboundCount))
                            .flatMap(event -> {
                                log.info("ELEVENLABS_PIPELINE_EVENT action=handle_provider_event eventType={}",
                                        event.getClass().getSimpleName());
                                return handleProviderEvent(event, pongSink, toolResultSink);
                            })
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

    private String buildClientToolResultJson(StoryToolProcessor.ToolExecution execution) {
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
                                                      Sinks.Many<String> toolResultSink) {
        if (event instanceof ElevenLabsEvent.Ping(int eventId)) {
            log.debug("ELEVENLABS_PING_RECEIVED eventId={} action=send_pong", eventId);
            // A ElevenLabs envia ping pela propria conversa; respondemos com pong no mesmo socket.
            pongSink.tryEmitNext(buildPongJson(eventId));
            return Flux.just(event);
        }

        if (event instanceof ElevenLabsEvent.ClientToolCall(
                String toolCallId, String toolName, String parametersJson, String rawJson
        )) {
            // TOOL CALLING: a ElevenLabs pediu para este backend executar uma client tool local.
            log.info("ELEVENLABS_TOOL_CALL_RAW_PAYLOAD payload={}", previewPayload(rawJson));
            log.info("ELEVENLABS_TOOL_CALL_RECEIVED toolName={} toolCallId={} parameters={}",
                    toolName, toolCallId, parametersJson);
            var execution = storyToolProcessor.handle(
                    toolCallId,
                    toolName,
                    parametersJson
            );
            var resultPayload = buildClientToolResultJson(execution);
            log.info("ELEVENLABS_TOOL_RESULT_ENQUEUE toolName={} toolCallId={} error={} result={}",
                    execution.toolName(), execution.toolCallId(), execution.error(), execution.resultJson());
            log.info("ELEVENLABS_TOOL_RESULT_PAYLOAD payload={}", previewPayload(resultPayload));
            toolResultSink.tryEmitNext(resultPayload);
            return Flux.just(event, new ElevenLabsEvent.ClientToolResult(
                    execution.toolCallId(),
                    execution.toolName(),
                    execution.resultJson(),
                    execution.error()
            ));
        }

        return Flux.just(event);
    }

    private void logInboundPayload(String raw) {
        if (raw.contains("\"type\":\"audio\"") || raw.contains("\"audio_event\"")) {
            return;
        }
        log.info("ELEVENLABS_INBOUND_RAW_PAYLOAD payload={}", previewPayload(raw));
    }

    private void logRawInbound(String raw, AtomicInteger inboundCount) {
        var index = inboundCount.incrementAndGet();
        log.info("ELEVENLABS_PIPELINE_INBOUND action=receive_raw index={} rawLength={} payloadType={}",
                index, raw.length(), payloadType(raw));
        log.debug("ELEVENLABS_RECEIVE_RAW index={} rawLength={} preview={}",
                index, raw.length(), previewPayload(raw));
    }

    private ElevenLabsEvent parseProviderEvent(String raw, AtomicInteger inboundCount) {
        var event = ElevenLabsEvent.fromJson(raw);
        log.info("ELEVENLABS_PIPELINE_INBOUND action=parse_raw index={} eventType={}",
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
            case ElevenLabsEvent.AgentResponse response -> log.info("ELEVENLABS_EVENT_AGENT_RESPONSE text={}", response.text());
            case ElevenLabsEvent.UserTranscript transcript -> log.info("ELEVENLABS_EVENT_USER_TRANSCRIPT text={}", transcript.text());
            case ElevenLabsEvent.ClientToolCall toolCall ->
                    log.info("ELEVENLABS_EVENT_CLIENT_TOOL_CALL toolName={} toolCallId={} rawPayload={}",
                            toolCall.toolName(), toolCall.toolCallId(), previewPayload(toolCall.rawJson()));
            case ElevenLabsEvent.ClientToolResult result ->
                    log.info("ELEVENLABS_EVENT_CLIENT_TOOL_RESULT_SENT toolName={} toolCallId={} error={}",
                            result.toolName(), result.toolCallId(), result.error());
            case ElevenLabsEvent.ConversationInitiationMetadata metadata ->
                    log.info("ELEVENLABS_EVENT_CONVERSATION_READY conversationId={}", metadata.conversationId());
            case ElevenLabsEvent.ErrorEvent error -> log.warn("ELEVENLABS_EVENT_ERROR message={}", error.message());
            default -> log.info("ELEVENLABS_EVENT_OTHER type={}", event.getClass().getSimpleName());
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
