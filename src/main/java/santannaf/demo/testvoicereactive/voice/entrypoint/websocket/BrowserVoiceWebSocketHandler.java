package santannaf.demo.testvoicereactive.voice.entrypoint.websocket;

import jakarta.annotation.Nonnull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.util.concurrent.Queues;
import santannaf.demo.testvoicereactive.voice.entities.BrowserVoiceMessage;
import santannaf.demo.testvoicereactive.voice.entities.ElevenLabsEvent;
import santannaf.demo.testvoicereactive.voice.usecases.OpenElevenLabsConversationUseCase;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class BrowserVoiceWebSocketHandler implements WebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(BrowserVoiceWebSocketHandler.class);

    private final OpenElevenLabsConversationUseCase openConversationUseCase;

    public BrowserVoiceWebSocketHandler(OpenElevenLabsConversationUseCase openConversationUseCase) {
        this.openConversationUseCase = openConversationUseCase;
    }

    @Override
    @Nonnull
    public Mono<Void> handle(WebSocketSession session) {
        var startedAt = Instant.now();
        var inboundCount = new AtomicInteger();
        var audioCount = new AtomicInteger();
        var outboundCount = new AtomicInteger();
        var sessionId = session.getId();
        var inboundSink = Sinks.many()
                .multicast()
                .<BrowserVoiceMessage>onBackpressureBuffer(Queues.SMALL_BUFFER_SIZE, false);

        // WebSocket local: recebe start/audio/stop do navegador e devolve eventos da ElevenLabs.
        log.info("VOICE_WS_BROWSER_OPEN sessionId={} uri={} headers={}",
                sessionId, session.getHandshakeInfo().getUri(), session.getHandshakeInfo().getHeaders());

        // Lê frames do browser e publica no sink compartilhado com o fluxo da ElevenLabs.
        Mono<Void> inbound = session.receive()
                .map(WebSocketMessage::getPayloadAsText)
                .doOnNext(payload -> log.debug("VOICE_WS_BROWSER_RAW sessionId={} index={} payloadLength={} preview={}",
                        sessionId, inboundCount.incrementAndGet(), payload.length(), preview(payload)))
                .map(BrowserVoiceMessage::fromJson)
                .doOnNext(message -> logBrowserMessage(sessionId, message, audioCount))
                .doOnNext(message -> emitInbound(sessionId, inboundSink, message))
                .doOnError(error -> log.error("VOICE_WS_BROWSER_INBOUND_ERROR sessionId={} message={}",
                        sessionId, error.getMessage(), error))
                .doOnError(inboundSink::tryEmitError)
                .doOnComplete(() -> {
                    log.info("VOICE_WS_BROWSER_INBOUND_COMPLETE sessionId={} inboundCount={} audioCount={}",
                            sessionId, inboundCount.get(), audioCount.get());
                    inboundSink.tryEmitComplete();
                })
                .then();

        // Mantem a stream de mensagens viva para o start inicial e para os chunks de áudio seguintes.
        Flux<BrowserVoiceMessage> browserMessages = inboundSink.asFlux()
                .doOnSubscribe(_ -> log.info("VOICE_WS_BROWSER_MESSAGES_SUBSCRIBED sessionId={}", sessionId))
                .doOnCancel(() -> log.warn("VOICE_WS_BROWSER_MESSAGES_CANCELLED sessionId={}", sessionId))
                .doOnComplete(() -> log.info("VOICE_WS_BROWSER_MESSAGES_COMPLETE sessionId={}", sessionId))
                .doOnError(error -> log.error("VOICE_WS_BROWSER_MESSAGES_ERROR sessionId={} message={}",
                        sessionId, error.getMessage(), error));

        // Depois do start, abre a conversa remota e conecta os eventos ao WebSocket do navegador.
        Flux<ElevenLabsEvent> elevenLabsEvents = browserMessages
                .ofType(BrowserVoiceMessage.Start.class)
                .next()
                .doOnNext(_ -> log.info("VOICE_WS_BROWSER_START_RECEIVED sessionId={}", sessionId))
                .flatMapMany(start -> {
                    log.info("VOICE_WS_OPEN_ELEVENLABS_REQUEST sessionId={}", sessionId);
                    return openConversationUseCase.execute(start, browserMessages)
                            .doOnSubscribe(_ -> log.info("VOICE_WS_ELEVENLABS_STREAM_SUBSCRIBED sessionId={}", sessionId))
                            .doOnComplete(() -> log.info("VOICE_WS_ELEVENLABS_STREAM_COMPLETE sessionId={}", sessionId))
                            .doOnCancel(() -> log.warn("VOICE_WS_ELEVENLABS_STREAM_CANCELLED sessionId={}", sessionId))
                            .doOnError(error -> log.error("VOICE_WS_ELEVENLABS_STREAM_ERROR sessionId={} message={}",
                                    sessionId, error.getMessage(), error));
                })
                .switchIfEmpty(Flux.defer(() -> {
                    log.warn("VOICE_WS_NO_START_MESSAGE sessionId={}", sessionId);
                    return Flux.just(new ElevenLabsEvent.ErrorEvent("Send a start message before audio chunks"));
                }));

        // Serializa eventos da ElevenLabs para JSON que o frontend entende.
        Flux<WebSocketMessage> outbound = elevenLabsEvents
                .map(ElevenLabsEvent::toBrowserJson)
                .doOnNext(payload -> log.debug("VOICE_WS_BROWSER_SEND sessionId={} index={} payloadLength={} type={} preview={}",
                        sessionId, outboundCount.incrementAndGet(), payload.length(), browserEventType(payload), preview(payload)))
                .map(session::textMessage);

        Mono<Void> outboundSend = session.send(outbound)
                .doOnError(error -> log.error("VOICE_WS_BROWSER_SEND_ERROR sessionId={} message={}",
                        sessionId, error.getMessage(), error));

        return Mono.when(inbound, outboundSend)
                .doFinally(signal -> log.info(
                        "VOICE_WS_BROWSER_CLOSED sessionId={} signal={} durationMs={} inboundCount={} audioCount={} outboundCount={}",
                        sessionId,
                        signal,
                        Duration.between(startedAt, Instant.now()).toMillis(),
                        inboundCount.get(),
                        audioCount.get(),
                        outboundCount.get()
                ));
    }

    private void emitInbound(String sessionId,
                             Sinks.Many<BrowserVoiceMessage> inboundSink,
                             BrowserVoiceMessage message) {
        var result = inboundSink.tryEmitNext(message);
        if (result.isFailure()) {
            log.warn("VOICE_WS_BROWSER_SINK_EMIT_FAILED sessionId={} result={} messageType={}",
                    sessionId, result, message.getClass().getSimpleName());
        } else if (!(message instanceof BrowserVoiceMessage.Audio)) {
            log.debug("VOICE_WS_BROWSER_SINK_EMIT_OK sessionId={} messageType={}",
                    sessionId, message.getClass().getSimpleName());
        }
    }

    private void logBrowserMessage(String sessionId, BrowserVoiceMessage message, AtomicInteger audioCount) {
        switch (message) {
            case BrowserVoiceMessage.Start ignored ->
                    log.info("VOICE_WS_BROWSER_MESSAGE_START sessionId={}", sessionId);
            case BrowserVoiceMessage.Audio audio -> {
                var index = audioCount.incrementAndGet();
                if (index <= 5 || index % 50 == 0) {
                    log.info("VOICE_WS_BROWSER_MESSAGE_AUDIO sessionId={} audioIndex={} base64Length={}",
                            sessionId, index, audio.base64Audio().length());
                }
            }
            case BrowserVoiceMessage.Stop ignored ->
                    log.info("VOICE_WS_BROWSER_MESSAGE_STOP sessionId={}", sessionId);
            case BrowserVoiceMessage.Unknown unknown ->
                    log.warn("VOICE_WS_BROWSER_MESSAGE_UNKNOWN sessionId={} type={}", sessionId, unknown.type());
        }
    }

    private String browserEventType(String payload) {
        var typeIndex = payload.indexOf("\"type\":\"");
        if (typeIndex < 0) return "unknown";
        var start = typeIndex + 8;
        var end = payload.indexOf('"', start);
        return end > start ? payload.substring(start, end) : "unknown";
    }

    private String preview(String payload) {
        var sanitized = payload.replaceAll("\"audio\":\"[^\"]+\"", "\"audio\":\"<base64 omitted>\"");
        return sanitized.length() > 500 ? sanitized.substring(0, 500) + "..." : sanitized;
    }
}
