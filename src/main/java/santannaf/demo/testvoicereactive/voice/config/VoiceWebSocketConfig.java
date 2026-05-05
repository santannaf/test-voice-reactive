package santannaf.demo.testvoicereactive.voice.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.HandlerMapping;
import org.springframework.web.reactive.handler.SimpleUrlHandlerMapping;
import org.springframework.web.reactive.socket.server.support.WebSocketHandlerAdapter;
import santannaf.demo.testvoicereactive.voice.entrypoint.websocket.BrowserVoiceWebSocketHandler;

import java.util.Map;

@Configuration
public class VoiceWebSocketConfig {

    @Bean
    HandlerMapping voiceWebSocketMapping(BrowserVoiceWebSocketHandler handler) {
        return new SimpleUrlHandlerMapping(Map.of("/ws/voice", handler), 1);
    }

    @Bean
    WebSocketHandlerAdapter webSocketHandlerAdapter() {
        return new WebSocketHandlerAdapter();
    }
}
