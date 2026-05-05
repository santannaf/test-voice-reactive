package santannaf.demo.testvoicereactive.voice.entrypoint.controller;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import santannaf.demo.testvoicereactive.voice.config.ElevenLabsProperties;

import java.util.Map;

@RestController
public class VoiceTestController {

    private final ElevenLabsProperties properties;

    public VoiceTestController(ElevenLabsProperties properties) {
        this.properties = properties;
    }

    @GetMapping("/api/voice/status")
    public Map<String, Object> status() {
        return Map.of(
                "configured", properties.configured(),
                "webSocketPath", "/ws/voice",
                "inputFormat", properties.inputFormat(),
                "outputFormat", properties.outputFormat()
        );
    }
}
