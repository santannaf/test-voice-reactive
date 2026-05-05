package santannaf.demo.testvoicereactive.voice.usecases;

import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import santannaf.demo.testvoicereactive.voice.dataproviders.client.ElevenLabsReactiveClient;
import santannaf.demo.testvoicereactive.voice.entities.BrowserVoiceMessage;
import santannaf.demo.testvoicereactive.voice.entities.ElevenLabsEvent;

@Service
public class OpenElevenLabsConversationUseCase {

    private final ElevenLabsReactiveClient elevenLabsClient;

    public OpenElevenLabsConversationUseCase(ElevenLabsReactiveClient elevenLabsClient) {
        this.elevenLabsClient = elevenLabsClient;
    }

    public Flux<ElevenLabsEvent> execute(BrowserVoiceMessage.Start start,
                                         Flux<BrowserVoiceMessage> browserMessages) {
        return elevenLabsClient.openConversation(start, browserMessages);
    }
}
