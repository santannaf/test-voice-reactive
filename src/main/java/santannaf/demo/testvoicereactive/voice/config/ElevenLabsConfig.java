package santannaf.demo.testvoicereactive.voice.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;

@Configuration
public class ElevenLabsConfig {

    @Bean
    WebClient elevenLabsWebClient(ElevenLabsProperties properties) {
        return WebClient.builder()
                .baseUrl(properties.signedUrlBaseUrl())
                .defaultHeader("xi-api-key", properties.apiKey())
                .build();
    }

    @Bean
    HttpClient elevenLabsHttpClient(ElevenLabsProperties properties) {
        return HttpClient.create()
                .headers(headers -> headers.add("xi-api-key", properties.apiKey()));
    }
}
