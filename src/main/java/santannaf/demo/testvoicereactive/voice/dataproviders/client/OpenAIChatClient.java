package santannaf.demo.testvoicereactive.voice.dataproviders.client;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import santannaf.demo.testvoicereactive.voice.config.OpenAIProperties;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.List;

@Service
public class OpenAIChatClient {

    private static final Logger log = LoggerFactory.getLogger(OpenAIChatClient.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final String SYSTEM_PROMPT = """
            Você reescreve perguntas e trechos de FAQ bancário em português do Brasil.
            Receberá um trecho com a seção (título da pergunta original) e o conteúdo.
            Sua tarefa: gerar variações naturais da PERGUNTA correspondente, como diferentes
            usuários fariam ao falar com um assistente de voz.
            Regras:
            - Use sinônimos comuns (resgatar/sacar/tirar, aplicar/investir, render/gerar).
            - Varie preposições e ordem (com/de, do/no, "como faço para X" / "qual o jeito de X").
            - Inclua formas coloquiais e formas formais.
            - Mantenha o sentido factual idêntico.
            - Saída: APENAS as variações, uma por linha, sem numeração, sem aspas, sem comentários.
            """;

    private final WebClient webClient;
    private final OpenAIProperties properties;

    public OpenAIChatClient(@Qualifier("openAIWebClient") WebClient openAIWebClient,
                            OpenAIProperties properties) {
        this.webClient = openAIWebClient;
        this.properties = properties;
    }

    public Mono<List<String>> paraphrase(String section, String content, int n) {
        if (properties.notConfigured()) {
            return Mono.error(new IllegalStateException("OPENAI_API_KEY not configured"));
        }
        if (n <= 0) {
            return Mono.just(List.of());
        }

        var userPrompt = "Seção: " + (section == null ? "" : section.trim())
                + "\n\nConteúdo:\n" + (content == null ? "" : content.trim())
                + "\n\nGere exatamente " + n + " variações da pergunta correspondente.";

        ObjectNode body = MAPPER.createObjectNode();
        body.put("model", properties.chatModel());
        body.put("temperature", 0.7);

        ArrayNode messages = body.putArray("messages");
        ObjectNode sys = messages.addObject();
        sys.put("role", "system");
        sys.put("content", SYSTEM_PROMPT);
        ObjectNode user = messages.addObject();
        user.put("role", "user");
        user.put("content", userPrompt);

        log.info("OPENAI_CHAT_PARAPHRASE_REQUEST model={} section={} requested={}",
                properties.chatModel(), section, n);

        return webClient.post()
                .uri("/v1/chat/completions")
                .bodyValue(body.toString())
                .retrieve()
                .bodyToMono(String.class)
                .map(this::parseLines)
                .map(lines -> dedupAndCap(lines, n))
                .doOnNext(list -> log.info("OPENAI_CHAT_PARAPHRASE_RESPONSE section={} returned={}",
                        section, list.size()))
                .doOnError(error -> log.error("OPENAI_CHAT_PARAPHRASE_ERROR section={} message={}",
                        section, error.getMessage(), error));
    }

    private List<String> parseLines(String body) {
        try {
            JsonNode root = MAPPER.readTree(body);
            JsonNode choices = root.get("choices");
            if (choices == null || !choices.isArray() || choices.isEmpty()) {
                throw new IllegalStateException("OpenAI chat response missing choices");
            }
            String text = choices.get(0).get("message").get("content").asString();
            var out = new ArrayList<String>();
            for (var raw : text.split("\\r?\\n")) {
                var line = raw.trim();
                if (line.isEmpty()) continue;
                line = stripBullet(line);
                if (!line.isEmpty()) out.add(line);
            }
            return out;
        } catch (Exception e) {
            throw new IllegalStateException("Could not parse OpenAI chat response: " + e.getMessage(), e);
        }
    }

    private static String stripBullet(String line) {
        var s = line;
        while (!s.isEmpty()) {
            char c = s.charAt(0);
            if (c == '-' || c == '*' || c == '•' || c == '"' || c == '\'') {
                s = s.substring(1).trim();
            } else if (Character.isDigit(c)) {
                int i = 0;
                while (i < s.length() && Character.isDigit(s.charAt(i))) i++;
                if (i < s.length() && (s.charAt(i) == '.' || s.charAt(i) == ')')) {
                    s = s.substring(i + 1).trim();
                } else {
                    break;
                }
            } else {
                break;
            }
        }
        return s;
    }

    private static List<String> dedupAndCap(List<String> lines, int cap) {
        var seen = new java.util.LinkedHashSet<String>();
        for (var line : lines) {
            seen.add(line);
            if (seen.size() >= cap) break;
        }
        return List.copyOf(seen);
    }
}
