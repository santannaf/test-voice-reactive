# Test Voice Reactive

Exemplo mínimo em Spring Boot 4.0.6 WebFlux para abrir uma conversa de voz com um agente da ElevenLabs Convai.

## Configuração

Crie um agente no painel da ElevenLabs e exporte as variáveis:

```bash
export ELEVENLABS_API_KEY="sua-chave"
export ELEVENLABS_AGENT_ID="seu-agent-id"
```

## Rodando

```bash
export ELEVENLABS_API_KEY="sua-chave"
export ELEVENLABS_AGENT_ID="seu-agent-id"

gradle bootRun
```

Acesse:

```text
http://localhost:8080/
```

O frontend é servido pelo próprio backend em `src/main/resources/static/index.html`.
Ele abre o WebSocket usando o mesmo host da página, então em `localhost:8080`
ele conecta em `ws://localhost:8080/ws/voice`.

Se a porta `8080` já estiver ocupada, pare o processo atual antes de iniciar este projeto.

## Fluxo

- O HTML abre `ws://localhost:8080/ws/voice`.
- O backend busca o `signed_url` da ElevenLabs.
- O backend abre o WebSocket Convai da ElevenLabs.
- O navegador envia áudio PCM 16kHz em base64.
- O backend encaminha como `user_audio_chunk`.
- Quando a ElevenLabs chama `choose_main_character`, o backend executa a tool e responde com `client_tool_result`.
- A ElevenLabs devolve eventos e áudio em `pcm_16000`.
- O HTML toca o áudio recebido e mostra transcrições/eventos.

## Tool da ElevenLabs

Configure no agente da ElevenLabs uma Client Tool:

```text
name: choose_main_character
type: client
expects response: true
```

Parâmetro esperado:

```json
{
  "character_name": "Luna"
}
```

O backend trata essa chamada em `StoryToolProcessor` e devolve:

```json
{
  "success": true,
  "main_character_name": "Luna",
  "response_text": "Personagem principal definido: Luna. Continue a historia infantil usando esse nome como protagonista."
}
```

O fluxo é o mesmo conceito usado no Confirmly: o provedor envia `client_tool_call`,
o código local executa a regra de negócio e responde no mesmo WebSocket com
`client_tool_result`.

Importante: este exemplo não envia override de `first_message` nem `prompt`,
porque o agente pode bloquear esses campos por configuração. Configure no painel
da ElevenLabs o prompt do agente para usar as dynamic variables:

```text
story_theme
preferred_character_name
```

E instrua o agente, no próprio painel, a chamar `choose_main_character` com
`character_name` antes de começar a história.

## Endpoint auxiliar

```text
GET /api/voice/status
```

Retorna se `ELEVENLABS_API_KEY` e `ELEVENLABS_AGENT_ID` foram encontrados pelo processo.

## CORS

O backend usa `CorsWebFilter` para aceitar chamadas HTTP vindas de:

- `http://localhost:*`
- `http://127.0.0.1:*`

Para o fluxo principal em `http://localhost:8080/`, frontend e backend rodam no mesmo origin.
