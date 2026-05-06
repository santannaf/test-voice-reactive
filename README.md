# Test Voice Reactive

Spring Boot 4.0.6 WebFlux (Java 25) integrando ElevenLabs Convai via WebSocket. Assistente de voz para FAQ de investimentos do banco "Seubanco" com RAG sobre PostgreSQL + pgvector.

## Configuração

```bash
export ELEVENLABS_API_KEY="sua-chave"
export ELEVENLABS_AGENT_ID="seu-agent-id"
export OPENAI_API_KEY="sua-chave-openai"
```

Banco PostgreSQL com extensão `pgvector`:

```bash
docker compose up -d
```

## Rodando

```bash
gradle bootRun
```

Acesse `http://localhost:8080/`. Frontend HTML em `src/main/resources/static/index.html`.

## Fluxo geral

- HTML abre `ws://localhost:8080/ws/voice`.
- Backend pede `signed_url` à ElevenLabs.
- Backend abre WebSocket Convai.
- Navegador envia áudio PCM 16kHz base64.
- Backend encaminha como `user_audio_chunk`.
- ElevenLabs detecta fim de fala (VAD) → ASR → LLM Agent.
- LLM agent decide chamar Client Tool `search_knowledge` se precisar de contexto factual.
- Backend executa RAG (embed query → cosine similarity → topK chunks) e devolve `client_tool_result`.
- Agent gera resposta usando contexto + voz TTS.
- Browser toca PCM e mostra transcrição.

### Fluxo detalhado da busca RAG

Sequência completa quando o usuário faz uma pergunta factual:

1. **Áudio do usuário (browser → backend → ElevenLabs)**
    - `MediaRecorder` no HTML captura PCM 16kHz, encode base64, envia via WebSocket como `BrowserVoiceMessage.Audio`.
    - `ElevenLabsReactiveClient.browserAudio` transforma cada chunk em `{"user_audio_chunk":"<base64>"}` e encaminha pelo WebSocket Convai. No primeiro chunk marca `firstUserAudioAt`; em todos atualiza `lastUserAudioAt` (usado para latência VAD).

2. **VAD + ASR + decisão de tool (ElevenLabs)**
    - ElevenLabs detecta fim de fala (VAD interno).
    - ASR transcreve → emite `user_transcription_event`.
    - LLM agent recebe transcrição + system prompt. Decide se precisa de contexto factual; se sim, emite `client_tool_call` com `tool_name=search_knowledge` e `parameters={"query":"<reescrita LLM>"}`.
    - Importante: o LLM **reescreve a pergunta** antes de chamar a tool. A query enviada não é o `user_transcript` literal; é uma versão sintética (ex: "Eu queria saber como resgatar CDB" → `query=como resgatar CDB de liquidez diária`).

3. **Recebimento da chamada (backend)**
    - `ElevenLabsReactiveClient.handleProviderEvent` casa o pattern `ClientToolCall`.
    - Marca `toolCallAt`, emite logs `LATENCY_AUDIO_TO_TOOL_CALL_MS` (mic → tool) e `LATENCY_VAD_TO_TOOL_CALL_MS` (último chunk → tool).
    - Delega para `ToolCallDispatcher.dispatch(toolCallId, toolName, parametersJson)`.

4. **Dispatcher → processor (backend)**
    - `ToolCallDispatcher` faz roteamento por nome. `search_knowledge` cai em `KnowledgeToolProcessor`.
    - Processor faz parse de `parameters.query`, valida não-vazia.
    - Chama `SearchKnowledgeUseCase.search(query, params)` com `params = SearchKnowledgeUseCase.defaults()` (`topK=5`, `threshold=0.55`, `maxContextChars=800`).

5. **Embed da query (OpenAI)**
    - `OpenAIEmbeddingClient.embed(query)`:
        - Normaliza key (`trim().toLowerCase()`).
        - Tenta cache LRU 256 entradas (key = string normalizada). Se hit → retorna `float[1536]` em ~0ms.
        - Se miss → `POST /v1/embeddings` (model `text-embedding-3-small`, dimensions 1536). Latência típica 200–400ms quando o pool TLS está quente; sem warmup chega a ~1s.
        - Resposta parseada em `float[]` e populada no cache.

6. **Busca por similaridade (in-memory, brute force)**
    - `SearchKnowledgeUseCase.search` lê snapshot atual do cache (`KnowledgeRepository.snapshot()`), populado no startup por `KnowledgeCacheWarmup` chamando `reloadCache()` (`SELECT id, section, content, embedding FROM search_knowledge`).
    - Se cache vazio: retorna `SearchOutcome` vazio.
    - `rankBruteForce(all, queryVec, params)`:
        - Calcula `norm(queryVec)` uma vez.
        - Itera todos os `KnowledgeChunk` do cache. Para cada um, computa cosine similarity entre `queryVec` e `chunk.embedding()`.
        - Mantém heap topK (`PriorityQueue` ordenado pelo menor score) sem aplicar threshold ainda.
        - Após varrer tudo, ordena topK desc por score.
        - Loga `KNOWLEDGE_SEARCH_TOPK_RAW threshold=... entries=score:section|...` (visibilidade total).
        - Filtra por `threshold` (atualmente 0.55). Resultado final = chunks com `score >= threshold`.
    - Por que brute force: hoje a base tem ~3 chunks. Cosine + heap em `~10ms`. Indice ANN (HNSW) só faz sentido com milhares de chunks (ver seção "Quando trocar para HNSW").

7. **Build do contexto (backend)**
    - `buildContext(results, maxContextChars)` concatena os chunks rankeados em texto plano:
      ```
      [score=0.691 section=Como eu resgato um CDB?]
      <conteúdo do chunk>

      [score=0.684 section=Posso resgatar meu CDB a qualquer momento?]
      <conteúdo do chunk>
      ```
    - Trunca em `maxContextChars=800` para evitar inflar o prompt do LLM ElevenLabs.

8. **Resposta para a tool (backend → ElevenLabs)**
    - `KnowledgeToolProcessor` empacota `{ "results": [...], "context": "..." }` em JSON.
    - `ElevenLabsReactiveClient.handleProviderEvent` faz `tryEmitNext` no `toolResultSink` com payload `{"type":"client_tool_result","tool_call_id":"...","result":"<json>","is_error":false}`.
    - Esse payload sai pelo mesmo WebSocket Convai pelo merge no `outboundPayloads`.
    - Log `LATENCY_TOOL_DISPATCH_MS` mede passos 3→8.

9. **Geração da resposta (ElevenLabs)**
    - LLM agent recebe o `context` + system prompt + histórico.
    - Gera resposta e emite `agent_response_event` (texto) + stream de `audio_event` (PCM).
    - `LATENCY_TOOL_TO_AGENT_RESPONSE_MS` mede do envio do tool result até o `agent_response_event`. Geralmente o gargalo dominante (~1.5–2.5s).

10. **Áudio de volta (ElevenLabs → backend → browser)**
    - Cada `audio_event` vira `ElevenLabsEvent.Audio` no backend, repassado pelo handler WebSocket browser.
    - HTML decoda base64 PCM e toca via Web Audio API.

### Atalhos e decisões importantes do RAG

- **Cache em RAM no startup**: `KnowledgeCacheWarmup` (via `@EventListener(ApplicationReadyEvent.class)`) faz `reloadCache()` antes do primeiro tráfego. Sem ida ao banco em runtime de busca.
- **Pre-warm OpenAI no startup**: dispara um `embed("warmup keepalive")` para pagar TLS handshake + DNS antes do primeiro turn real.
- **Tick periódico**: `@Scheduled(fixedDelay=90s)` chama `embedBatch` (bypassa cache LRU) para manter pool TLS quente. Garante pool dentro do `maxIdleTime=2min`.
- **LRU local**: queries idênticas (raras em voz, comuns em testes/automação) saltam a chamada OpenAI.
- **Threshold permissivo (0.55)**: LLM agent reescreve queries em variações ("com" vs "de" liquidez diária). Threshold 0.70 derrubava paráfrases. 0.55 captura paráfrases, e o log `KNOWLEDGE_SEARCH_TOPK_RAW` permite recalibrar pelo dado real.

## Tool da ElevenLabs

Configure no agente uma Client Tool:

```text
name: search_knowledge
type: client
expects response: true
```

Parâmetro:

```json
{ "query": "como resgatar CDB com liquidez diária" }
```

Resposta retornada pelo backend:

```json
{
  "results": [
    { "score": 0.83, "section": "CDB Liquidez Diária", "content": "..." }
  ],
  "context": "[score=0.830 section=...]\n..."
}
```

---

## Arquitetura RAG

### Stack

- OpenAI `text-embedding-3-small` (1536 dimensões).
- PostgreSQL + extensão `pgvector` (coluna `vector(1536)`).
- Cache em memória `CopyOnWriteArrayList<KnowledgeChunk>` carregado no startup via `KnowledgeCacheWarmup`.
- Busca brute force cosine similarity em Java + heap topK (`PriorityQueue`).
- Cache LRU de embeddings de query (256 entradas, access-ordered) para evitar embedar a mesma string duas vezes.

### Por que brute force agora

Decisão deliberada para o estado atual do projeto:

1. **Volume baixo**: poucas dezenas/centenas de chunks (`search_knowledge` table). Brute force sobre 1536d em ~100 chunks = milissegundos.
2. **Cache em RAM**: lista carregada no startup via `KnowledgeRepository.reloadCache()`. Sem ida ao banco em runtime de busca.
3. **Implementação trivial**: ~50 linhas em `SearchKnowledgeUseCase.rankBruteForce`. Sem dependência de índice vetorial, sem tuning de parâmetros.
4. **Performance medida**: `LATENCY_TOOL_DISPATCH_MS` total (embed query OpenAI + cosine + buildContext) está em **300–450ms**, dominado pela chamada HTTP ao OpenAI (~150–250ms). A parte de cosine pura é < 10ms.

Ou seja: brute force NÃO é o gargalo hoje. O gargalo é a chamada HTTP do embed.

### Quando trocar para HNSW (`pgvector` ANN)

Trocar quando ao menos uma destas condições for verdadeira:

- **Volume cresce para milhares+ de chunks**: brute force escala O(N·D). Em 10k chunks a 1536d, cada query passa a custar dezenas a centenas de ms só na cosine. Heap topK não ajuda — todo vetor é varrido.
- **Cache em RAM vira gargalo**: hoje todo o knowledge cabe folgado em memória. Se a base passar de gigabytes, manter snapshot completo na JVM fica caro (heap, GC pressure).
- **Múltiplas instâncias**: cada réplica precisa carregar/manter o cache. Índice em banco é compartilhado.
- **Updates frequentes**: adicionar/remover chunks hoje exige reload completo (`reloadCache`). Índice ANN no banco recebe inserts incrementais.

Quando trocar, abordagem:

```sql
CREATE INDEX search_knowledge_emb_hnsw
ON search_knowledge USING hnsw (embedding vector_cosine_ops)
WITH (m = 16, ef_construction = 64);
```

Query R2DBC:

```sql
SELECT id, section, content, 1 - (embedding <=> $1) AS score
FROM search_knowledge
ORDER BY embedding <=> $1
LIMIT $2;
```

Trade-offs HNSW:

- **Pró**: O(log N) por query. Lookup em milhões de vetores em poucos ms.
- **Pró**: Sem cache em RAM. Memória JVM constante.
- **Pró**: Inserts incrementais.
- **Contra**: Recall < 100% (configurável via `ef_search`). Para FAQ, recall ~95% é suficiente.
- **Contra**: Build do índice consome RAM e CPU. Para bases grandes, criar `CONCURRENTLY` em janela offline.
- **Contra**: Adiciona round-trip ao banco em cada busca. Hoje busca é puramente in-memory.

Outras opções (não justificadas no estado atual):

- **IVFFlat (`pgvector`)**: mais simples que HNSW mas exige treinar com `lists = sqrt(N)` e re-treinar quando dados crescem.
- **Vector DB dedicado** (Qdrant, Weaviate, Milvus): só justifica se RAG virar a parte central do produto e exigir features tipo filtros híbridos pesados, multi-tenant, replicação geo.
- **ONNX local (MiniLM 384d)**: trocaria embed OpenAI por modelo local. Cortaria os ~150–250ms HTTP. Mas acuracia menor para PT-BR e adiciona dependência nativa.

---

## Latências medidas e métricas

Logs estruturados emitidos por `ElevenLabsReactiveClient` por turn de conversa:

| Métrica                                | Marco inicial                           | Marco final                      | O que mede                                                                                                           |
|----------------------------------------|-----------------------------------------|----------------------------------|----------------------------------------------------------------------------------------------------------------------|
| `LATENCY_AUDIO_TO_TOOL_CALL_MS`        | primeiro chunk PCM enviado pelo browser | `client_tool_call` recebido      | Tempo desde mic ligado até ElevenLabs decidir invocar tool. **Inflado por silêncio** (usuário pensa antes de falar). |
| `LATENCY_VAD_TO_TOOL_CALL_MS`          | último chunk PCM enviado                | `client_tool_call` recebido      | Aproxima tempo ASR + LLM ElevenLabs após fim de fala. Marco mais útil.                                               |
| `LATENCY_FIRST_AUDIO_TO_TRANSCRIPT_MS` | primeiro chunk PCM                      | `user_transcript` final          | Tempo total ASR ElevenLabs (inclui silêncio).                                                                        |
| `LATENCY_TOOL_DISPATCH_MS`             | `client_tool_call` recebido             | `client_tool_result` enfileirado | Backend completo: embed OpenAI + cosine topK + buildContext. **300–450ms hoje.**                                     |
| `LATENCY_TOOL_TO_AGENT_RESPONSE_MS`    | `client_tool_result` enviado            | `agent_response` recebido        | LLM ElevenLabs gerando texto após receber RAG. **1.9–3.3s.**                                                         |
| `LATENCY_USER_TO_AGENT_RESPONSE_MS`    | `user_transcript` final                 | `agent_response` recebido        | E2E pós-fala (sem áudio output TTS).                                                                                 |

Logs adicionais úteis:

- `OPENAI_PREWARM_DONE elapsedMs=...` — pre-warm no startup.
- `OPENAI_PREWARM_TICK_DONE elapsedMs=...` — keepalive periódico TLS pool (a cada 4 min).
- `OPENAI_EMBED_CACHE_HIT` — query duplicada bateu cache LRU.
- `KNOWLEDGE_SEARCH_DONE returned=N elapsedMs=...` — RAG puro (cosine topK, sem embed).

### Resultados medidos

Evolução das métricas em runs sucessivos no mesmo cenário (pergunta de FAQ sobre "como resgatar CDB de liquidez diária"):

| Métrica                                            | Baseline inicial | Após threshold/LRU/maxContext | Após pool TLS + DNS nativo + tick 90s | Run mais recente |
|----------------------------------------------------|-----------------:|------------------------------:|--------------------------------------:|-----------------:|
| `OPENAI_PREWARM_DONE`                              |            ~2148 |                         ~2608 |                                 ~1761 |         **1511** |
| `LATENCY_VAD_TO_TOOL_CALL_MS`                      |              n/d |                           241 |                                   191 |           **82** |
| `LATENCY_TOOL_DISPATCH_MS` (RAG completo)          |              n/d |                           920 |                                   421 |          **278** |
| `LATENCY_TOOL_TO_AGENT_RESPONSE_MS` (LLM Eleven)   |             2970 |                          2172 |                                  2259 |         **1481** |
| `LATENCY_USER_TO_AGENT_RESPONSE_MS` (E2E pós-fala) |            ~3500 |                          2544 |                                  2677 |         **1756** |
| Top-K scores (paráfrase)                           | n/d (returned=0) |                 0.690 / 0.657 |                         0.676 / 0.648 |    0.691 / 0.684 |

Composição E2E do run mais recente (1756ms):

| Etapa                                      |   ms |   % |
|--------------------------------------------|-----:|----:|
| ASR final + LLM ElevenLabs decide tool     |   82 |  5% |
| RAG (embed OpenAI + cosine + buildContext) |  278 | 16% |
| LLM ElevenLabs gera resposta               | 1481 | 84% |
| Round-trips WebSocket                      |  ~15 | ~1% |

**Conclusão**: backend pipeline contribui ~360ms (~20%). Resto é provider externo (LLM ElevenLabs) — não há mais espaço significativo para otimização local sem trocar provider/modelo. Correção de threshold 0.70→0.55 foi crítica: antes da mudança a paráfrase do LLM derrubava recall (`returned=0` → fallback). Tick periódico + DNS nativo macOS estabilizaram `TOOL_DISPATCH` em ~280–420ms (vs spikes 920ms quando pool TLS evictava entre sessões).

### Otimizações já aplicadas

1. **Pre-warm OpenAI no startup** (`KnowledgeCacheWarmup.prewarmOpenAi`). Paga TLS handshake + DNS antes do primeiro turno do usuário. Logs mostram primeiro embed real ~150ms vs ~1s sem warmup.
2. **Cache LRU 256 entries em `OpenAIEmbeddingClient.embed()`** (key = `input.trim().toLowerCase()`). Hit ≈ 0ms.
3. **`maxContextChars` reduzido 2000 → 800** em `application.properties`. Menos tokens RAG → ElevenLabs LLM responde mais rápido. `TOOL_TO_AGENT_RESPONSE_MS` caiu ~30%.
4. **ConnectionProvider com keepalive longo** em `OpenAIConfig`: `maxIdleTime=5min`, `maxLifeTime=15min`, TCP keepAlive. Evita TLS handshake entre sessões.
5. **`@Scheduled` periódico keepalive** em `KnowledgeCacheWarmup.keepalivePrewarm` (a cada 4 min). Usa `embedBatch` para bypass do cache LRU e garantir round-trip real OpenAI → mantém pool TLS quente sem depender de tráfego.
6. **Reset de timings por turn** em `handleProviderEvent` (UserTranscript handler) para evitar números fantasma cruzando turnos.
7. **Logs enxutos**: áudio chunks, ping/pong e eventos de pipeline jogados para `DEBUG`. INFO só para eventos úteis.
8. **Correlação correta `firstUserAudio → toolCall`** (e não `userTranscript → toolCall`): ElevenLabs envia `client_tool_call` antes do `user_transcript` final. Antes não aparecia métrica no turn 1.
9. **Marco `lastUserAudio` adicional** → métrica `LATENCY_VAD_TO_TOOL_CALL_MS` mede ASR final + decisão LLM ElevenLabs sem inflar com silêncio inicial. `LATENCY_AUDIO_TO_TOOL_CALL_MS` mantida para visibilidade do tempo total mic-on → tool.

### Tuning RAG (threshold + diagnóstico)

- **Threshold cosine baixado 0.70 → 0.55** em `application.properties` (`test-voice.knowledge.default-threshold`).
   - Motivo: LLM agent reescreve a query em variações ("como resgatar CDB **com** liquidez diária" vs "**de** liquidez diária"). Diferenças pequenas em PT-BR derrubam cosine abaixo de 0.70 com `text-embedding-3-small` em base pequena. Resultado prático: `returned=0` e fallback do agent ("Não tenho essa informação").
   - Trade-off: threshold mais permissivo aumenta risco de retornar chunk pouco relacionado. Aceitável para FAQ pequena (~3 chunks). Quando base crescer, recalibrar com base nos scores observados.
- **Log diagnóstico `KNOWLEDGE_SEARCH_TOPK_RAW`** em `SearchKnowledgeUseCase.rankBruteForce`. Imprime topK *sem* filtro de threshold, formato `score:section|score:section|...`. Permite calibrar threshold por dado real, não por palpite.

### Pontos de melhoria abertos (latência)

Por ordem de impacto esperado:

1. **Latência LLM ElevenLabs (`TOOL_TO_AGENT_RESPONSE`: 1.9–3.3s)** — maior porção do E2E pós-fala.
   - Trocar modelo do agent para variante "Flash" / mais rápida no painel ElevenLabs.
   - Reduzir tamanho do system prompt do agent.
   - Encurtar `maxContextChars` ainda mais (ex: 500) se a qualidade não cair.
2. **Latência embed OpenAI (~150–250ms HTTP)**:
   - Substituir por modelo local ONNX (`all-MiniLM-L6-v2` 384d, ~10ms inference em CPU). Ganha latência, perde acurácia em PT-BR.
   - Manter OpenAI mas adicionar pré-cálculo de embeddings de queries comuns (top 100 perguntas frequentes) → cache pré-aquecido no startup.
3. **VAD ElevenLabs (`VAD_TO_TOOL_CALL` mede isso)**:
   - Ajustar `silence_threshold` / `min_silence_duration` no agent para detectar fim de fala mais cedo.
   - Trade-off: cortar usuário no meio se baixar demais.
4. **RAG search**:
   - Hoje brute force ~10ms em ~100 chunks. Não é gargalo.
   - Quando virar (>10k chunks), migrar para HNSW (ver seção acima).
   - **Recall**: threshold rígido em base pequena causa falso negativo por paráfrase (ver seção "Tuning RAG"). Alternativas mais robustas:
      - Reescrever query do usuário internamente (ex: rodar uma query expansion via LLM antes do embed).
      - Indexar paráfrases pré-geradas por chunk (1 chunk → N embeddings).
      - Re-ranker (cross-encoder) sobre topK candidatos para evitar baixar threshold demais.
5. **HTTP/2 ou conexão persistente OpenAI**:
   - Já temos `keepAlive(true)` no `HttpClient`. Próximo passo seria HTTP/2 multiplex se OpenAI suportar.

---

## Endpoint auxiliar

```text
GET /api/voice/status
```

Retorna se `ELEVENLABS_API_KEY` e `ELEVENLABS_AGENT_ID` foram encontrados.

## CORS

`CorsWebFilter` aceita `http://localhost:*` e `http://127.0.0.1:*`. Para o fluxo principal, frontend e backend rodam no mesmo origin (`http://localhost:8080`).
