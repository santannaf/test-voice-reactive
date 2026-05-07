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
- Backend executa RAG híbrido (embed query OpenAI **em paralelo** com BM25 PT-BR no Postgres → fusão por Reciprocal Rank Fusion → threshold + rescue) e devolve `client_tool_result`.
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
    - Chama `SearchKnowledgeUseCase.search(query, params)` com `params = SearchKnowledgeUseCase.defaults()` (`topK=5`, `threshold=0.70`, `maxContextChars=800`).

5. **Recuperação híbrida em paralelo (`Mono.zip`)**

   `SearchKnowledgeUseCase` dispara duas operações concorrentes:

   - **(5a) Embed da query (OpenAI)**: `OpenAIEmbeddingClient.embed(query)`. Normaliza, tenta cache LRU 256 entradas. Miss → `POST /v1/embeddings` (`text-embedding-3-small`, 1536d). Pool TLS quente: 150–250ms. Sem warmup: ~1s.
   - **(5b) BM25 PT-BR (Postgres)**: `KnowledgeRepository.bm25Search(query, topK*5)`. Roda `SELECT id, ts_rank_cd(content_tsv, websearch_to_tsquery('portuguese', $1)) ... LIMIT $2` em índice GIN. Coluna `content_tsv tsvector GENERATED ALWAYS AS (to_tsvector('portuguese', section || ' ' || content)) STORED`. Latência típica 5–25ms.

   `Mono.zip(embedMono, bm25Mono)` aguarda ambos. O custo total é dominado pelo embed HTTP — BM25 cabe inteiro dentro do orçamento dele.

6. **Ranking denso (in-memory, sobre cache de vetores)**

   Cache (`KnowledgeRepository.snapshot()`) carrega `List<KnowledgeVector>` no startup, com `UNION ALL` entre `search_knowledge` (chunks ORIGINAL) e `search_knowledge_paraphrase` (paráfrases pré-geradas no ingest). Cada chunk pode ter N+1 vetores (1 original + N paráfrases).

   `denseRank`:
   - Calcula `norm(queryVec)` uma vez.
   - Itera todos os `KnowledgeVector` (ORIGINAL + PARAPHRASE). Cosine similarity para cada vetor.
   - Aplica **score floor 0.30** (descarta cosine baixo antes da fusão — limpeza grátis, evita ruído no RRF).
   - Dedup por `knowledgeId`: max score vence (paráfrase com cosine maior representa o chunk).
   - Ordena desc. Loga `KNOWLEDGE_HYBRID_DENSE floor=... entries=score:knowledgeId:kind|...`.

7. **Reciprocal Rank Fusion (RRF, k=60)**

   `fuseRRF`:
   - Constrói `denseRankByChunk: Map<Long, Integer>` (rank no ranking denso) e `bm25RankByChunk: Map<Long, Integer>` (rank na lista BM25).
   - Para cada `knowledgeId` na união: `fusedScore = 1/(k + denseRank) + 1/(k + bm25Rank)` (k=60, ausência conta como rank infinito).
   - Ordena desc por `fusedScore`.
   - **Filtro final híbrido**: aceita chunk se `denseScore >= threshold` (0.70) **OU** `bm25Rank <= 3` (BM25 rescue). Permite chunks com cosine 0.30–0.70 entrarem se forem fortes em BM25 (sinal léxico forte). Logs `KNOWLEDGE_HYBRID_BM25 returned=N entries=...` e `KNOWLEDGE_HYBRID_FUSED rrfK=60 entries=...`.

8. **Build do contexto (backend)**
    - `buildContext(results, maxContextChars)` concatena os chunks rankeados em texto plano:
      ```
      [score=0.691 section=Como eu resgato um CDB?]
      <conteúdo do chunk>

      [score=0.684 section=Posso resgatar meu CDB a qualquer momento?]
      <conteúdo do chunk>
      ```
    - Trunca em `maxContextChars=800` para evitar inflar o prompt do LLM ElevenLabs.

9. **Resposta para a tool (backend → ElevenLabs)**
    - `KnowledgeToolProcessor` empacota `{ "results": [...], "context": "..." }` em JSON.
    - `ElevenLabsReactiveClient.handleProviderEvent` faz `tryEmitNext` no `toolResultSink` com payload `{"type":"client_tool_result","tool_call_id":"...","result":"<json>","is_error":false}`.
    - Esse payload sai pelo mesmo WebSocket Convai pelo merge no `outboundPayloads`.
    - Log `LATENCY_TOOL_DISPATCH_MS` mede passos 3→8.

10. **Geração da resposta (ElevenLabs)**
    - LLM agent recebe o `context` + system prompt + histórico.
    - Gera resposta e emite `agent_response_event` (texto) + stream de `audio_event` (PCM).
    - `LATENCY_TOOL_TO_AGENT_RESPONSE_MS` mede do envio do tool result até o `agent_response_event`. Geralmente o gargalo dominante (~1.5–2.5s).

11. **Áudio de volta (ElevenLabs → backend → browser)**
    - Cada `audio_event` vira `ElevenLabsEvent.Audio` no backend, repassado pelo handler WebSocket browser.
    - HTML decoda base64 PCM e toca via Web Audio API.

### Atalhos e decisões importantes do RAG

- **Cache em RAM no startup**: `KnowledgeCacheWarmup` (via `@EventListener(ApplicationReadyEvent.class)`) faz `reloadCache()` antes do primeiro tráfego. Sem ida ao banco em runtime de busca para o lado denso.
- **Pre-warm OpenAI no startup**: dispara um `embed("warmup keepalive")` para pagar TLS handshake + DNS antes do primeiro turn real.
- **Tick periódico**: `@Scheduled(fixedDelay=90s)` chama `embedBatch` (bypassa cache LRU) para manter pool TLS quente. Garante pool dentro do `maxIdleTime=2min`.
- **LRU local**: queries idênticas (raras em voz, comuns em testes/automação) saltam a chamada OpenAI.
- **Hybrid search (paráfrase pré-indexada + BM25 + RRF)**: índice denso cobre paráfrase semântica, índice esparso (BM25 PT-BR) cobre match léxico exato (siglas, nomes próprios, números). RRF (k=60) funde os dois rankings sem precisar normalizar escalas. **BM25 roda em paralelo ao embed (`Mono.zip`)** — cabe inteiro dentro do orçamento HTTP da OpenAI sem custo runtime extra perceptível.
- **Threshold 0.70 + BM25 rescue rank ≤ 3**: chunk passa se cosine ≥ 0.70 **ou** se BM25 colocou ele entre os 3 primeiros. Resgata casos onde a paráfrase do LLM mata o cosine mas o sinal léxico permanece (ex: "CDB liquidez diária" cai pra 0.65 mas BM25 acerta no rank 1).
- **Score floor 0.30**: descarta cosine < 0.30 antes da fusão. Sem custo (1ms), evita que ruído sub-0.30 ganhe RRF score significativo só por estar presente em ambas listas.
- **Paráfrases pré-geradas no ingest (offline)**: `gpt-4.1-nano` gera N=4 variações por chunk durante o upload. Embeddings das paráfrases vão para tabela `search_knowledge_paraphrase`. **Custo runtime zero** — o trabalho aconteceu no ingest, não no turn.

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

- OpenAI `text-embedding-3-small` (1536 dimensões) para embeddings de chunk + paráfrase + query.
- OpenAI `gpt-4.1-nano` para gerar paráfrases no ingest (offline).
- PostgreSQL + `pgvector` (coluna `vector(1536)`) + `tsvector` PT-BR (coluna `content_tsv` GENERATED) + GIN index para BM25.
- Tabela auxiliar `search_knowledge_paraphrase` (N paráfrases por chunk via FK + cascade delete).
- Cache em memória `CopyOnWriteArrayList<KnowledgeVector>` carregado no startup via `KnowledgeCacheWarmup` (UNION ALL chunk + paráfrase).
- Recuperação híbrida: cosine bruta em Java + BM25 PT-BR no Postgres em paralelo (`Mono.zip`), fusão por RRF (k=60).
- Cache LRU de embeddings de query (256 entradas, access-ordered).

### Técnicas avançadas aplicadas

Resumo das técnicas de RAG avançado adotadas (commit `300eb88`):

1. **Paraphrase pre-indexing** — `gpt-4.1-nano` gera N=4 paráfrases por chunk no ingest. Cada paráfrase vira embedding próprio em `search_knowledge_paraphrase`. Cobre variação léxica sem custo runtime.
2. **BM25 PT-BR** — busca esparsa sobre coluna `tsvector` portuguesa + índice GIN. Roda em paralelo ao embed via `Mono.zip`, dentro do orçamento HTTP existente.
3. **Reciprocal Rank Fusion (k=60)** — funde rankings denso (cosine pgvector) e esparso (BM25) por rank, não por score. Dispensa normalização de escalas.
4. **Score floor 0.30 + threshold 0.70** — corte duplo: descarta cosine sub-0.30 antes da fusão, exige confiança 0.70 para responder.
5. **BM25 rescue rank ≤ 3** — top-3 BM25 entra mesmo se o cosine ficar abaixo do threshold. Salva consultas onde sinal léxico (siglas, nomes próprios, números) supera a paráfrase semântica.
6. **Endpoint `/api/knowledge/reload`** + migration `001_hybrid_rag.sql` — operacionaliza re-ingest e recarga de cache sem restart.

**Rejeitadas por custo runtime em cenário de voz:** HyDE, Cohere rerank, agentic routing. Cada ms extra rouba fluidez conversacional. Reservadas para pipelines não-voz.

Substituiu o pipeline ingênuo (cosine bruteforce + threshold 0.55) do commit `c46673b`.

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

| Métrica                                             |  Baseline inicial |  Após threshold/LRU/maxContext |  Após pool TLS + DNS nativo + tick 90s |     Pré-hybrid |  Hybrid (paráfrase + BM25 + RRF) |
|-----------------------------------------------------|------------------:|-------------------------------:|---------------------------------------:|---------------:|---------------------------------:|
| `OPENAI_PREWARM_DONE`                               |             ~2148 |                          ~2608 |                                  ~1761 |           1511 |                            ~1500 |
| `LATENCY_VAD_TO_TOOL_CALL_MS`                       |               n/d |                            241 |                                    191 |             82 |                           70–110 |
| `LATENCY_TOOL_DISPATCH_MS` (RAG completo)           |               n/d |                            920 |                                    421 |            278 |                      **269–470** |
| `LATENCY_TOOL_TO_AGENT_RESPONSE_MS` (LLM Eleven)    |              2970 |                           2172 |                                   2259 |           1481 |                        1400–2300 |
| `LATENCY_USER_TO_AGENT_RESPONSE_MS` (E2E pós-fala)  |             ~3500 |                           2544 |                                   2677 |           1756 |                        1700–2500 |
| Top-1 score (cosine)                                |  n/d (returned=0) |                  0.690 / 0.657 |                          0.676 / 0.648 |  0.691 / 0.684 |            **0.918** (paráfrase) |

Composição E2E do run mais recente (1756ms):

| Etapa                                      |   ms |   % |
|--------------------------------------------|-----:|----:|
| ASR final + LLM ElevenLabs decide tool     |   82 |  5% |
| RAG (embed OpenAI + cosine + buildContext) |  278 | 16% |
| LLM ElevenLabs gera resposta               | 1481 | 84% |
| Round-trips WebSocket                      |  ~15 | ~1% |

**Conclusão**: backend pipeline contribui ~360ms (~20%). Resto é provider externo (LLM ElevenLabs) — não há mais espaço significativo para otimização local sem trocar provider/modelo. Tick periódico + DNS nativo macOS estabilizaram `TOOL_DISPATCH` em ~280–420ms (vs spikes 920ms quando pool TLS evictava entre sessões). Migrar para hybrid (paráfrase pré-indexada + BM25 + RRF) **subiu o Top-1 cosine de 0.69 para 0.92** sem custo runtime perceptível — BM25 cabe em paralelo ao embed, paráfrases são offline. Threshold pôde voltar a 0.70 sem regredir recall.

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
10. **Paráfrases pré-indexadas (offline, ingest-time)**: `OpenAIChatClient.paraphrase` gera N=4 variações naturais por chunk via `gpt-4.1-nano` durante `POST /api/knowledge/upload`. `IngestKnowledgeUseCase` envia `[content + paráfrases]` em **um único** `embedBatch`, persiste original em `search_knowledge` e cada paráfrase em `search_knowledge_paraphrase`. Falha ao gerar paráfrase é tolerada (`onErrorResume` retorna lista vazia) — chunk segue indexado com original-only. **Custo runtime: zero**.
11. **BM25 PT-BR paralelo ao embed**: `Mono.zip(embeddingClient.embed(query), repository.bm25Search(query, topK*5).collectList())`. `bm25Search` consulta índice GIN sobre `content_tsv` (tsvector GENERATED). Latência cabe inteiro dentro dos 150–250ms do embed HTTP. Resultados convivem com o ranking denso via RRF (k=60). Resgate por rank ≤ 3 garante que match léxico forte sobrevive cosine fraco.
12. **Score floor 0.30 + dedup por chunk**: `denseRank` aplica floor antes do RRF e mantém `bestPerChunk` (max score por `knowledgeId`) — paráfrase com cosine maior representa o chunk no ranking final, sem inflar a lista com várias entradas do mesmo chunk.

### Tuning RAG (threshold + diagnóstico)

Properties relevantes em `application.properties`:

```properties
test-voice.openai.chat-model=gpt-4.1-nano
test-voice.knowledge.default-threshold=0.70
test-voice.knowledge.score-floor=0.30
test-voice.knowledge.paraphrases-per-chunk=4
test-voice.knowledge.rrf-k=60
```

Decisões:

- **Threshold subiu 0.55 → 0.70**: com paráfrases pré-indexadas, cosine de paráfrase passa fácil de 0.85–0.95. Threshold 0.70 corta ruído sem perder recall, e o BM25 rescue garante que match léxico forte não morre se cosine ficar 0.55–0.69.
- **Score floor 0.30**: limpeza pré-fusão. Sub-0.30 é ruído puro em PT-BR com `text-embedding-3-small`.
- **N=4 paráfrases por chunk**: equilíbrio entre custo de ingest (~$0.0002/chunk com `gpt-4.1-nano`) e cobertura semântica. Subir N tem retorno decrescente.
- **RRF k=60**: valor padrão da literatura; suaviza a influência relativa do top-1 vs top-N. Mexer só se o ranking final favorecer demais um lado (raro).
- **Logs estruturados**:
   - `KNOWLEDGE_HYBRID_DENSE floor=... entries=score:knowledgeId:kind|...` — ranking denso pós-floor.
   - `KNOWLEDGE_HYBRID_BM25 returned=N entries=score:knowledgeId|...` — top BM25.
   - `KNOWLEDGE_HYBRID_FUSED rrfK=60 entries=fused:knowledgeId:dense=...:bm25Rank=...|...` — ranking final pós-RRF, antes do filtro threshold/rescue.
   - `KNOWLEDGE_SEARCH_DONE query=... topK=... threshold=... returned=... elapsedMs=...` — fim do search.

### Aplicar migration

A migration de habilitação do hybrid (tsvector GENERATED + GIN index + tabela `search_knowledge_paraphrase`) está em `src/main/resources/db/migrations/001_hybrid_rag.sql`. Idempotente (`IF NOT EXISTS`). Aplicar manualmente:

```bash
docker exec -i test-voice-pgvector psql -U test_voice -d test_voice \
  < src/main/resources/db/migrations/001_hybrid_rag.sql
```

Após aplicar, refazer upload do markdown (`POST /api/knowledge/upload`) para gerar paráfrases e popular embeddings.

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
   - Hoje cosine bruta ~10ms em poucas centenas de vetores (chunks + paráfrases). Não é gargalo.
   - Quando virar (>10k vetores), migrar denso para HNSW (ver seção acima). BM25 já está em índice GIN nativo.
   - **BM25 query type**: hoje usamos `websearch_to_tsquery('portuguese', $1)`, que é AND restritivo (lematiza e une todos os termos com `&`). Em queries longas tipo *"fundos de investimento ou renda variável no banco Seubanco"*, vira `'fund' & 'invest' & 'rend' & 'variável' & 'banc' & 'seubanc'` e nenhum chunk casa todos. Ação futura: trocar por `plainto_tsquery` (OR implícito) ou montar query manual com `:* | :*`. Trade-off: mais matches, mais ruído — RRF resolve a ordenação, e o filtro final continua exigindo cosine ≥ threshold ou bm25Rank ≤ 3.
   - **Re-ranker (cross-encoder)** sobre topK do RRF para reordenação fina. Custo runtime extra (50–200ms se rodar local pequeno; 200ms+ se Cohere API). **Não recomendado para voz** — o ganho marginal não justifica o orçamento de latência. Reservar para variantes não-voz da pipeline.
5. **HTTP/2 ou conexão persistente OpenAI**:
   - Já temos `keepAlive(true)` no `HttpClient`. Próximo passo seria HTTP/2 multiplex se OpenAI suportar.

---

## Endpoints auxiliares

```text
GET /api/voice/status
```

Retorna se `ELEVENLABS_API_KEY` e `ELEVENLABS_AGENT_ID` foram encontrados.

```text
POST /api/knowledge/upload      multipart/form-data file=<markdown>
GET  /api/knowledge/search      ?query=...&topK=5&threshold=0.70&maxContextChars=800
GET  /api/knowledge/status      → {cacheChunks, cacheVectors}
POST /api/knowledge/reload      → recarrega cache do banco sem restart
```

`upload` aplica chunking por H2 (`## ...`), gera N=4 paráfrases por chunk via `gpt-4.1-nano`, persiste original + paráfrases com embedding, recarrega cache. Resposta inclui `insertedChunks`, `insertedParaphrases`, `cacheChunks`, `cacheVectors`.

`reload` é útil após aplicar a migration manualmente sem precisar reiniciar a JVM (mas exige re-upload se a migration adicionou tabelas vazias de paráfrase — caso típico em dev).

## CORS

`CorsWebFilter` aceita `http://localhost:*` e `http://127.0.0.1:*`. Para o fluxo principal, frontend e backend rodam no mesmo origin (`http://localhost:8080`).
