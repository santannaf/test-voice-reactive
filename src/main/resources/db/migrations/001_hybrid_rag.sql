-- Migration 001: Hybrid RAG (BM25 PT-BR + paraphrase index)
-- Apply on existing databases:
--   docker exec -i test-voice-pgvector psql -U test_voice -d test_voice < src/main/resources/db/migrations/001_hybrid_rag.sql
-- Idempotent: safe to re-run.

-- 1. Tsvector column on search_knowledge (Portuguese FTS over section + content)
ALTER TABLE search_knowledge
    ADD COLUMN IF NOT EXISTS content_tsv tsvector
        GENERATED ALWAYS AS (
            to_tsvector(
                'portuguese',
                COALESCE(section, '') || ' ' || COALESCE(content, '')
            )
        ) STORED;

-- 2. GIN index for BM25/ts_rank queries
CREATE INDEX IF NOT EXISTS idx_search_knowledge_content_tsv
    ON search_knowledge USING GIN (content_tsv);

-- 3. Paraphrase table — N additional embeddings per chunk for recall
CREATE TABLE IF NOT EXISTS search_knowledge_paraphrase (
    id            BIGSERIAL    PRIMARY KEY,
    knowledge_id  BIGINT       NOT NULL
                                REFERENCES search_knowledge (id)
                                ON DELETE CASCADE,
    text          TEXT         NOT NULL,
    embedding     vector(1536) NOT NULL,
    created_at    TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_paraphrase_knowledge_id
    ON search_knowledge_paraphrase (knowledge_id);
