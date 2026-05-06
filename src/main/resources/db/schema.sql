CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS search_knowledge (
    id           BIGSERIAL    PRIMARY KEY,
    source       VARCHAR(255) NOT NULL,
    section      VARCHAR(500),
    content      TEXT         NOT NULL,
    embedding    vector(1536) NOT NULL,
    created_at   TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_search_knowledge_source ON search_knowledge (source);
