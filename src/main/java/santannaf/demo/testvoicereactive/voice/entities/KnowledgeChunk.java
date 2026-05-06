package santannaf.demo.testvoicereactive.voice.entities;

public record KnowledgeChunk(
        Long id,
        String source,
        String section,
        String content,
        float[] embedding
) {
}
