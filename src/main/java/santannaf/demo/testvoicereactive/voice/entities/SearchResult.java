package santannaf.demo.testvoicereactive.voice.entities;

public record SearchResult(
        KnowledgeChunk chunk,
        double score
) {
}
