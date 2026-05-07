package santannaf.demo.testvoicereactive.voice.entities;

public record KnowledgeVector(
        Long knowledgeId,
        String source,
        String section,
        String content,
        Kind kind,
        String text,
        float[] embedding
) {

    public enum Kind {
        ORIGINAL,
        PARAPHRASE
    }
}
