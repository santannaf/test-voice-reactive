package santannaf.demo.testvoicereactive.voice.entities;

public record SearchParams(
        int topK,
        double threshold,
        int maxContextChars
) {

    public static SearchParams of(int topK, double threshold, int maxContextChars) {
        var safeTopK = topK <= 0 ? 5 : topK;
        var safeThreshold = threshold < 0.0 ? 0.0 : Math.min(threshold, 1.0);
        var safeMax = maxContextChars <= 0 ? 2000 : maxContextChars;
        return new SearchParams(safeTopK, safeThreshold, safeMax);
    }
}
