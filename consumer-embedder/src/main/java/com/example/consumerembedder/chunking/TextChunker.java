package com.example.consumerembedder.chunking;

import java.util.ArrayList;
import java.util.List;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.example.consumerembedder.config.AppProperties;

/**
 * Splits text into chunks of at most {@code maxChars}, overlapping by about {@code overlapChars}.
 * Prefers to cut at a paragraph break, then a sentence end, then a space, so words are not split.
 */
@Component
public class TextChunker {

    private final int maxChars;
    private final int overlapChars;

    @Autowired
    public TextChunker(AppProperties props) {
        this(props.chunking().maxChars(), props.chunking().overlapChars());
    }

    public TextChunker(int maxChars, int overlapChars) {
        if (maxChars <= 0 || overlapChars < 0 || overlapChars >= maxChars / 2) {
            throw new IllegalStateException(
                    "Invalid chunking config: need maxChars > 0 and 0 <= overlapChars < maxChars / 2");
        }
        this.maxChars = maxChars;
        this.overlapChars = overlapChars;
    }

    public List<String> chunk(String text) {
        if (text == null || text.isBlank()) {
            return List.of();
        }
        String normalized = text.strip();
        if (normalized.length() <= maxChars) {
            return List.of(normalized);
        }

        List<String> chunks = new ArrayList<>();
        int length = normalized.length();
        int start = 0;
        while (start < length) {
            int end = Math.min(start + maxChars, length);
            if (end < length) {
                end = findBreak(normalized, start, end);
            }
            String chunk = normalized.substring(start, end).strip();
            if (!chunk.isEmpty()) {
                chunks.add(chunk);
            }
            if (end >= length) {
                break;
            }
            start = nextStart(normalized, Math.max(end - overlapChars, start + 1), end);
        }
        return chunks;
    }

    /** Last good cut position in (start + maxChars/2, end]; falls back to a hard cut at end. */
    private int findBreak(String text, int start, int end) {
        int min = start + maxChars / 2;
        for (String separator : new String[] {"\n\n", ". ", "\n", " "}) {
            int idx = text.lastIndexOf(separator, end - separator.length());
            if (idx >= min) {
                return idx + separator.length();
            }
        }
        return end;
    }

    /** Moves the overlap start forward to the beginning of a word, without passing end. */
    private static int nextStart(String text, int start, int end) {
        int pos = start;
        while (pos < end && !Character.isWhitespace(text.charAt(pos - 1))) {
            pos++;
        }
        return pos < end ? pos : start;
    }
}
