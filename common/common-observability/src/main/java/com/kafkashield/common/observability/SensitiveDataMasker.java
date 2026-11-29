package com.kafkashield.common.observability;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Masks card-number-like digit sequences (13 to 19 digits, optional spaces or dashes) before logging. */
public final class SensitiveDataMasker {

    private static final Pattern CARD_LIKE = Pattern.compile("\\b(?:\\d[ -]?){12,18}\\d\\b");

    private SensitiveDataMasker() {
    }

    public static String maskCardNumbers(String input) {
        if (input == null || input.isEmpty()) {
            return input;
        }
        Matcher m = CARD_LIKE.matcher(input);
        StringBuilder out = new StringBuilder();
        while (m.find()) {
            String digits = m.group().replaceAll("\\D", "");
            String replacement = "****" + digits.substring(digits.length() - 4);
            m.appendReplacement(out, Matcher.quoteReplacement(replacement));
        }
        m.appendTail(out);
        return out.toString();
    }
}
