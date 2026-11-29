package com.kafkashield.common.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import org.junit.jupiter.api.Test;

class TopicsTest {

    @Test
    void topicNamesAreUnique() throws IllegalAccessException {
        List<String> names = new ArrayList<>();
        for (Field f : Topics.class.getDeclaredFields()) {
            if (Modifier.isStatic(f.getModifiers()) && f.getType() == String.class) {
                names.add((String) f.get(null));
            }
        }
        assertThat(names).hasSize(7);
        assertThat(new HashSet<>(names)).hasSameSizeAs(names);
    }

    @Test
    void statusesMatchSpecification() {
        assertThat(ProcessingStatus.values()).extracting(Enum::name)
            .containsExactly("RECEIVED", "PROCESSING", "SUCCESS", "FAILED",
                "RETRY_PENDING", "DLT", "REPLAYED");
    }
}
