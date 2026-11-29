package com.kafkashield.tracking;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.kafkashield.tracking.query.SortSpec;
import org.junit.jupiter.api.Test;

class SortSpecTest {

    @Test
    void defaultsToNewestFirst() {
        assertThat(SortSpec.parse(null)).isEqualTo(SortSpec.DEFAULT);
        assertThat(SortSpec.parse(" ")).isEqualTo(SortSpec.DEFAULT);
    }

    @Test
    void mapsWhitelistedFieldsAndDirection() {
        assertThat(SortSpec.parse("retryCount,asc")).isEqualTo(new SortSpec("retry_count", "ASC"));
        assertThat(SortSpec.parse("status")).isEqualTo(new SortSpec("processing_status", "DESC"));
    }

    @Test
    void rejectsSqlInjectionAndUnknownFields() {
        assertThatThrownBy(() -> SortSpec.parse("event_id; DROP TABLE message_tracking")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SortSpec.parse("status,sideways")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SortSpec.parse("a,b,c")).isInstanceOf(IllegalArgumentException.class);
    }
}
