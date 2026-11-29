package com.kafkashield.tracking;

import static org.assertj.core.api.Assertions.assertThat;

import com.kafkashield.common.events.ProcessingStatus;
import com.kafkashield.common.events.TrackingEventV1;
import com.kafkashield.tracking.config.TrackingProperties;
import com.kafkashield.tracking.ingest.TrackingWriter;
import com.kafkashield.tracking.query.MessageQueryRepository;
import com.kafkashield.tracking.query.PageResponse;
import com.kafkashield.tracking.query.MessageView;
import com.kafkashield.tracking.query.SearchCriteria;
import com.kafkashield.tracking.query.SortSpec;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Real PostgreSQL, manual wiring (no Spring context). Skipped, not passed, without Docker. */
@Testcontainers(disabledWithoutDocker = true)
class TrackingWriterIT {

    @Container
    static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:17");

    static JdbcTemplate jdbc;
    static TrackingWriter writer;
    static MessageQueryRepository queries;

    @BeforeAll
    static void init() {
        Flyway.configure().dataSource(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword())
            .locations("classpath:db/migration").load().migrate();
        DriverManagerDataSource ds = new DriverManagerDataSource(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword());
        jdbc = new JdbcTemplate(ds);
        writer = new TrackingWriter(jdbc, new TransactionTemplate(new DataSourceTransactionManager(ds)),
            new TrackingProperties("payment-audit-events", "payment-events-dlt", 5000, 1, List.of()));
        queries = new MessageQueryRepository(jdbc);
    }

    private static TrackingEventV1 event(UUID id, ProcessingStatus status, int retry, Instant at, String retryTopic,
                                         String exception) {
        return new TrackingEventV1(id, UUID.randomUUID(), "corr-1", null, "payment-events", 1, 10L, "g", status, retry,
            exception, exception == null ? null : "msg", at.minusSeconds(5), at.minusSeconds(4), at.minusSeconds(3), at,
            at, retryTopic, status == ProcessingStatus.DLT ? "PERMANENT" : null, null, null, null);
    }

    @Test
    void fullLifecycleKeepsEveryErrorInHistoryWhileTheReadModelShowsTheLatestState() {
        UUID id = UUID.randomUUID();
        Instant t0 = Instant.now().minusSeconds(60);
        writer.writeBatch(List.of(
            event(id, ProcessingStatus.RETRY_PENDING, 0, t0, "payment-events-retry-1s", "java.lang.IllegalStateException"),
            event(id, ProcessingStatus.RETRY_PENDING, 1, t0.plusSeconds(2), "payment-events-retry-5s", "java.lang.IllegalStateException"),
            event(id, ProcessingStatus.SUCCESS, 2, t0.plusSeconds(10), null, null)));

        MessageView v = queries.findById(id).orElseThrow();
        assertThat(v.processingStatus()).isEqualTo("SUCCESS");
        assertThat(v.retryCount()).isEqualTo(2);
        assertThat(v.exceptionType()).isEqualTo("java.lang.IllegalStateException");
        assertThat(queries.history(id)).hasSize(5);   // 3 processing + 2 retry rows
    }

    @Test
    void staleEventNeverOverwritesNewerState() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();
        writer.writeBatch(List.of(event(id, ProcessingStatus.SUCCESS, 0, now, null, null)));
        writer.writeBatch(List.of(event(id, ProcessingStatus.RETRY_PENDING, 0, now.minusSeconds(30), "payment-events-retry-1s", "x")));
        assertThat(queries.findById(id).orElseThrow().processingStatus()).isEqualTo("SUCCESS");
    }

    @Test
    void dltEventIsRecordedInDltHistoryAndSearchable() {
        UUID id = UUID.randomUUID();
        writer.writeBatch(List.of(event(id, ProcessingStatus.DLT, 3, Instant.now(), null, "com.kafkashield.PermanentProcessingException")));

        assertThat(jdbc.queryForObject("SELECT count(*) FROM message_dlt_history WHERE event_id = ?", Long.class, id)).isEqualTo(1L);
        PageResponse<MessageView> page = queries.search(new SearchCriteria(null, null, "DLT", null, null, null), null, 0, 10,
            SortSpec.parse("lastUpdated,desc"));
        assertThat(page.content()).extracting(MessageView::eventId).contains(id);
        assertThat(page.totalElements()).isGreaterThanOrEqualTo(1);
    }

    @Test
    void replayEventAddsReplayHistoryWithoutChangingStatus() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now().minusSeconds(20);
        writer.writeBatch(List.of(event(id, ProcessingStatus.DLT, 3, now, null, "x")));
        UUID replayId = UUID.randomUUID();
        writer.writeBatch(List.of(new TrackingEventV1(id, null, null, null, "payment-events", 1, 10L, null,
            ProcessingStatus.REPLAYED, 1, null, null, null, null, null, null, now.plusSeconds(5), null, null,
            replayId.toString(), 1, "alice")));

        assertThat(queries.findById(id).orElseThrow().processingStatus()).isEqualTo("DLT");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM message_replay_history WHERE event_id = ? AND requested_by = 'alice'",
            Long.class, id)).isEqualTo(1L);
    }

    @Test
    void paginationAndStatisticsWork() {
        for (int i = 0; i < 5; i++) {
            writer.writeBatch(List.of(event(UUID.randomUUID(), ProcessingStatus.SUCCESS, 0, Instant.now(), null, null)));
        }
        PageResponse<MessageView> p = queries.search(new SearchCriteria(null, null, "SUCCESS", null, null, null), null, 0, 2,
            SortSpec.parse("lastUpdated,asc"));
        assertThat(p.content()).hasSize(2);
        assertThat(p.totalPages()).isGreaterThanOrEqualTo(3);
        assertThat(queries.statistics()).containsKeys("countByStatus", "total", "failedLast24h", "avgProcessingMillis");
    }
}
