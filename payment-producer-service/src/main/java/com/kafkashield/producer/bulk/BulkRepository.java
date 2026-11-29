package com.kafkashield.producer.bulk;

import com.kafkashield.producer.web.dto.BulkJobResponse;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class BulkRepository {

    private final JdbcTemplate jdbc;

    public BulkRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void createJob(UUID jobId, int requestedCount) {
        jdbc.update("INSERT INTO bulk_job(job_id, requested_count) VALUES (?, ?)", jobId, requestedCount);
    }

    public void updateProgress(UUID jobId, int generated) {
        jdbc.update("UPDATE bulk_job SET generated_count = ?, updated_at = now() WHERE job_id = ?", generated, jobId);
    }

    public void complete(UUID jobId) {
        jdbc.update("UPDATE bulk_job SET status = 'COMPLETED', updated_at = now() WHERE job_id = ?", jobId);
    }

    public void fail(UUID jobId, String error) {
        String trimmed = error == null ? null : (error.length() > 1000 ? error.substring(0, 1000) : error);
        jdbc.update("UPDATE bulk_job SET status = 'FAILED', error = ?, updated_at = now() WHERE job_id = ?",
                trimmed, jobId);
    }

    public Optional<BulkJobResponse> find(UUID jobId) {
        return jdbc.query(
                "SELECT job_id, requested_count, generated_count, status, error, created_at, updated_at "
                        + "FROM bulk_job WHERE job_id = ?",
                (rs, n) -> new BulkJobResponse(
                        (UUID) rs.getObject("job_id"),
                        rs.getInt("requested_count"),
                        rs.getInt("generated_count"),
                        rs.getString("status"),
                        rs.getString("error"),
                        rs.getTimestamp("created_at").toInstant(),
                        rs.getTimestamp("updated_at").toInstant()),
                jobId).stream().findFirst();
    }
}
