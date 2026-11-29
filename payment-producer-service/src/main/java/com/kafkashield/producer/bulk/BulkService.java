package com.kafkashield.producer.bulk;

import com.kafkashield.producer.config.ProducerProperties;
import com.kafkashield.producer.domain.JobNotFoundException;
import com.kafkashield.producer.web.dto.BulkJobResponse;
import com.kafkashield.producer.web.dto.BulkPaymentRequest;
import java.util.UUID;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.stereotype.Service;

@Service
public class BulkService {

    private final BulkRepository jobs;
    private final BulkJobRunner runner;
    private final ProducerProperties properties;

    public BulkService(BulkRepository jobs, BulkJobRunner runner, ProducerProperties properties) {
        this.jobs = jobs;
        this.runner = runner;
        this.properties = properties;
    }

    public UUID start(BulkPaymentRequest request) {
        if (request.count() > properties.bulkMaxCount()) {
            throw new IllegalArgumentException("count must not exceed " + properties.bulkMaxCount());
        }
        UUID jobId = UUID.randomUUID();
        jobs.createJob(jobId, request.count());
        try {
            runner.run(jobId, request.count(), request.effectiveAccountPoolSize());
        } catch (TaskRejectedException e) {
            jobs.fail(jobId, "Rejected: too many bulk jobs queued");
            throw e;
        }
        return jobId;
    }

    public BulkJobResponse get(UUID jobId) {
        return jobs.find(jobId).orElseThrow(() -> new JobNotFoundException(jobId));
    }
}
