package com.kafkashield.producer.domain;

import java.util.UUID;

public class JobNotFoundException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public JobNotFoundException(UUID jobId) {
        super("Bulk job " + jobId + " not found");
    }
}
