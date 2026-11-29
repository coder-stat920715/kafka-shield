package com.kafkashield.consumer.processing;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.core.JsonParseException;
import com.kafkashield.common.exceptions.PermanentProcessingException;
import com.kafkashield.common.exceptions.TransientProcessingException;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import org.junit.jupiter.api.Test;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.CannotCreateTransactionException;

class ExceptionClassifierTest {

    private final ExceptionClassifier classifier = new ExceptionClassifier();

    @Test
    void validationAndBusinessErrorsArePermanent() {
        assertThat(classifier.classify(new PermanentProcessingException("X", "bad"))).isEqualTo(FailureClass.PERMANENT);
        assertThat(classifier.classify(new IllegalArgumentException("bad"))).isEqualTo(FailureClass.PERMANENT);
        assertThat(classifier.classify(new DataIntegrityViolationException("bad"))).isEqualTo(FailureClass.PERMANENT);
        assertThat(classifier.classify(new PermanentProcessingException("MALFORMED", "m", new JsonParseException(null, "x"))))
            .isEqualTo(FailureClass.PERMANENT);
    }

    @Test
    void explicitTransientAndLockErrorsAreTransient() {
        assertThat(classifier.classify(new TransientProcessingException("t", null))).isEqualTo(FailureClass.TRANSIENT);
        assertThat(classifier.classify(new CannotAcquireLockException("deadlock"))).isEqualTo(FailureClass.TRANSIENT);
    }

    @Test
    void unknownErrorsDefaultToTransientSoTheyGetBoundedRetries() {
        assertThat(classifier.classify(new IllegalStateException("???"))).isEqualTo(FailureClass.TRANSIENT);
    }

    @Test
    void databaseUnreachableIsInfrastructureNotRetryBudget() {
        Throwable hikari = new SQLTransientConnectionException("Connection is not available, request timed out");
        assertThat(classifier.classify(new CannotCreateTransactionException("no tx", hikari)))
            .isEqualTo(FailureClass.INFRASTRUCTURE);
        assertThat(classifier.classify(new RuntimeException("wrapped", new SQLException("down", "08006"))))
            .isEqualTo(FailureClass.INFRASTRUCTURE);
    }

    @Test
    void infrastructureWinsOverPermanentInTheSameCauseChain() {
        Throwable chain = new PermanentProcessingException("X", "bad", new SQLException("down", "57P01"));
        assertThat(classifier.classify(chain)).isEqualTo(FailureClass.INFRASTRUCTURE);
    }
}
