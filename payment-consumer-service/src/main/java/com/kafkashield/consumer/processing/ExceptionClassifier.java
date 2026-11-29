package com.kafkashield.consumer.processing;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.kafkashield.common.exceptions.KafkaShieldException;
import com.kafkashield.common.exceptions.FailureType;
import java.sql.SQLException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.stereotype.Component;

@Component
public class ExceptionClassifier {

    public FailureClass classify(Throwable error) {
        boolean permanent = false;
        for (Throwable t = error; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (isInfrastructure(t)) {
                return FailureClass.INFRASTRUCTURE;
            }
            if (isPermanent(t)) {
                permanent = true;
            }
        }
        return permanent ? FailureClass.PERMANENT : FailureClass.TRANSIENT;
    }

    private static boolean isInfrastructure(Throwable t) {
        if (t instanceof CannotCreateTransactionException || t instanceof DataAccessResourceFailureException) {
            return true;
        }
        if (t instanceof java.sql.SQLTransientConnectionException || t instanceof java.sql.SQLNonTransientConnectionException) {
            return true;
        }
        if (t instanceof SQLException sql && sql.getSQLState() != null) {
            String state = sql.getSQLState();
            // 08xxx connection exceptions, 57P01 admin shutdown, 57P03 cannot connect now
            return state.startsWith("08") || state.equals("57P01") || state.equals("57P03");
        }
        return false;
    }

    private static boolean isPermanent(Throwable t) {
        if (t instanceof KafkaShieldException e) {
            return e.failureType() == FailureType.PERMANENT;
        }
        return t instanceof JsonProcessingException
                || t instanceof IllegalArgumentException
                || t instanceof DataIntegrityViolationException;
    }
}
