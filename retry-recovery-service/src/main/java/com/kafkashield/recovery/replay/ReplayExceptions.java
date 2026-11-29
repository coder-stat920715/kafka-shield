package com.kafkashield.recovery.replay;

/** Container for the replay-specific failures mapped to HTTP statuses by the exception handler. */
public final class ReplayExceptions {

    private ReplayExceptions() {
    }

    public static class NotFound extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public NotFound(String message) {
            super(message);
        }
    }

    /** Replay is not allowed in the record's current state, or the replay limit was reached. */
    public static class Rejected extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public Rejected(String message) {
            super(message);
        }
    }

    public static class PublishFailed extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public PublishFailed(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
