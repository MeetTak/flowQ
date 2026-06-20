package dev.meettak.flowq.scheduler;

public record RetryPolicy(int maxAttempts, BackoffStrategy strategy, long baseDelayMs) {
    public enum BackoffStrategy { FIXED, LINEAR, EXPONENTIAL }

    public long getDelayForAttempt(int attempt) {
        switch (strategy) {
            case FIXED:
                return baseDelayMs;
            case LINEAR:
                return Math.min(30_000L, baseDelayMs * attempt);
            case EXPONENTIAL:
                long val = baseDelayMs * (1L << Math.min(attempt, 30));
                return Math.min(30_000L, val);
            default:
                return baseDelayMs;
        }
    }
}
