package dev.meettak.flowq.core;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public class Task implements Comparable<Task> {
    private final String id;
    private final String name;
    private final Runnable payload;
    private final int priority;
    private long delayMs;
    private final int maxRetries;

    private volatile TaskStatus status = TaskStatus.PENDING;
    private volatile long submittedAt = Instant.now().toEpochMilli();
    private volatile long startedAt = -1;
    private volatile long completedAt = -1;
    private volatile int attemptCount = 0;

    public Task(String name, Runnable payload, int priority, long delayMs, int maxRetries) {
        this.id = UUID.randomUUID().toString();
        this.name = Objects.requireNonNull(name);
        this.payload = Objects.requireNonNull(payload);
        this.priority = Math.max(1, Math.min(10, priority));
        this.delayMs = Math.max(0, delayMs);
        this.maxRetries = Math.max(0, maxRetries);
        this.submittedAt = Instant.now().toEpochMilli();
    }

    public String id() { return id; }
    public String name() { return name; }
    public Runnable payload() { return payload; }
    public int priority() { return priority; }
    public long delayMs() { return delayMs; }
    public int maxRetries() { return maxRetries; }

    public TaskStatus status() { return status; }
    public void setStatus(TaskStatus s) { this.status = s; }

    public long submittedAt() { return submittedAt; }
    public void setSubmittedAt(long t) { this.submittedAt = t; }
    public long startedAt() { return startedAt; }
    public void setStartedAt(long t) { this.startedAt = t; }
    public long completedAt() { return completedAt; }
    public void setCompletedAt(long t) { this.completedAt = t; }

    public int attemptCount() { return attemptCount; }
    public int incrementAttempt() { return ++attemptCount; }

    public void setDelayMs(long d) { this.delayMs = d; }

    @Override
    public int compareTo(Task o) {
        if (this.priority != o.priority) return Integer.compare(o.priority, this.priority);
        return Long.compare(this.submittedAt, o.submittedAt);
    }

    @Override
    public String toString() {
        return "Task{" + id + "," + name + ",p=" + priority +",attempts="+attemptCount+"}";
    }
}
