package dev.meettak.flowq.metrics;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class MetricsCollector {
    private final AtomicLong totalTasksSubmitted = new AtomicLong();
    private final AtomicLong totalTasksCompleted = new AtomicLong();
    private final AtomicLong totalTasksFailed = new AtomicLong();
    private final AtomicLong totalTasksRetried = new AtomicLong();
    private final AtomicLong totalWaitTimeMs = new AtomicLong();
    private final AtomicInteger peakQueueDepth = new AtomicInteger();
    private final AtomicInteger activeWorkers = new AtomicInteger();
    private final int totalWorkers;

    public MetricsCollector(int totalWorkers) { this.totalWorkers = totalWorkers; }

    public void incrementSubmitted() { totalTasksSubmitted.incrementAndGet(); }
    public void incrementCompleted() { totalTasksCompleted.incrementAndGet(); }
    public void incrementFailed() { totalTasksFailed.incrementAndGet(); }
    public void incrementRetried() { totalTasksRetried.incrementAndGet(); }
    public void addWait(long ms) { totalWaitTimeMs.addAndGet(ms); }
    public void updatePeakDepth(int depth) { peakQueueDepth.updateAndGet(p -> Math.max(p, depth)); }
    public void setActiveWorkers(int n) { activeWorkers.set(n); }

    public long totalSubmitted() { return totalTasksSubmitted.get(); }
    public long totalCompleted() { return totalTasksCompleted.get(); }
    public long totalFailed() { return totalTasksFailed.get(); }
    public long totalRetried() { return totalTasksRetried.get(); }
    public long totalWaitMs() { return totalWaitTimeMs.get(); }
    public int peakDepth() { return peakQueueDepth.get(); }
    public double avgWaitMs() { long c = totalTasksCompleted.get(); return c == 0 ? 0.0 : (double) totalWaitTimeMs.get() / c; }
    public double throughput(long windowMs) { return totalTasksCompleted.get() / (Math.max(1, windowMs) / 1000.0); }
    public double workerUtilization() { return (double) activeWorkers.get() / totalWorkers * 100.0; }
}
