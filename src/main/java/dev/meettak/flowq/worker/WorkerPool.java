package dev.meettak.flowq.worker;

import dev.meettak.flowq.core.BoundedTaskQueue;
import dev.meettak.flowq.metrics.MetricsCollector;
import dev.meettak.flowq.scheduler.RetryPolicy;

import java.util.concurrent.atomic.AtomicInteger;

public class WorkerPool {
    private final Thread[] threads;
    private final Worker[] workers;
    private final AtomicInteger activeWorkers = new AtomicInteger(0);
    private volatile boolean started = false;

    public WorkerPool(int nThreads, BoundedTaskQueue queue, RetryPolicy retryPolicy,
                      java.util.function.Consumer<dev.meettak.flowq.core.Task> retryHandler,
                      java.util.function.Consumer<dev.meettak.flowq.core.TaskResult> completionHandler,
                      MetricsCollector metrics) {
        int n = Math.max(1, nThreads);
        threads = new Thread[n];
        workers = new Worker[n];
        for (int i = 0; i < n; i++) {
            Worker w = new Worker("worker-" + i, queue, retryPolicy, retryHandler, completionHandler, metrics);
            workers[i] = w;
            threads[i] = new Thread(() -> {
                activeWorkers.incrementAndGet();
                try { w.run(); } finally { activeWorkers.decrementAndGet(); }
            }, "flowq-worker-" + i);
            threads[i].setDaemon(false);
        }
    }

    public void start() {
        if (started) return;
        for (Thread t : threads) t.start();
        started = true;
    }

    public void shutdown() {
        for (Worker w : workers) w.requestStop();
    }

    public void awaitTermination(long timeoutMs) throws InterruptedException {
        long end = System.currentTimeMillis() + timeoutMs;
        for (Thread t : threads) {
            long left = end - System.currentTimeMillis();
            if (left <= 0) break;
            t.join(left);
        }
    }

    public int activeCount() { return activeWorkers.get(); }
    public int size() { return threads.length; }
}
