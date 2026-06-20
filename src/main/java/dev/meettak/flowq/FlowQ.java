package dev.meettak.flowq;

import dev.meettak.flowq.core.BoundedTaskQueue;
import dev.meettak.flowq.core.Task;
import dev.meettak.flowq.core.TaskResult;
import dev.meettak.flowq.metrics.LiveDashboard;
import dev.meettak.flowq.metrics.MetricsCollector;
import dev.meettak.flowq.ratelimit.TokenBucketRateLimiter;
import dev.meettak.flowq.scheduler.RetryPolicy;
import dev.meettak.flowq.scheduler.TaskScheduler;
import dev.meettak.flowq.worker.WorkerPool;

import java.util.concurrent.CompletableFuture;

public class FlowQ {
    private final BoundedTaskQueue queue;
    private final RetryPolicy retryPolicy;
    private final MetricsCollector metrics;
    private final TaskScheduler scheduler;
    private final WorkerPool pool;
    private final TokenBucketRateLimiter rateLimiter;
    private final Thread dashboardThread;
    private final LiveDashboard dashboard;

    public FlowQ(int queueCapacity, int workers, TokenBucketRateLimiter rateLimiter) {
        this.queue = new BoundedTaskQueue(queueCapacity);
        this.retryPolicy = new RetryPolicy(3, RetryPolicy.BackoffStrategy.EXPONENTIAL, 200);
        this.metrics = new MetricsCollector(Math.max(1, workers));
        this.scheduler = new TaskScheduler(queue, retryPolicy);
        this.pool = new WorkerPool(workers, queue, retryPolicy, scheduler::scheduleRetry, scheduler::complete, metrics);
        this.rateLimiter = rateLimiter;
        this.dashboard = new LiveDashboard(metrics, queue, pool);
        this.dashboardThread = new Thread(dashboard, "flowq-dashboard");
        this.dashboardThread.setDaemon(true);
    }

    public void start() {
        pool.start();
        dashboardThread.start();
    }

    public void shutdown() throws InterruptedException {
        queue.shutdown();
        scheduler.shutdown();
        pool.shutdown();
        pool.awaitTermination(10_000);
        dashboard.stop();
        dashboardThread.interrupt();
    }

    public void submit(Task task) throws InterruptedException {
        if (rateLimiter != null) rateLimiter.acquire();
        metrics.incrementSubmitted();
        scheduler.submit(task);
    }

    public CompletableFuture<TaskResult> submitAndTrack(Task task) throws InterruptedException {
        if (rateLimiter != null) rateLimiter.acquire();
        metrics.incrementSubmitted();
        return scheduler.submitAndTrack(task);
    }
}
