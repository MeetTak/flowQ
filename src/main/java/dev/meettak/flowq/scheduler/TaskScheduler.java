package dev.meettak.flowq.scheduler;

import dev.meettak.flowq.core.BoundedTaskQueue;
import dev.meettak.flowq.core.Task;
import dev.meettak.flowq.core.TaskResult;
import dev.meettak.flowq.metrics.MetricsCollector;
import dev.meettak.flowq.worker.WorkerPool;

import java.util.Map;
import java.util.concurrent.*;

public class TaskScheduler {
    private final BoundedTaskQueue queue;
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "flowq-timer"); t.setDaemon(true); return t; });
    private final Map<String, CompletableFuture<TaskResult>> futures = new ConcurrentHashMap<>();
    private final RetryPolicy retryPolicy;

    public TaskScheduler(BoundedTaskQueue queue, RetryPolicy retryPolicy) {
        this.queue = queue;
        this.retryPolicy = retryPolicy;
    }

    public void submit(Task task) throws InterruptedException {
        if (task.delayMs() <= 0) {
            queue.enqueue(task);
        } else {
            timer.schedule(() -> {
                try { queue.enqueue(task); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }, task.delayMs(), TimeUnit.MILLISECONDS);
        }
    }

    public void submitWithPriority(Task task, int priority) throws InterruptedException {
        Task t = task; // priority already set on creation in this impl
        submit(t);
    }

    public CompletableFuture<TaskResult> submitAndTrack(Task task) throws InterruptedException {
        CompletableFuture<TaskResult> f = new CompletableFuture<>();
        futures.put(task.id(), f);
        submit(task);
        return f;
    }

    // Called by Worker via the completion handler
    public void complete(TaskResult r) {
        CompletableFuture<TaskResult> f = futures.remove(r.id());
        if (f != null) f.complete(r);
    }

    // Called by Worker to schedule retrying tasks
    public void scheduleRetry(Task task) {
        long delay = task.delayMs();
        timer.schedule(() -> {
            try { queue.enqueue(task); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }, delay, TimeUnit.MILLISECONDS);
    }

    public void shutdown() {
        timer.shutdownNow();
    }
}
