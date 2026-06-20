package dev.meettak.flowq.worker;

import dev.meettak.flowq.core.BoundedTaskQueue;
import dev.meettak.flowq.core.Task;
import dev.meettak.flowq.core.TaskResult;
import dev.meettak.flowq.core.TaskStatus;
import dev.meettak.flowq.scheduler.RetryPolicy;
import dev.meettak.flowq.metrics.MetricsCollector;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

public class Worker implements Runnable {
    private final String name;
    private final BoundedTaskQueue queue;
    private final RetryPolicy retryPolicy;
    private final Consumer<Task> retryHandler;
    private final Consumer<TaskResult> completionHandler;
    private final MetricsCollector metrics;
    private final AtomicBoolean stopRequested = new AtomicBoolean(false);

    private long tasksCompleted = 0;
    private long tasksFailed = 0;
    private long totalWaitMs = 0;

    public Worker(String name, BoundedTaskQueue queue, RetryPolicy retryPolicy,
                  Consumer<Task> retryHandler, Consumer<TaskResult> completionHandler,
                  MetricsCollector metrics) {
        this.name = name;
        this.queue = queue;
        this.retryPolicy = retryPolicy;
        this.retryHandler = retryHandler;
        this.completionHandler = completionHandler;
        this.metrics = metrics;
    }

    public void requestStop() { stopRequested.set(true); }

    @Override
    public void run() {
        try {
            while (!stopRequested.get()) {
                Task task = queue.dequeue();
                if (task == null) break; // shutdown
                long startWait = Instant.now().toEpochMilli() - task.submittedAt();
                totalWaitMs += Math.max(0, startWait);
                task.setStartedAt(Instant.now().toEpochMilli());
                task.setStatus(TaskStatus.RUNNING);
                try {
                    task.incrementAttempt();
                    task.payload().run();
                    task.setStatus(TaskStatus.DONE);
                    task.setCompletedAt(Instant.now().toEpochMilli());
                    tasksCompleted++;
                    metrics.incrementCompleted();
                    completionHandler.accept(new TaskResult(task.id(), true, null));
                } catch (Throwable ex) {
                    tasksFailed++;
                    metrics.incrementFailed();
                    if (task.attemptCount() <= task.maxRetries()) {
                        task.setStatus(TaskStatus.RETRYING);
                        metrics.incrementRetried();
                        long delay = retryPolicy.getDelayForAttempt(task.attemptCount());
                        task.setDelayMs(delay);
                        retryHandler.accept(task);
                    } else {
                        task.setStatus(TaskStatus.FAILED);
                        task.setCompletedAt(Instant.now().toEpochMilli());
                        completionHandler.accept(new TaskResult(task.id(), false, ex));
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
