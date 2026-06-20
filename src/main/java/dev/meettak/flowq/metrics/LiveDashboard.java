package dev.meettak.flowq.metrics;

import dev.meettak.flowq.core.BoundedTaskQueue;
import dev.meettak.flowq.worker.WorkerPool;

public class LiveDashboard implements Runnable {
    private final MetricsCollector metrics;
    private final BoundedTaskQueue queue;
    private final WorkerPool pool;
    private volatile boolean running = true;

    public LiveDashboard(MetricsCollector metrics, BoundedTaskQueue queue, WorkerPool pool) {
        this.metrics = metrics; this.queue = queue; this.pool = pool;
    }

    public void stop() { running = false; }

    @Override
    public void run() {
        while (running) {
            try {
                int depth = queue.size();
                metrics.updatePeakDepth(depth);
                metrics.setActiveWorkers(pool.activeCount());
                System.out.println("┌─────────────────── FlowQ Live Dashboard ────────────────────┐");
                System.out.printf("│  Queue Depth: %4d / %3d      Workers Active: %3d / %3d       │%n",
                        depth, 100, pool.activeCount(), pool.size());
                System.out.printf("│  Submitted: %6d           Completed: %6d          │%n",
                        metrics.totalSubmitted(), metrics.totalCompleted());
                System.out.printf("│  Failed: %6d             Retried: %6d           │%n",
                        metrics.totalFailed(), metrics.totalRetried());
                System.out.printf("│  Throughput: %6.2f tasks/s  Avg Wait: %8.2fms         │%n",
                        metrics.throughput(1000), metrics.avgWaitMs());
                System.out.printf("│  Worker Util: %6.2f%%         Peak Depth: %6d           │%n",
                        metrics.workerUtilization(), metrics.peakDepth());
                System.out.println("└─────────────────────────────────────────────────────────────┘");
                Thread.sleep(1000);
            } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
        }
    }
}
