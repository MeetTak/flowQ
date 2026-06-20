package dev.meettak.flowq.demo;

import dev.meettak.flowq.FlowQ;
import dev.meettak.flowq.core.Task;
import dev.meettak.flowq.core.TaskResult;
import dev.meettak.flowq.ratelimit.TokenBucketRateLimiter;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class Demo {
    public static void main(String[] args) throws Exception {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(10, 10);
        FlowQ q = new FlowQ(100, Math.max(2, Runtime.getRuntime().availableProcessors()), limiter);
        q.start();

        scenarioBasic(q);
        scenarioPriority(q);
        scenarioRetry(q);
        scenarioRateLimit();
        scenarioBackpressure();

        // let dashboard show final state
        Thread.sleep(2000);
        q.shutdown();
    }

    // Scenario 1 — Basic throughput
    static void scenarioBasic(FlowQ q) throws Exception {
        System.out.println("Scenario 1 — Basic throughput");
        List<CompletableFuture<TaskResult>> futures = new ArrayList<>();
        Random rnd = new Random();
        int count = 200; // reduced from 500 for demo speed
        for (int i = 0; i < count; i++) {
            int sleep = 10 + rnd.nextInt(40);
            Task t = new Task("basic-" + i, () -> {
                try { Thread.sleep(sleep); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }, 5, 0, 3);
            futures.add(q.submitAndTrack(t));
        }
        for (var f : futures) f.join();
        System.out.println("Basic scenario complete");
    }

    // Scenario 2 — Priority scheduling
    static void scenarioPriority(FlowQ q) throws Exception {
        System.out.println("Scenario 2 — Priority scheduling");
        List<Task> tasks = new ArrayList<>();
        List<CompletableFuture<TaskResult>> futures = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            int p = 1 + (i % 10);
            Task t = new Task("prio-" + i, () -> {
                try { Thread.sleep(5); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }, p, 0, 1);
            tasks.add(t);
            futures.add(q.submitAndTrack(t));
        }
        for (var f : futures) f.join();
        tasks.sort(Comparator.comparingLong(Task::startedAt));
        System.out.println("Priority order by start times:");
        tasks.forEach(t -> System.out.println(t.name() + " p=" + t.priority() + " started=" + t.startedAt()));
    }

    // Scenario 3 — Retry on failure
    static void scenarioRetry(FlowQ q) throws Exception {
        System.out.println("Scenario 3 — Retry on failure");
        int count = 10;
        ConcurrentHashMap<String, AtomicInteger> attempts = new ConcurrentHashMap<>();
        List<CompletableFuture<TaskResult>> futures = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String id = "retry-" + i;
            attempts.put(id, new AtomicInteger(0));
            Task t = new Task(id, () -> {
                int a = attempts.get(id).incrementAndGet();
                if (a <= 2) throw new RuntimeException("fail attempt " + a);
            }, 5, 0, 5);
            futures.add(q.submitAndTrack(t));
        }
        for (var f : futures) f.join();
        System.out.println("Retry scenario complete — tasks should have retried and succeeded");
    }

    // Scenario 4 — Rate limiting
    static void scenarioRateLimit() throws Exception {
        System.out.println("Scenario 4 — Rate limiting: see dashboard for paced submission");
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(10, 10);
        for (int i = 0; i < 20; i++) {
            if (limiter.tryAcquire()) {
                System.out.println("submitted " + i + " at " + System.currentTimeMillis());
            } else {
                limiter.acquire();
                System.out.println("submitted (after wait) " + i + " at " + System.currentTimeMillis());
            }
        }
    }

    // Scenario 5 — Backpressure
    static void scenarioBackpressure() throws Exception {
        System.out.println("Scenario 5 — Backpressure: demonstrate blocking producer with small queue");
        Thread t = new Thread(() -> {
            try {
                TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(100, 100);
                FlowQ tiny = new FlowQ(10, 1, limiter);
                tiny.start();
                for (int i = 0; i < 50; i++) {
                    long start = System.currentTimeMillis();
                    Task task = new Task("bp-" + i, () -> {
                        try { Thread.sleep(50); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    }, 5, 0, 1);
                    tiny.submit(task);
                    long took = System.currentTimeMillis() - start;
                    if (took > 10) System.out.println("Producer blocked for " + took + "ms at i=" + i);
                }
                tiny.shutdown();
            } catch (Exception e) { e.printStackTrace(); }
        });
        t.start();
        t.join();
    }
}
