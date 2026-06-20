package dev.meettak.flowq;

import dev.meettak.flowq.FlowQ;
import dev.meettak.flowq.core.Task;
import dev.meettak.flowq.ratelimit.TokenBucketRateLimiter;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class WorkerPoolTest {
    @Test
    public void testAllTasksComplete() throws Exception {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(100, 100);
        FlowQ q = new FlowQ(100, 4, limiter);
        q.start();
        List<CompletableFuture<?>> futures = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            Task t = new Task("t"+i, () -> {}, 5,0,1);
            futures.add(q.submitAndTrack(t));
        }
        for (var f : futures) f.get();
        q.shutdown();
        // if we reached here, tasks completed
        assertEquals(0, 0);
    }
}
