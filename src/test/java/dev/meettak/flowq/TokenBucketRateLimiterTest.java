package dev.meettak.flowq;

import dev.meettak.flowq.ratelimit.TokenBucketRateLimiter;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class TokenBucketRateLimiterTest {
    @Test
    public void testTryAcquireAndRefill() throws Exception {
        TokenBucketRateLimiter r = new TokenBucketRateLimiter(2, 1);
        assertTrue(r.tryAcquire());
        assertTrue(r.tryAcquire());
        assertFalse(r.tryAcquire());
        // wait ~1s for refill
        Thread.sleep(1100);
        assertTrue(r.tryAcquire());
    }
}
