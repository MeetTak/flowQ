package dev.meettak.flowq.ratelimit;

import java.util.concurrent.locks.ReentrantLock;

public class TokenBucketRateLimiter {
    private final long capacity;
    private final long refillPerSecond;
    private volatile long tokens;
    private volatile long lastRefillTs;
    private final ReentrantLock lock = new ReentrantLock();
    private final java.util.concurrent.locks.Condition tokenAvailable = lock.newCondition();

    public TokenBucketRateLimiter(long capacity, long refillPerSecond) {
        this.capacity = capacity;
        this.refillPerSecond = refillPerSecond;
        this.tokens = capacity;
        this.lastRefillTs = System.nanoTime();
    }

    private void refill() {
        long now = System.nanoTime();
        long elapsedNanos = now - lastRefillTs;
        if (elapsedNanos <= 0) return;
        long toAdd = (elapsedNanos * refillPerSecond) / 1_000_000_000L;
        if (toAdd > 0) {
            tokens = Math.min(capacity, tokens + toAdd);
            lastRefillTs = now;
        }
    }

    public boolean tryAcquire() {
        lock.lock();
        try {
            refill();
            if (tokens > 0) { tokens--; return true; }
            return false;
        } finally { lock.unlock(); }
    }

    public void acquire() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (true) {
                refill();
                if (tokens > 0) { tokens--; return; }
                long nanosPerToken = 1_000_000_000L / Math.max(1, refillPerSecond);
                long now = System.nanoTime();
                long elapsed = now - lastRefillTs;
                long waitNanos = nanosPerToken - elapsed;
                if (waitNanos <= 0) waitNanos = nanosPerToken;
                tokenAvailable.awaitNanos(waitNanos);
            }
        } finally {
            lock.unlock();
        }
    }

    private void signalIfNeeded() {
        lock.lock();
        try { tokenAvailable.signalAll(); } finally { lock.unlock(); }
    }
}
