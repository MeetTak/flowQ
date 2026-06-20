package dev.meettak.flowq.core;

import java.util.PriorityQueue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class BoundedTaskQueue {
    private final PriorityQueue<Task> queue = new PriorityQueue<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private final Condition notFull = lock.newCondition();
    private final int capacity;
    private volatile boolean shutdown = false;

    public BoundedTaskQueue() { this(100); }
    public BoundedTaskQueue(int capacity) { this.capacity = capacity; }

    public void enqueue(Task task) throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (queue.size() >= capacity && !shutdown) {
                notFull.await();
            }
            if (shutdown) throw new IllegalStateException("Queue is shutdown");
            queue.offer(task);
            notEmpty.signal();
        } finally {
            lock.unlock();
        }
    }

    public Task dequeue() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (queue.isEmpty()) {
                if (shutdown) return null;
                notEmpty.await();
            }
            Task t = queue.poll();
            notFull.signal();
            return t;
        } finally {
            lock.unlock();
        }
    }

    public boolean tryEnqueue(Task task, long timeoutMs) throws InterruptedException {
        long remaining = timeoutMs * 1_000_000L; // nanos
        lock.lockInterruptibly();
        try {
            while (queue.size() >= capacity && remaining > 0 && !shutdown) {
                remaining = notFull.awaitNanos(remaining);
            }
            if (shutdown || queue.size() >= capacity) return false;
            queue.offer(task);
            notEmpty.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    public int size() { lock.lock(); try { return queue.size(); } finally { lock.unlock(); } }
    public boolean isEmpty() { return size() == 0; }
    public boolean isFull() { lock.lock(); try { return queue.size() >= capacity; } finally { lock.unlock(); } }

    public void shutdown() {
        lock.lock();
        try {
            shutdown = true;
            notEmpty.signalAll();
            notFull.signalAll();
        } finally {
            lock.unlock();
        }
    }
}
