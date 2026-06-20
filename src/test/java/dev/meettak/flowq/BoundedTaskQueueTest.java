package dev.meettak.flowq;

import dev.meettak.flowq.core.BoundedTaskQueue;
import dev.meettak.flowq.core.Task;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class BoundedTaskQueueTest {
    @Test
    public void testEnqueueDequeue_maintainsPriorityOrder() throws Exception {
        BoundedTaskQueue q = new BoundedTaskQueue(10);
        Task low = new Task("low", () -> {}, 1,0,0);
        Task high = new Task("high", () -> {}, 10,0,0);
        q.enqueue(low);
        q.enqueue(high);
        Task t1 = q.dequeue();
        Task t2 = q.dequeue();
        assertEquals("high", t1.name());
        assertEquals("low", t2.name());
    }
}
