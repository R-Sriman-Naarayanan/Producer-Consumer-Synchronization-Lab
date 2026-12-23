package edu.osdemo.producerconsumer.worker;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe observability state shared by background workers and the JavaFX UI thread.
 * Atomic counters avoid lock-based read-modify-write races, while volatile fields provide
 * cross-thread memory visibility and happen-before publication of status/thread changes.
 */
public final class WorkerState {
    private final String name;
    private final WorkerRole role;
    // Lock-free, atomic incrementAndGet avoids producer/consumer read-modify-write races.
    private final AtomicLong itemCount = new AtomicLong();
    // Volatile writes are immediately visible across threads, preventing stale UI reads.
    private volatile String status = "IDLE";
    private volatile Thread thread;

    public WorkerState(String name, WorkerRole role) {
        this.name = name;
        this.role = role;
    }

    public String name() {
        return name;
    }

    public WorkerRole role() {
        return role;
    }

    public long itemCount() {
        return itemCount.get();
    }

    public void incrementItemCount() {
        itemCount.incrementAndGet();
    }

    public String status() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public Thread thread() {
        return thread;
    }

    public void setThread(Thread thread) {
        this.thread = thread;
    }
}
