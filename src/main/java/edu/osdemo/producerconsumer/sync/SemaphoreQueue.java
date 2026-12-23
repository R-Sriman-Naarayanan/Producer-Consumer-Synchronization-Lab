package edu.osdemo.producerconsumer.sync;

import edu.osdemo.producerconsumer.model.Message;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Classic Silberschatz counting-semaphore bounded-buffer solution with a mutex:
 * {@code emptySlots} is {@code empty} initially n, {@code fullSlots} is {@code full} initially 0,
 * and the fair ReentrantLock is the binary {@code mutex} initially 1.
 *
 * Critical lock ordering: acquire a counting semaphore before mutex. Reversing this order can
 * deadlock a producer or consumer that holds mutex while waiting for an unavailable slot permit.
 */
public final class SemaphoreQueue implements MessageQueueEngine {
    private final int capacity;
    private final ArrayDeque<Message> buffer = new ArrayDeque<>();
    // Counting semaphore empty: initially capacity permits, one permit per free buffer slot.
    private final Semaphore emptySlots;
    // Counting semaphore full: initially zero permits, one permit per occupied buffer slot.
    private final Semaphore fullSlots = new Semaphore(0, true);
    // Binary mutual-exclusion semaphore equivalent; fair ordering reduces starvation.
    private final ReentrantLock mutex = new ReentrantLock(true);
    private volatile Consumer<QueueEvent> listener = event -> { };
    private long produced;
    private long consumed;

    public SemaphoreQueue(int capacity) {
        if (capacity < 1 || capacity > 10) {
            throw new IllegalArgumentException("Capacity must be between 1 and 10");
        }
        this.capacity = capacity;
        this.emptySlots = new Semaphore(capacity, true);
    }

    @Override
    public void put(Message message, String producerName) throws InterruptedException {
        // tryAcquire detects the wait state and performs only an observable audit check;
        // the subsequent acquire performs the real producer wait for an empty-slot permit.
        boolean waited = !emptySlots.tryAcquire();
        if (waited) {
            emit(new QueueEvent(QueueEvent.Type.WAIT_FULL, producerName, null,
                    "Producer waiting for an empty-slot permit."));
            emptySlots.acquire();//Reduce 
            emit(new QueueEvent(QueueEvent.Type.RESUMED_FULL, producerName, null,
                    "An empty-slot permit became available."));
        }
        mutex.lock();
        try {
            buffer.addLast(message);
            produced++;
            emitInvariant(producerName);
            emit(new QueueEvent(QueueEvent.Type.PRODUCED, producerName, message,
                    "Enqueued at the tail; FIFO order preserved."));
        } catch (RuntimeException exception) {
            // Exception safety: return the acquired empty-slot permit so no permit leak is left behind.
            emptySlots.release();
            throw exception;
        } finally {
            mutex.unlock();
        }
        // signal(full): publish that one occupied slot/item is available to a consumer.
        fullSlots.release();
    }

    @Override
    public Message take(String consumerName) throws InterruptedException {
        // tryAcquire only observes and logs possible waiting; acquire performs the real wait
        // for a full-slot permit representing an available item.
        boolean waited = !fullSlots.tryAcquire();
        if (waited) {
            emit(new QueueEvent(QueueEvent.Type.WAIT_EMPTY, consumerName, null,
                    "Consumer waiting for a full-slot permit."));
            fullSlots.acquire();
            emit(new QueueEvent(QueueEvent.Type.RESUMED_EMPTY, consumerName, null,
                    "A full-slot permit became available."));
        }
        mutex.lock();
        try {
            Message message = buffer.removeFirst();
            consumed++;
            // signal(empty): the removed item frees one slot for a waiting producer.
            emptySlots.release();
            emitInvariant(consumerName);
            emit(new QueueEvent(QueueEvent.Type.CONSUMED, consumerName, message,
                    "Dequeued from the head; FIFO order preserved."));
            return message;
        } catch (RuntimeException exception) {
            // Exception safety: restore the consumed full-slot permit so waiting consumers are not lost.
            fullSlots.release();
            throw exception;
        } finally {
            mutex.unlock();
        }
    }

    @Override
    public QueueSnapshot snapshot() {
        mutex.lock();
        try {
            // Snapshot reads are consistent because they execute inside the binary mutex critical section.
            return new QueueSnapshot(capacity, new ArrayList<>(buffer), produced, consumed);
        } finally {
            mutex.unlock();
        }
    }

    @Override
    public void setEventListener(Consumer<QueueEvent> listener) {
        this.listener = listener == null ? event -> { } : listener;
    }

    private void emitInvariant(String actor) {
        boolean valid = produced == consumed + buffer.size();
        emit(new QueueEvent(QueueEvent.Type.INVARIANT_CHECK, actor, null,
                "produced=" + produced + ", consumed=" + consumed + ", inQueue="
                        + buffer.size() + ", valid=" + valid));
        if (!valid) {
            throw new IllegalStateException("Producer-consumer queue invariant violated");
        }
    }

    private void emit(QueueEvent event) {
        listener.accept(event);
    }
}
