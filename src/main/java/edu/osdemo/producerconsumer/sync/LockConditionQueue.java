package edu.osdemo.producerconsumer.sync;

import edu.osdemo.producerconsumer.model.Message;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Monitor-style bounded-buffer solution using a ReentrantLock for mutual exclusion and
 * Condition objects for Mesa-style waiting. One condition represents capacity availability
 * ({@code notFull}) and the other content availability ({@code notEmpty}).
 */
public final class LockConditionQueue implements MessageQueueEngine {
    private final int capacity;
    private final ArrayDeque<Message> buffer = new ArrayDeque<>();
    // A fair lock requests FIFO lock acquisition, reducing starvation and providing bounded waiting.
    private final ReentrantLock lock = new ReentrantLock(true);
    private final Condition notFull = lock.newCondition();
    private final Condition notEmpty = lock.newCondition();
    private volatile Consumer<QueueEvent> listener = event -> { };
    private long produced;
    private long consumed;

    public LockConditionQueue(int capacity) {
        if (capacity < 1 || capacity > 10) {
            throw new IllegalArgumentException("Capacity must be between 1 and 10");
        }
        this.capacity = capacity;
    }

    @Override
    public void put(Message message, String producerName) throws InterruptedException {
        boolean waited = false;
        // Interruptible acquisition remains responsive to graceful thread cancellation/shutdown.
        lock.lockInterruptibly();
        try {
            // Mesa-style monitor wait: recheck the predicate after every wake; a while loop is
            // required because of possible spurious wakeups or another producer changing state.
            while (buffer.size() == capacity) {
                if (!waited) {
                    emit(new QueueEvent(QueueEvent.Type.WAIT_FULL, producerName, null,
                            "Producer waiting: all " + capacity + " slots are occupied."));
                    waited = true;
                }
                // await atomically releases the monitor mutex and places this thread on notFull's wait queue.
                notFull.await();
            }
            if (waited) {
                emit(new QueueEvent(QueueEvent.Type.RESUMED_FULL, producerName, null,
                        "A consumer freed a slot."));
            }
            buffer.addLast(message);
            produced++;
            // Wake one consumer waiting for an item, if any.
            notEmpty.signal();
            // Invariant verification occurs while the monitor mutex is held, so the read is atomic.
            emitInvariant(producerName);
            emit(new QueueEvent(QueueEvent.Type.PRODUCED, producerName, message,
                    "Enqueued at the tail; FIFO order preserved."));
        } finally {
            // Guaranteed unlock releases the monitor mutex, preserving progress and avoiding deadlock
            // even when an exception exits the critical section.
            lock.unlock();
        }
    }

    @Override
    public Message take(String consumerName) throws InterruptedException {
        boolean waited = false;
        lock.lockInterruptibly();
        try {
            // Mesa-style monitor wait: recheck the empty predicate; a while loop also handles
            // spurious wakeups, stolen stateand enforces mutual exclusion against other consumers.
            while (buffer.isEmpty()) {
                if (!waited) {
                    emit(new QueueEvent(QueueEvent.Type.WAIT_EMPTY, consumerName, null,
                            "Consumer waiting: queue contains no messages."));
                    waited = true;
                }
                // await releases the monitor mutex and suspends this thread on notEmpty's wait queue.
                notEmpty.await();
            }
            if (waited) {
                emit(new QueueEvent(QueueEvent.Type.RESUMED_EMPTY, consumerName, null,
                        "A producer added a message."));
            }
            Message message = buffer.removeFirst();
            consumed++;
            // Wake one producer waiting for a free slot, if any.
            notFull.signal();
            emitInvariant(consumerName);
            emit(new QueueEvent(QueueEvent.Type.CONSUMED, consumerName, message,
                    "Dequeued from the head; FIFO order preserved."));
            return message;
        } finally {
            // Release the monitor mutex on every exit path, preserving liveness after exceptions.
            lock.unlock();
        }
    }

    @Override
    public QueueSnapshot snapshot() {
        lock.lock();
        try {
            // Copying the buffer while the monitor lock is held makes this a consistent snapshot.
            return new QueueSnapshot(capacity, new ArrayList<>(buffer), produced, consumed);
        } finally {
            // Unlock unconditionally after the snapshot read.
            lock.unlock();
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
