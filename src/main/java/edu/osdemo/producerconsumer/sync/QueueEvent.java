package edu.osdemo.producerconsumer.sync;

import edu.osdemo.producerconsumer.model.Message;

import java.time.Instant;

/**
 * Observable audit record for bounded-buffer state transitions.
 * Events document entry into critical sections, blocking on a condition or semaphore,
 * wake/resume transitions, and invariant verification.
 */
public record QueueEvent(Instant time, Type type, String threadName, Message message, String detail) {
    public enum Type {
        PRODUCED, WAIT_FULL, RESUMED_FULL, CONSUMED, WAIT_EMPTY, RESUMED_EMPTY, INVARIANT_CHECK
    }

    public QueueEvent(Type type, String threadName, Message message, String detail) {
        this(Instant.now(), type, threadName, message, detail);
    }
}
