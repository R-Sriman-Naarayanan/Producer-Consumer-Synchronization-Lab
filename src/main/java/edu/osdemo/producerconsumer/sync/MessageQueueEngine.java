package edu.osdemo.producerconsumer.sync;

import edu.osdemo.producerconsumer.model.Message;

import java.util.function.Consumer;

/**
 * Strategy interface separating synchronization policy from the producer and consumer workers.
 * Implementations may use monitors/condition variables or semaphores/mutexes, but both expose
 * Silberschatz's bounded-buffer operations: {@code put} as the producer's insert and
 * {@code take} as the consumer's remove.
 */
public interface MessageQueueEngine {
    void put(Message message, String producerName) throws InterruptedException;

    Message take(String consumerName) throws InterruptedException;

    QueueSnapshot snapshot();

    void setEventListener(Consumer<QueueEvent> listener);
}
