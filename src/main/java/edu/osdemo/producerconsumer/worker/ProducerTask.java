package edu.osdemo.producerconsumer.worker;

import edu.osdemo.producerconsumer.model.Message;
import edu.osdemo.producerconsumer.sync.MessageQueueEngine;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Models Silberschatz's repeating {@code producer()} loop:
 * produce an item, optionally pause, execute the bounded-buffer insert ({@code put}), then
 * wait to simulate production time.
 */
public final class ProducerTask implements Runnable {
    private final WorkerState state;
    private final MessageQueueEngine queue;
    private final AtomicLong messageIds;
    private final int delayMillis;
    private final boolean repeat;
    private final Runnable beforeOperation;

    public ProducerTask(WorkerState state, MessageQueueEngine queue, AtomicLong messageIds,
                        int delayMillis, boolean repeat, Runnable beforeOperation) {
        this.state = state;
        this.queue = queue;
        this.messageIds = messageIds;
        this.delayMillis = delayMillis;
        this.repeat = repeat;
        this.beforeOperation = beforeOperation;
    }

    @Override
    public void run() {
        try {
            do {
                // Cooperative pause hook before entering the producer's next operation.
                beforeOperation.run();
                if (Thread.currentThread().isInterrupted()) {
                    break;
                }
                state.setStatus("PRODUCING");
                long id = messageIds.incrementAndGet();
                // The queue put is the producer's insert operation; it blocks if the buffer is full.
                queue.put(new Message(id, state.name(), "Payload #" + id, Instant.now()), state.name());
                state.incrementItemCount();
                if (!repeat) {
                    break;
                }
                Thread.sleep(delayMillis);
            } while (!Thread.currentThread().isInterrupted());
        } catch (InterruptedException exception) {
            // Restore the interrupt status so shutdown and cancellation remain observable.
            Thread.currentThread().interrupt();
        } finally {
            state.setStatus("STOPPED");
        }
    }
}
