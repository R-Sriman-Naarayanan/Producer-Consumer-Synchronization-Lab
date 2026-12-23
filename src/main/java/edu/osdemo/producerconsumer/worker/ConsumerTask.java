package edu.osdemo.producerconsumer.worker;

import edu.osdemo.producerconsumer.sync.MessageQueueEngine;

/**
 * Models Silberschatz's repeating {@code consumer()} loop:
 * cooperate with pause control, then execute the bounded-buffer remove ({@code take}),
 * blocking when the buffer is empty, and wait to simulate consumption time.
 */
public final class ConsumerTask implements Runnable {
    private final WorkerState state;
    private final MessageQueueEngine queue;
    private final int delayMillis;
    private final boolean repeat;
    private final Runnable beforeOperation;

    public ConsumerTask(WorkerState state, MessageQueueEngine queue, int delayMillis,
                        boolean repeat, Runnable beforeOperation) {
        this.state = state;
        this.queue = queue;
        this.delayMillis = delayMillis;
        this.repeat = repeat;
        this.beforeOperation = beforeOperation;
    }

    @Override
    public void run() {
        try {
            do {
                // Cooperative pause occurs before the consumer attempts its next remove operation.
                beforeOperation.run();
                if (Thread.currentThread().isInterrupted()) {
                    break;
                }
                state.setStatus("CONSUMING");
                // take removes the next item and blocks when no item is available.
                queue.take(state.name());
                state.incrementItemCount();
                if (!repeat) {
                    break;
                }
                Thread.sleep(delayMillis);
            } while (!Thread.currentThread().isInterrupted());
        } catch (InterruptedException exception) {
            // Preserve interruption for cooperative, graceful termination.
            Thread.currentThread().interrupt();
        } finally {
            // Always mark the worker stopped, including normal, exceptional, and cancelled exits.
            state.setStatus("STOPPED");
        }
    }
}
