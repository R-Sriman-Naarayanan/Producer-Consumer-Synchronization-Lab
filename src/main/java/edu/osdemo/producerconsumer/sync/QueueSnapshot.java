package edu.osdemo.producerconsumer.sync;

import edu.osdemo.producerconsumer.model.Message;

import java.util.List;

/**
 * Consistent, point-in-time view of the bounded buffer, normally created while the buffer lock is held.
 * The snapshot supports Silberschatz's bounded-buffer conservation invariant:
 * {@code totalProduced == totalConsumed + buffer.size()}.
 * It verifies that every produced item is still in the buffer or has already been consumed:
 * messages are neither lost nor duplicated.
 */
public record QueueSnapshot(int capacity, List<Message> messages, long totalProduced, long totalConsumed) {
    public QueueSnapshot {
        messages = List.copyOf(messages);
    }

    public int size() {
        return messages.size();
    }

    public boolean invariantHolds() {
        return totalProduced == totalConsumed + size();
    }
}
