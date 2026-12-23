package edu.osdemo.producerconsumer.model;

import java.time.Instant;

/**
 * Immutable data item passed through the shared bounded buffer.
 * In Silberschatz terms, this is the {@code item} produced by a producer and consumed later.
 * The record has no mutable fields, so publishing a message reference to the queue prevents
 * payload mutation after publication and avoids a data race on the message itself.
 */
public record Message(long id, String producer, String payload, Instant createdAt) {
}
