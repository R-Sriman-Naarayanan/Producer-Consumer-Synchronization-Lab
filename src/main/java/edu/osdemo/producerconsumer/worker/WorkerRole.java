package edu.osdemo.producerconsumer.worker;

/**
 * Actors in the classic Producer-Consumer problem:
 * a PRODUCER inserts items into the shared bounded buffer, while a CONSUMER removes items.
 */
public enum WorkerRole {
    PRODUCER, CONSUMER
}
