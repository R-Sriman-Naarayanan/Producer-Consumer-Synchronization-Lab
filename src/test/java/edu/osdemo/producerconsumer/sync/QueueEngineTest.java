package edu.osdemo.producerconsumer.sync;

import edu.osdemo.producerconsumer.model.Message;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QueueEngineTest {
    private final List<Supplier<MessageQueueEngine>> engines = List.of(
            () -> new LockConditionQueue(2),
            () -> new SemaphoreQueue(2));

    @Test
    void preservesFifoAndAccountingForBothEngines() throws Exception {
        for (Supplier<MessageQueueEngine> factory : engines) {
            MessageQueueEngine queue = factory.get();
            Message first = message(1);
            Message second = message(2);
            queue.put(first, "P");
            queue.put(second, "P");

            assertEquals(first, queue.take("C"));
            assertEquals(second, queue.take("C"));
            QueueSnapshot snapshot = queue.snapshot();
            assertEquals(2, snapshot.totalProduced());
            assertEquals(2, snapshot.totalConsumed());
            assertTrue(snapshot.invariantHolds());
        }
    }

    @Test
    void emptyConsumerWaitsAndResumesAfterProductionForBothEngines() throws Exception {
        for (Supplier<MessageQueueEngine> factory : engines) {
            MessageQueueEngine queue = factory.get();
            CountDownLatch waiting = new CountDownLatch(1);
            CountDownLatch consumed = new CountDownLatch(1);
            AtomicReference<Message> result = new AtomicReference<>();
            queue.setEventListener(event -> {
                if (event.type() == QueueEvent.Type.WAIT_EMPTY) waiting.countDown();
            });
            Thread consumer = new Thread(() -> {
                try {
                    result.set(queue.take("C"));
                    consumed.countDown();
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
            });
            consumer.start();

            assertTrue(waiting.await(2, TimeUnit.SECONDS));
            assertEquals(0, queue.snapshot().totalConsumed());
            Message offered = message(9);
            queue.put(offered, "P");
            assertTrue(consumed.await(2, TimeUnit.SECONDS));
            assertEquals(offered, result.get());
            consumer.join(1000);
            assertTrue(queue.snapshot().invariantHolds());
        }
    }

    @Test
    void fullProducerWaitsUntilConsumerMakesRoomForBothEngines() throws Exception {
        for (Supplier<MessageQueueEngine> factory : engines) {
            MessageQueueEngine queue = factory.get();
            queue.put(message(1), "P");
            queue.put(message(2), "P");
            CountDownLatch waiting = new CountDownLatch(1);
            CountDownLatch produced = new CountDownLatch(1);
            queue.setEventListener(event -> {
                if (event.type() == QueueEvent.Type.WAIT_FULL) waiting.countDown();
            });
            Thread producer = new Thread(() -> {
                try {
                    queue.put(message(3), "P2");
                    produced.countDown();
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
            });
            producer.start();

            assertTrue(waiting.await(2, TimeUnit.SECONDS));
            assertEquals(2, queue.snapshot().size());
            queue.take("C");
            assertTrue(produced.await(2, TimeUnit.SECONDS));
            producer.join(1000);
            assertEquals(2, queue.snapshot().size());
            assertTrue(queue.snapshot().invariantHolds());
        }
    }

    @Test
    void concurrentProducersAndConsumersPreserveEveryMessage() throws Exception {
        for (Supplier<MessageQueueEngine> factory : engines) {
            MessageQueueEngine queue = factory.get();
            int workersPerRole = 3;
            int itemsPerProducer = 100;
            int totalItems = workersPerRole * itemsPerProducer;
            AtomicInteger ids = new AtomicInteger();
            Set<Long> consumedIds = ConcurrentHashMap.newKeySet();
            CountDownLatch completed = new CountDownLatch(workersPerRole * 2);
            ExecutorService pool = Executors.newFixedThreadPool(workersPerRole * 2);

            try {
                for (int i = 0; i < workersPerRole; i++) {
                    String producer = "P" + i;
                    String consumer = "C" + i;
                    pool.submit(() -> {
                        try {
                            for (int item = 0; item < itemsPerProducer; item++) {
                                long id = ids.incrementAndGet();
                                queue.put(message(id), producer);
                            }
                        } catch (InterruptedException exception) {
                            Thread.currentThread().interrupt();
                        } finally {
                            completed.countDown();
                        }
                    });
                    pool.submit(() -> {
                        try {
                            for (int item = 0; item < itemsPerProducer; item++) {
                                consumedIds.add(queue.take(consumer).id());
                            }
                        } catch (InterruptedException exception) {
                            Thread.currentThread().interrupt();
                        } finally {
                            completed.countDown();
                        }
                    });
                }

                assertTrue(completed.await(5, TimeUnit.SECONDS));
                QueueSnapshot snapshot = queue.snapshot();
                assertEquals(totalItems, consumedIds.size());
                assertEquals(totalItems, snapshot.totalProduced());
                assertEquals(totalItems, snapshot.totalConsumed());
                assertEquals(0, snapshot.size());
                assertTrue(snapshot.invariantHolds());
            } finally {
                pool.shutdownNow();
            }
        }
    }

    @Test
    void blockedOperationsCanBeInterruptedWithoutChangingQueueState() throws Exception {
        for (Supplier<MessageQueueEngine> factory : engines) {
            MessageQueueEngine queue = factory.get();
            CountDownLatch consumerWaiting = new CountDownLatch(1);
            queue.setEventListener(event -> {
                if (event.type() == QueueEvent.Type.WAIT_EMPTY) consumerWaiting.countDown();
            });
            Thread consumer = new Thread(() -> {
                try {
                    queue.take("C");
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
            });
            consumer.setDaemon(true);
            consumer.start();
            assertTrue(consumerWaiting.await(2, TimeUnit.SECONDS));
            consumer.interrupt();
            consumer.join(1000);
            assertFalse(consumer.isAlive());
            assertEquals(0, queue.snapshot().totalConsumed());

            queue.put(message(1), "P");
            queue.put(message(2), "P");
            CountDownLatch producerWaiting = new CountDownLatch(1);
            queue.setEventListener(event -> {
                if (event.type() == QueueEvent.Type.WAIT_FULL) producerWaiting.countDown();
            });
            Thread producer = new Thread(() -> {
                try {
                    queue.put(message(3), "P2");
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
            });
            producer.setDaemon(true);
            producer.start();
            assertTrue(producerWaiting.await(2, TimeUnit.SECONDS));
            producer.interrupt();
            producer.join(1000);
            assertFalse(producer.isAlive());
            assertEquals(2, queue.snapshot().size());
            assertEquals(2, queue.snapshot().totalProduced());
            assertTrue(queue.snapshot().invariantHolds());
        }
    }

    private static Message message(long id) {
        return new Message(id, "Producer", "Payload " + id, Instant.now());
    }
}
