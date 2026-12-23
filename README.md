# Producer–Consumer Synchronization Lab

A small JavaFX desktop teaching prototype for the classic in-process bounded-buffer problem. It is an OS concurrency demonstration, **not** a broker or distributed messaging system.

## Requirements and run

- JDK 17 or newer
- Maven 3.8+

From this directory:

```powershell
mvn clean test
mvn javafx:run
```

The JavaFX Maven plugin resolves the platform-specific JavaFX runtime. The app uses JavaFX Controls, Java records, and standard JDK concurrency primitives.

## What is demonstrated

- Capacity is bounded from 1 to 10 (default 5); slots display messages in FIFO order.
- **Lock + Conditions:** a fair `ReentrantLock`, `notFull`, and `notEmpty` condition variables, each waited on in a `while` loop.
- **Semaphores + Mutex:** permits count empty and full slots; a fair `ReentrantLock` protects the in-memory deque and counters.
- Empty consumers and full producers block without consuming/overwriting data. Interrupts release blocked workers during stop/reset.
- All queue mutations and produced/consumed accounting are guarded. Every mutation emits an invariant audit event for `produced == consumed + inQueue`.
- Background work reports events through a concurrent queue; the JavaFX thread drains them on a 150 ms telemetry pulse. Worker and slot views are also refreshed on that pulse to avoid scheduling one JavaFX callback per operation.
- The delay controls provide slow-motion observation. No intentionally unsafe mode is included.

## Controls

- The top controls are grouped into separate **Queue Settings**, **Quick Scenario**, **Producers**, **Consumers**, and **Operations** sections to keep configuration and actions easy to scan.
- Choose capacity and synchronization engine, then **Apply queue settings** while workers are stopped and the queue is empty.
- **Single Produce** and **Single Consume** perform one operation each. A single consume on an empty queue intentionally waits until interrupted or a message arrives.
- Choose worker counts and operation delays, then **Start Auto**. **Pause** takes effect before the next operation; workers already blocked on a queue condition remain blocked there until signaled or stopped.
- Stop an individual worker in the worker table, stop all producers, **Drain & Stop**, or **Reset**. Drain stops producers and lets consumers empty the buffer; reset interrupts and joins workers before clearing counters and replacing the queue.
- Presets 1–7 correspond to the scenarios below. Preset 2 automatically enqueues one message, pauses briefly so the queue transition is visible, then consumes it.

## Demo walkthrough script

1. **Empty queue guard:** Select preset 1, or click **Single Consume**. Point out `WAIT_EMPTY`, the highlighted consumer wait, zero consumed items, and the empty slots. Click **Single Produce**; show the consumer resume and consume the newly enqueued message.
2. **Basic flow:** Click **Single Produce**, observe occupancy change from `0 / 5` to `1 / 5` and the `PRODUCED` audit line; then click **Single Consume** and observe `1 / 5` to `0 / 5` and `CONSUMED`.
3. **Full queue guard:** Select preset 3. The buffer fills, then an extra producer reports `WAIT_FULL`; click **Single Consume** to free a slot and show the producer resume.
4. **M:N contention:** Select preset 4. Compare the differently named producer/consumer rows, message order, wait states, and the produced/consumed/in-queue totals. Each invariant audit should report `valid=true`.
5. **Burst / slow consumer:** Select preset 5. The rapid producer outpaces the slow consumer, the slots fill, and producers naturally wait rather than overflow.
6. **Slow producer / fast consumers:** Select preset 6. Consumers repeatedly report empty-queue waits between slower arrivals; every consumed message was previously produced.
7. **Graceful drain and reset:** Start a busy preset, click **Drain & Stop**, and show producers stopping while consumers drain queued messages. When occupancy reaches zero, workers stop. Click **Reset** and show counters and queue cleared. Reset can also interrupt threads blocked on either queue condition.

The audit log is intentionally bounded to the most recent 50,000 characters in the UI so a long demo does not grow the JavaFX text control indefinitely.
