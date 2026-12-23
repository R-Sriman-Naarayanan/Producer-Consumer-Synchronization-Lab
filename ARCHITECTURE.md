# Producer–Consumer Synchronization Lab

## 1. Purpose and scope

This application demonstrates the classic bounded-buffer Producer–Consumer problem using Java threads and an in-memory FIFO queue. Producers create messages, consumers remove them, and synchronization prevents consumers from reading an empty queue or producers from overflowing a full one.

The application is intentionally a small desktop operating-systems teaching aid. It has no network transport, persistence, broker protocol, or distributed components. Its two interchangeable synchronization implementations expose the same queue behavior through `MessageQueueEngine`.

## 2. Project structure

```text
src/
├── main/java/edu/osdemo/producerconsumer/
│   ├── model/
│   │   └── Message.java
│   ├── sync/
│   │   ├── MessageQueueEngine.java
│   │   ├── LockConditionQueue.java
│   │   ├── SemaphoreQueue.java
│   │   ├── QueueEvent.java
│   │   └── QueueSnapshot.java
│   ├── worker/
│   │   ├── ProducerTask.java
│   │   ├── ConsumerTask.java
│   │   ├── WorkerRole.java
│   │   └── WorkerState.java
│   └── ui/
│       ├── DemoApp.java
│       └── MainController.java
└── test/java/edu/osdemo/producerconsumer/sync/
    └── QueueEngineTest.java
```

### Main components

| Component | Responsibility |
|---|---|
| [`Message.java`](./src/main/java/edu/osdemo/producerconsumer/model/Message.java) | Immutable message value containing an ID, producer name, payload, and creation timestamp. |
| [`MessageQueueEngine.java`](./src/main/java/edu/osdemo/producerconsumer/sync/MessageQueueEngine.java) | Common interface for enqueue, dequeue, snapshots, and event-listener registration. |
| [`LockConditionQueue.java`](./src/main/java/edu/osdemo/producerconsumer/sync/LockConditionQueue.java) | Bounded FIFO queue synchronized with a fair `ReentrantLock` and `notFull` / `notEmpty` conditions. |
| [`SemaphoreQueue.java`](./src/main/java/edu/osdemo/producerconsumer/sync/SemaphoreQueue.java) | Bounded FIFO queue whose empty/full permits count available slots and queued messages; a fair `ReentrantLock` protects the deque and counters. |
| [`ProducerTask.java`](./src/main/java/edu/osdemo/producerconsumer/worker/ProducerTask.java) / [`ConsumerTask.java`](./src/main/java/edu/osdemo/producerconsumer/worker/ConsumerTask.java) | Runnable worker loops. They perform one operation or repeat with a configurable delay. |
| [`WorkerState.java`](./src/main/java/edu/osdemo/producerconsumer/worker/WorkerState.java) | Thread identity, role, displayed status, thread reference, and per-worker item count. |
| [`QueueEvent.java`](./src/main/java/edu/osdemo/producerconsumer/sync/QueueEvent.java) | Timestamped audit event emitted by a queue operation or wait transition. |
| [`QueueSnapshot.java`](./src/main/java/edu/osdemo/producerconsumer/sync/QueueSnapshot.java) | Immutable view of capacity, FIFO contents, and lifetime produced/consumed totals for the current queue instance. |
| [`DemoApp.java`](./src/main/java/edu/osdemo/producerconsumer/ui/DemoApp.java) | JavaFX application entry point and primary window setup. |
| [`MainController.java`](./src/main/java/edu/osdemo/producerconsumer/ui/MainController.java) | Builds the controls and views, creates workers, selects the engine, manages scenarios, and refreshes telemetry. |

The Maven configuration targets Java 17 bytecode and uses JavaFX Controls 21.0.6. Run from the project root:

```powershell
mvn clean test
mvn javafx:run
```

## 3. Queue model and invariants

Each queue instance has a fixed capacity from 1 through 10. The default UI capacity is 5. Internally, the queue stores messages in an `ArrayDeque`:

- Producers append with `addLast`, so a new message joins the tail.
- Consumers remove with `removeFirst`, so the oldest queued message leaves first.
- The displayed slots are a view of the current deque order; the queue is bounded and FIFO, but is not implemented as a manually indexed circular array.

At every completed enqueue or dequeue, the queue checks:

```text
totalProduced == totalConsumed + currentQueueSize
```

For example, after producing 4 messages, consuming 1, and leaving 3 queued:

```text
4 == 1 + 3
```

`QueueSnapshot` copies its message list, so the UI gets a stable read-only view instead of direct access to the mutable deque. Queue contents and shared counters are read or changed while holding the selected engine's lock.

Message IDs identify messages. Under contention, IDs are assigned before the producer enters `put`, so numeric ID order is not guaranteed to match enqueue order. FIFO refers to the order in which messages are successfully committed to the queue.

## 4. Synchronization engines

Choose an engine in **Queue Settings**, then click **Apply queue settings**. Settings can be applied only after workers have stopped and the queue is empty. The UI creates a fresh engine instance with the selected capacity.

### 4.1 Engine A — Lock + Conditions

`LockConditionQueue` owns:

- A fair `ReentrantLock` protecting the deque and both counters.
- A `notEmpty` condition for consumers.
- A `notFull` condition for producers.

The producer algorithm is:

```text
lock interruptibly
while queue size == capacity:
    record WAIT_FULL once
    await notFull
append message at tail
increment produced
signal one notEmpty waiter
check invariant and record PRODUCED
unlock
```

The consumer algorithm is symmetric:

```text
lock interruptibly
while queue is empty:
    record WAIT_EMPTY once
    await notEmpty
remove oldest message from head
increment consumed
signal one notFull waiter
check invariant and record CONSUMED
unlock
```

The `while` loops matter: a thread must re-check the condition after waking because another thread may have claimed the newly available slot or message first. A signal makes a waiter eligible to continue; it does not transfer the lock or guarantee the condition remains true.

One waiter is signaled for each message or slot made available. Waiting operations use interruptible lock acquisition and condition waits, so a worker can be stopped while blocked.

### 4.2 Engine B — Semaphores + Mutex

`SemaphoreQueue` combines two counting semaphores with a fair mutex:

| Semaphore / lock | Initial value | Meaning |
|---|---:|---|
| `emptySlots` | `capacity` | Number of buffer slots available to producers. |
| `fullSlots` | `0` | Number of queued messages available to consumers. |
| `mutex` | Unlocked | Exclusive access to the deque and produced/consumed counters. |

Producer sequence:

1. Acquire one `emptySlots` permit. If none is immediately available, emit `WAIT_FULL` and block.
2. Lock the mutex, append the message, update the produced counter, and check the invariant.
3. Unlock the mutex and release one `fullSlots` permit.

Consumer sequence:

1. Acquire one `fullSlots` permit. If none is immediately available, emit `WAIT_EMPTY` and block.
2. Lock the mutex, remove the oldest message, update the consumed counter, and release one `emptySlots` permit.
3. Check the invariant and unlock the mutex.

The semaphores account for available resources; the mutex still protects compound updates to the deque and counters. The queue's `while`-condition approach in Engine A and the permits in Engine B demonstrate two different ways to coordinate the same bounded-buffer lifecycle.

## 5. Worker lifecycle and telemetry

### Producer and consumer tasks

`MainController` assigns names such as `Producer-1` and `Consumer-1`, creates a `WorkerState`, and starts a dedicated daemon `Thread` for each task. The task receives a reference to the current `MessageQueueEngine`, so switching engines does not change worker logic.

- A single-operation task exits after one successful queue operation.
- An automatic task repeats queue operations and sleeps for its configured delay after each successful operation.
- Producer delays and consumer delays are configured independently and shared by workers of the same role when **Start Auto** is used.
- Each worker's item count increases after a successful operation.
- An interrupt exits the delay sleep or the queue's interruptible wait. The task restores the interrupt flag and sets its final status to `STOPPED`.

The pause control takes effect before a worker begins its next operation. A worker already inside a queue operation is not forcibly removed from that operation by pause; use Stop, Drain & Stop, or Reset to interrupt it.

### Event path and JavaFX thread

The queue emits events for `PRODUCED`, `WAIT_FULL`, `RESUMED_FULL`, `CONSUMED`, `WAIT_EMPTY`, `RESUMED_EMPTY`, and `INVARIANT_CHECK`. Events carry a timestamp, actor name, optional message, and explanatory detail.

```text
worker thread
    └── queue operation / event
          └── ConcurrentLinkedQueue of pending UI events
                └── JavaFX Timeline pulse (every 150 ms)
                      ├── drain a bounded batch of events into the audit log
                      ├── read a consistent QueueSnapshot
                      ├── refresh buffer slots and occupancy
                      └── refresh worker states and per-worker counts
```

Worker threads do not mutate JavaFX controls. The concurrent event queue decouples event production from display; the JavaFX `Timeline` drains up to 250 pending events per pulse. This keeps frequent worker activity from scheduling an unbounded stream of UI callbacks. The event log trims old text after it grows beyond 50,000 characters.

The worker table status is a UI-facing label. For example, a queue's `WAIT_EMPTY` event changes a live consumer's displayed status to `WAITING (QUEUE EMPTY)`. Its Java thread is actually blocked in the selected synchronization primitive at that point.

## 6. UI layout and controls

The top of the window separates controls into **Queue Settings**, **Quick Scenario**, **Producers**, **Consumers**, and **Operations**:

- **Queue Settings:** capacity spinner, engine selector, and Apply settings.
- **Producers / Consumers:** number of workers and the role-specific operation delay.
- **Quick Scenario:** select one of the seven prepared cases and run it.
- **Operations:** Single Produce, Single Consume, Start Auto, Pause/Resume, Stop Producers, Drain & Stop, and Reset.

The main view contains the bounded-buffer slots, occupancy indicator, queue totals and invariant result, worker table, and event/audit log. Each occupied slot shows the message ID, producer, payload, and creation time; empty positions are labeled `[EMPTY]`.

**Apply queue settings** warns and refuses if any worker thread is still alive or if the queue contains messages. Use Reset or drain the queue first.

## 7. Scenario walkthroughs

Preset names and behaviors correspond to the entries in the Quick Scenario selector. Timing examples below are illustrative: thread scheduling and contention make exact event ordering nondeterministic.

### Scenario 1 — Empty queue / waiting consumer

**Preset:** `1. Empty queue / waiting consumer`

1. The preset selects capacity 5 and resets the queue and worker state.
2. It starts an automatic consumer before any producer.
3. The consumer enters the empty-queue guard and reports `WAIT_EMPTY`. Consumed remains 0.
4. Click **Single Produce**. The producer adds one message and the consumer wakes to remove it.

Example:

```text
Initial:             produced=0, consumed=0, inQueue=0
Consumer starts:     WAIT_EMPTY; consumed remains 0
Producer adds #1:    produced=1, consumed=0, inQueue=1
Consumer takes #1:   produced=1, consumed=1, inQueue=0
```

The automatic consumer may immediately wait again after consuming the message. This is expected: it continues trying to consume until it is stopped.

### Scenario 2 — Basic produce then consume

**Preset:** `2. Basic produce then consume`

1. The preset resets the simulation.
2. It starts a single producer.
3. Approximately 350 ms later it starts a single consumer.
4. Point out the occupied slot after the enqueue and the empty slot after the dequeue.

For a default-capacity queue, the visible occupancy changes from `0 / 5` to `1 / 5`, then back to `0 / 5`. The audit log records both operations and their invariant checks.

### Scenario 3 — Full queue / producer backpressure

**Preset:** `3. Full queue / producer backpressure`

1. The preset resets the simulation.
2. It starts one single-operation producer per capacity slot. With capacity 5, five messages fill the queue.
3. About 350 ms later, it starts one additional producer.
4. The extra producer reports `WAIT_FULL`; it cannot overwrite an occupied slot.
5. Click **Single Consume**. A slot opens, and the waiting producer resumes and appends its message at the tail.

For capacity 3, the state transition can be illustrated as:

```text
Enqueue #1, #2, #3: queue=[#1, #2, #3], size=3/3
Producer #4 waits:  queue=[#1, #2, #3], size=3/3
Consume #1:         queue=[#2, #3], size=2/3
Producer #4 resumes:queue=[#2, #3, #4], size=3/3
```

The consumer receives the oldest message, and the resumed producer uses the newly available tail slot.

### Scenario 4 — Multiple producers and consumers (M:N)

**Preset:** `4. Multiple producers and consumers (M:N)`

The preset sets 3 producers, 3 consumers, a 350 ms producer delay, and a 600 ms consumer delay, then starts all six workers. It does not reset the queue first; use Reset if you want a clean baseline.

Observe distinct worker names, per-worker item counts, live wait states, FIFO slot order, and the global invariant. With concurrent producers, IDs are assigned before enqueue and may not appear in increasing order in the queue; the queue still preserves the order of successful enqueues.

An example valid snapshot is `Produced=10`, `Consumed=7`, `In queue=3`. The log should report:

```text
produced=10, consumed=7, inQueue=3, valid=true
```

### Scenario 5 — Burst production / slow consumption

**Preset:** `5. Burst production / slow consumption`

The preset sets 2 producers at 100 ms delay and 1 consumer at 1500 ms delay. Producers run much faster than the consumer can drain messages. The queue fills naturally, after which producers block on the full-queue guard. This demonstrates backpressure rather than buffer overflow.

The delay occurs after a successful operation. When a producer is blocked on a full queue, its progress is governed by the queue becoming non-full, not by its delay timer.

### Scenario 6 — Slow production / fast consumption

**Preset:** `6. Slow production / fast consumption`

The preset sets 1 producer at 1300 ms delay and 3 consumers at 150 ms delay. Consumers can exhaust each available message quickly. Between producer arrivals, consumers wait on the empty-queue guard and cannot consume nonexistent messages.

As with the other worker presets, this preset adds workers to the current simulation rather than resetting it. Reset first for a clean demonstration.

### Scenario 7 — Graceful drain and reset

**Preset:** `7. Graceful shutdown, drain, and reset`

This preset invokes **Drain & Stop**:

1. Workers are resumed if paused, and producer threads are interrupted so no new messages are added.
2. If the queue is non-empty and no consumer is running, a helper consumer is started.
3. Existing consumers continue taking queued messages.
4. A coordinator observes the queue until it becomes empty, then interrupts all workers.
5. Click **Reset** to interrupt and join workers, clear worker state and pending UI events, create a fresh queue using the selected capacity and engine, and reset message IDs and queue totals.

If the queue is already empty, the coordinator stops the workers immediately. Reset waits for worker threads to exit before replacing the queue, avoiding old workers continuing to mutate the previous instance.

## 8. Suggested tutor demonstration

1. Start with **Reset** and show the empty default queue.
2. Run Scenario 1. Point to `WAIT_EMPTY`, the highlighted wait, and the unchanged consumed count; produce a message and show the wake-up.
3. Run Scenario 2 and point out the `0 → 1 → 0` occupancy change and FIFO message detail in the event log.
4. Set capacity to 3, apply settings while the queue is idle, then run Scenario 3. Consume one message to release the blocked producer.
5. Select the other synchronization engine and apply it with an idle, empty queue. Repeat the empty/full demonstrations and compare condition waits with semaphore permits.
6. Run Scenario 4 or 5 and use the worker table to discuss contention, backpressure, and the invariant.
7. Run Scenario 6 and point out repeated empty waits between arrivals.
8. Run Scenario 7, show the buffer drain, then Reset and verify all queue totals are zero.

## 9. Concurrency tests

[`QueueEngineTest.java`](./src/test/java/edu/osdemo/producerconsumer/sync/QueueEngineTest.java) exercises both queue implementations for:

- FIFO ordering and produced/consumed accounting.
- A consumer waiting on an empty queue and resuming after enqueue.
- A producer waiting on a full queue and resuming after dequeue.
- Concurrent producers and consumers, with each produced message consumed exactly once.
- Interrupting threads blocked on empty/full guards without corrupting queue contents or totals.

Run the test suite with:

```powershell
mvn clean test
```

## 10. Terminology

| Term | Meaning in this application |
|---|---|
| Bounded buffer | The queue has a fixed maximum number of messages. |
| `WAIT_EMPTY` | A consumer is blocked because no message is available. |
| `WAIT_FULL` | A producer is blocked because no slot is available. |
| Mutual exclusion | A lock ensures only one thread at a time changes deque contents and related counters. |
| Condition variable | A lock-associated wait/signal mechanism used by Engine A to sleep until the queue predicate may have changed. |
| Semaphore permit | A count representing one available empty slot or one queued message in Engine B. |
| Backpressure | Producers slow or block when consumers cannot keep up and the bounded queue becomes full. |
| FIFO | Consumers remove messages in the same order producers successfully enqueued them. |

