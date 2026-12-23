package edu.osdemo.producerconsumer.ui;

import edu.osdemo.producerconsumer.model.Message;
import edu.osdemo.producerconsumer.sync.LockConditionQueue;
import edu.osdemo.producerconsumer.sync.MessageQueueEngine;
import edu.osdemo.producerconsumer.sync.QueueEvent;
import edu.osdemo.producerconsumer.sync.QueueSnapshot;
import edu.osdemo.producerconsumer.sync.SemaphoreQueue;
import edu.osdemo.producerconsumer.worker.ConsumerTask;
import edu.osdemo.producerconsumer.worker.ProducerTask;
import edu.osdemo.producerconsumer.worker.WorkerRole;
import edu.osdemo.producerconsumer.worker.WorkerState;
import javafx.animation.Timeline;
import javafx.animation.KeyFrame;
import javafx.application.Platform;
import javafx.collections.FXCollections;
import javafx.geometry.Insets;
import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.Parent;
import javafx.scene.control.Alert;
import javafx.scene.control.Button;
import javafx.scene.control.ButtonType;
import javafx.scene.control.ComboBox;
import javafx.scene.control.Label;
import javafx.scene.control.ProgressBar;
import javafx.scene.control.Slider;
import javafx.scene.control.Spinner;
import javafx.scene.control.TableColumn;
import javafx.scene.control.TableView;
import javafx.scene.control.TextArea;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.FlowPane;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.VBox;
import javafx.util.Duration;

import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * JavaFX observer and controller for the OS Synchronization Lab.
 * Worker threads publish events without blocking JavaFX rendering, and telemetry snapshots
 * the bounded buffer periodically on the JavaFX Application Thread.
 */
public final class MainController {
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS")
            .withZone(ZoneId.systemDefault());
    private final ConcurrentHashMap<String, WorkerState> workers = new ConcurrentHashMap<>();
    // Lock-free event bridge: workers only offer events, so UI rendering never becomes a worker lock.
    private final ConcurrentLinkedQueue<QueueEvent> pendingEvents = new ConcurrentLinkedQueue<>();
    private final AtomicLong messageIds = new AtomicLong();
    private final ScheduledExecutorService lifecycle = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "queue-lifecycle");
        thread.setDaemon(true);
        return thread;
    });
    private volatile MessageQueueEngine queue;
    // Cooperative pause flag protected by this object's intrinsic monitor wait/notify protocol.
    private volatile boolean paused;
    private volatile boolean resetting;
    private int producerSequence;
    private int consumerSequence;
    private Timeline telemetry;

    private final Spinner<Integer> capacity = new Spinner<>(1, 10, 5);
    private final ComboBox<String> engineSelector = new ComboBox<>(
            FXCollections.observableArrayList("Lock + Conditions", "Semaphores + Mutex"));
    private final Slider producerDelay = new Slider(100, 2000, 500);
    private final Slider consumerDelay = new Slider(100, 2000, 500);
    private final Spinner<Integer> producerCount = new Spinner<>(1, 5, 2);
    private final Spinner<Integer> consumerCount = new Spinner<>(1, 5, 2);
    private final Label producerDelaySummary = new Label();
    private final Label consumerDelaySummary = new Label();
    private final Label occupancy = new Label();
    private final Label totals = new Label();
    private final Label waitHighlight = new Label("No queue wait currently reported");
    private final ProgressBar occupancyBar = new ProgressBar(0);
    private final FlowPane slots = new FlowPane(10, 10);
    private final TableView<WorkerRow> workerTable = new TableView<>();
    private final TextArea eventLog = new TextArea();
    private final ComboBox<String> presetSelector = new ComboBox<>(FXCollections.observableArrayList(
            "1. Empty queue / waiting consumer",
            "2. Basic produce then consume",
            "3. Full queue / producer backpressure",
            "4. Multiple producers and consumers (M:N)",
            "5. Burst production / slow consumption",
            "6. Slow production / fast consumption",
            "7. Graceful shutdown, drain, and reset"));

    public MainController() {
        engineSelector.getSelectionModel().selectFirst();
        queue = new LockConditionQueue(5);
        queue.setEventListener(pendingEvents::offer);
        producerDelay.valueProperty().addListener((observable, oldValue, newValue) -> updateDelaySummary());
        consumerDelay.valueProperty().addListener((observable, oldValue, newValue) -> updateDelaySummary());
        updateDelaySummary();
        configureWorkerTable();
    }

    public Parent createView() {
        BorderPane root = new BorderPane();
        root.setPadding(new Insets(14));
        root.setStyle("-fx-background-color: #f3f6fb; -fx-font-family: 'Segoe UI';");
        root.setTop(createControls());
        root.setCenter(createMainContent());
        root.setBottom(createEventPanel());
        BorderPane.setMargin(root.getCenter(), new Insets(12, 0, 12, 0));
        refreshView();
        return root;
    }

    public void startTelemetry() {
        // Timeline runs refreshView on the JavaFX Application Thread every 150 ms.
        // snapshot() is synchronized inside the selected engine, providing consistent UI reads.
        telemetry = new Timeline(new KeyFrame(Duration.millis(150), event -> refreshView()));
        telemetry.setCycleCount(Timeline.INDEFINITE);
        telemetry.play();
    }

    public void shutdown() {
        if (telemetry != null) {
            telemetry.stop();
        }
        stopAllWorkers();
        lifecycle.shutdownNow();
    }

    private Node createControls() {
        VBox wrapper = new VBox(12);
        wrapper.setPadding(new Insets(14, 16, 16, 16));
        wrapper.setStyle("-fx-background-color: white; -fx-background-radius: 12;");

        HBox setupRow = new HBox(12);
        setupRow.setAlignment(Pos.CENTER);
        Node queueSettings = createQueueSettings();
        Node scenarioSettings = createScenarioSettings();
        HBox.setHgrow(queueSettings, Priority.ALWAYS);
        HBox.setHgrow(scenarioSettings, Priority.ALWAYS);
        setupRow.getChildren().addAll(queueSettings, scenarioSettings);

        HBox workerSettings = new HBox(12,
                createWorkerSettings("PRODUCERS", producerCount, producerDelay, producerDelaySummary, "#0f766e"),
                createWorkerSettings("CONSUMERS", consumerCount, consumerDelay, consumerDelaySummary, "#7c3aed"));
        workerSettings.setAlignment(Pos.CENTER);
        HBox.setHgrow(workerSettings.getChildren().get(0), Priority.ALWAYS);
        HBox.setHgrow(workerSettings.getChildren().get(1), Priority.ALWAYS);

        wrapper.getChildren().addAll(setupRow, workerSettings, createActionControls());
        return wrapper;
    }

    private Node createQueueSettings() {
        VBox section = sectionCard("QUEUE SETTINGS");
        HBox config = new HBox(10);
        config.setAlignment(Pos.BOTTOM_LEFT);
        capacity.setEditable(false);
        capacity.setPrefWidth(88);
        engineSelector.setPrefWidth(210);
        Button apply = button("Apply queue settings", "#2563eb");
        apply.setOnAction(event -> applySettings());
        VBox capacityField = labeled("Capacity (1–10)", capacity);
        VBox engineField = labeled("Synchronization engine", engineSelector);
        HBox.setHgrow(engineField, Priority.ALWAYS);
        config.getChildren().addAll(capacityField, engineField, apply);
        section.getChildren().add(config);
        return section;
    }

    private Node createScenarioSettings() {
        VBox section = sectionCard("QUICK SCENARIO");
        HBox scenario = new HBox(10);
        scenario.setAlignment(Pos.BOTTOM_LEFT);
        presetSelector.setMaxWidth(Double.MAX_VALUE);
        HBox.setHgrow(presetSelector, Priority.ALWAYS);
        Button runPreset = button("Run scenario", "#334155");
        runPreset.setOnAction(event -> runPreset());
        scenario.getChildren().addAll(presetSelector, runPreset);
        presetSelector.getSelectionModel().selectFirst();
        section.getChildren().add(scenario);
        return section;
    }

    private Node createWorkerSettings(String title, Spinner<Integer> count, Slider delay,
                                      Label delaySummary, String accent) {
        VBox section = sectionCard(title);
        Label countLabel = new Label("Worker threads");
        countLabel.setStyle("-fx-text-fill: #475569;");
        count.setPrefWidth(78);
        delay.setMaxWidth(Double.MAX_VALUE);
        delay.setShowTickMarks(true);
        delay.setMajorTickUnit(500);
        delaySummary.setStyle("-fx-font-weight: bold; -fx-text-fill: " + accent + ";");

        Region spacer = new Region();
        HBox countRow = new HBox(8, countLabel, count, spacer, delaySummary);
        countRow.setAlignment(Pos.CENTER_LEFT);
        HBox.setHgrow(spacer, Priority.ALWAYS);
        section.getChildren().addAll(countRow, delay);
        return section;
    }

    private VBox createActionControls() {
        VBox section = new VBox(7);
        Label title = new Label("OPERATIONS");
        title.setStyle("-fx-font-size: 11px; -fx-font-weight: bold; -fx-text-fill: #64748b;");
        FlowPane actions = new FlowPane(8, 8);
        actions.setAlignment(Pos.CENTER_LEFT);
        Button singleProduce = button("Single Produce", "#0f766e");
        singleProduce.setOnAction(event -> startSingle(WorkerRole.PRODUCER));
        Button singleConsume = button("Single Consume", "#7c3aed");
        singleConsume.setOnAction(event -> startSingle(WorkerRole.CONSUMER));
        Button startAuto = button("Start Auto", "#16a34a");
        startAuto.setOnAction(event -> startConfiguredWorkers());
        Button pause = button("Pause", "#d97706");
        pause.setOnAction(event -> {
            synchronized (this) {
                paused = !paused;
                if (!paused) {
                    // Resume all workers waiting on this intrinsic monitor.
                    notifyAll();
                }
            }
            pause.setText(paused ? "Resume" : "Pause");
            appendLog("CONTROL  " + (paused ? "Workers paused before their next operation." : "Workers resumed."));
        });
        Button stopProducers = button("Stop Producers", "#475569");
        stopProducers.setOnAction(event -> stopRole(WorkerRole.PRODUCER));
        Button drain = button("Drain & Stop", "#475569");
        drain.setOnAction(event -> drainAndStop());
        Button reset = button("Reset", "#dc2626");
        reset.setOnAction(event -> reset());
        actions.getChildren().addAll(singleProduce, singleConsume, startAuto, pause, stopProducers, drain, reset);
        section.getChildren().addAll(title, actions);
        return section;
    }

    private static VBox sectionCard(String title) {
        Label heading = new Label(title);
        heading.setStyle("-fx-font-size: 11px; -fx-font-weight: bold; -fx-text-fill: #64748b;");
        VBox section = new VBox(9);
        section.setPadding(new Insets(10, 12, 11, 12));
        section.setStyle("-fx-background-color: #f8fafc; -fx-background-radius: 9;"
                + "-fx-border-color: #e2e8f0; -fx-border-radius: 9;");
        section.getChildren().add(heading);
        return section;
    }

    private Node createMainContent() {
        VBox queuePanel = new VBox(10);
        queuePanel.setPadding(new Insets(14));
        queuePanel.setStyle("-fx-background-color: white; -fx-background-radius: 12;");
        Label queueTitle = new Label("SHARED BOUNDED BUFFER");
        queueTitle.setStyle("-fx-font-size: 15px; -fx-font-weight: bold; -fx-text-fill: #0f172a;");
        occupancy.setStyle("-fx-font-size: 13px; -fx-font-weight: bold;");
        occupancyBar.setMaxWidth(Double.MAX_VALUE);
        slots.setPadding(new Insets(6));
        slots.setPrefWrapLength(550);
        waitHighlight.setWrapText(true);
        waitHighlight.setPadding(new Insets(10));
        waitHighlight.setStyle("-fx-background-color: #eff6ff; -fx-background-radius: 8; -fx-text-fill: #1d4ed8;");
        totals.setStyle("-fx-text-fill: #475569;");
        queuePanel.getChildren().addAll(queueTitle, occupancy, occupancyBar, slots, waitHighlight, totals);
        VBox.setVgrow(slots, Priority.ALWAYS);

        VBox workerPanel = new VBox(10);
        workerPanel.setPadding(new Insets(14));
        workerPanel.setStyle("-fx-background-color: white; -fx-background-radius: 12;");
        Label workerTitle = new Label("PRODUCER & CONSUMER THREADS");
        workerTitle.setStyle("-fx-font-size: 15px; -fx-font-weight: bold; -fx-text-fill: #0f172a;");
        workerTable.setColumnResizePolicy(TableView.CONSTRAINED_RESIZE_POLICY_FLEX_LAST_COLUMN);
        workerTable.setPlaceholder(new Label("No workers yet — start a producer or consumer."));
        workerPanel.getChildren().addAll(workerTitle, workerTable);
        VBox.setVgrow(workerTable, Priority.ALWAYS);

        javafx.scene.control.SplitPane split = new javafx.scene.control.SplitPane(queuePanel, workerPanel);
        split.setDividerPositions(0.52);
        return split;
    }

    private Node createEventPanel() {
        VBox panel = new VBox(6);
        Label title = new Label("EVENT & AUDIT LOG");
        title.setStyle("-fx-font-size: 14px; -fx-font-weight: bold; -fx-text-fill: #0f172a;");
        eventLog.setEditable(false);
        eventLog.setWrapText(false);
        eventLog.setPrefRowCount(8);
        eventLog.setStyle("-fx-font-family: Consolas; -fx-font-size: 11px;");
        panel.getChildren().addAll(title, eventLog);
        return panel;
    }

    private void configureWorkerTable() {
        TableColumn<WorkerRow, String> name = new TableColumn<>("Thread");
        name.setCellValueFactory(value -> value.getValue().name);
        TableColumn<WorkerRow, String> role = new TableColumn<>("Role");
        role.setCellValueFactory(value -> value.getValue().role);
        TableColumn<WorkerRow, String> status = new TableColumn<>("Status");
        status.setCellValueFactory(value -> value.getValue().status);
        TableColumn<WorkerRow, String> count = new TableColumn<>("Items");
        count.setCellValueFactory(value -> value.getValue().count);
        TableColumn<WorkerRow, Void> stop = new TableColumn<>("Action");
        stop.setCellFactory(column -> new javafx.scene.control.TableCell<>() {
            private final Button stopButton = new Button("Stop");

            {
                stopButton.setOnAction(event -> {
                    WorkerRow row = getTableView().getItems().get(getIndex());
                    stopWorker(row.name.get());
                });
            }

            @Override
            protected void updateItem(Void item, boolean empty) {
                super.updateItem(item, empty);
                setGraphic(empty ? null : stopButton);
            }
        });
        workerTable.getColumns().setAll(List.of(name, role, status, count, stop));
    }

    private void applySettings() {
        if (workers.values().stream().anyMatch(worker -> worker.thread() != null && worker.thread().isAlive())
                || queue.snapshot().size() != 0) {
            showWarning("Stop all workers and drain or reset the queue before changing its settings.");
            return;
        }
        replaceQueue(capacity.getValue(), engineSelector.getValue());
        appendLog("CONTROL  Queue configured: capacity=" + capacity.getValue() + ", engine=" + engineSelector.getValue());
    }

    private void startConfiguredWorkers() {
        resumeWorkers();
        for (int i = 0; i < producerCount.getValue(); i++) {
            startWorker(WorkerRole.PRODUCER, true, (int) producerDelay.getValue());
        }
        for (int i = 0; i < consumerCount.getValue(); i++) {
            startWorker(WorkerRole.CONSUMER, true, (int) consumerDelay.getValue());
        }
    }

    private void startSingle(WorkerRole role) {
        startWorker(role, false, 0);
    }

    private void startWorker(WorkerRole role, boolean repeat, int delayMillis) {
        if (resetting) {
            return;
        }
        String name = role == WorkerRole.PRODUCER ? "Producer-" + (++producerSequence)
                : "Consumer-" + (++consumerSequence);
        WorkerState state = new WorkerState(name, role);
        workers.put(name, state);
        MessageQueueEngine selectedQueue = queue;
        Runnable task = role == WorkerRole.PRODUCER
                ? new ProducerTask(state, selectedQueue, messageIds, delayMillis, repeat, this::awaitIfPaused)
                : new ConsumerTask(state, selectedQueue, delayMillis, repeat, this::awaitIfPaused);
        Thread thread = new Thread(task, name);
        thread.setDaemon(true);
        state.setThread(thread);
        thread.start();
    }

    private void awaitIfPaused() {
        // Java intrinsic monitor: wait atomically releases this monitor while paused;
        // synchronized resume code calls notifyAll to wake and recheck the pause predicate.
        synchronized (this) {
            while (paused) {
                try {
                    wait();
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private void stopWorker(String name) {
        WorkerState worker = workers.get(name);
        if (worker != null && worker.thread() != null) {
            worker.thread().interrupt();
        }
    }

    private void stopRole(WorkerRole role) {
        workers.values().stream().filter(worker -> worker.role() == role)
                .forEach(worker -> {
                    if (worker.thread() != null) {
                        worker.thread().interrupt();
                    }
                });
        appendLog("CONTROL  Stop requested for all " + role.name().toLowerCase() + " threads.");
    }

    private void stopAllWorkers() {
        synchronized (this) {
            paused = false;
            notifyAll();
        }
        workers.values().forEach(worker -> {
            if (worker.thread() != null) {
                worker.thread().interrupt();
            }
        });
    }

    private void drainAndStop() {
        resumeWorkers();
        // Graceful shutdown stops producers first, then consumers finish the remaining items.
        stopRole(WorkerRole.PRODUCER);
        QueueSnapshot current = queue.snapshot();
        if (current.size() > 0 && workers.values().stream().noneMatch(
                worker -> worker.role() == WorkerRole.CONSUMER && worker.thread() != null && worker.thread().isAlive())) {
            startWorker(WorkerRole.CONSUMER, true, (int) consumerDelay.getValue());
        }
        Thread coordinator = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                if (queue.snapshot().size() == 0) {
                    stopAllWorkers();
                    Platform.runLater(() -> appendLog("CONTROL  Queue drained; all worker threads have been stopped."));
                    return;
                }
                try {
                    Thread.sleep(100);
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }, "drain-coordinator");
        coordinator.setDaemon(true);
        coordinator.start();
        appendLog("CONTROL  Producers stopping; consumers will drain remaining messages.");
    }

    private void reset() {
        if (resetting) {
            return;
        }
        resetting = true;
        stopAllWorkers();
        int nextCapacity = capacity.getValue();
        String nextEngine = engineSelector.getValue();
        lifecycle.execute(() -> {
            for (WorkerState worker : workers.values()) {
                Thread thread = worker.thread();
                if (thread != null && thread != Thread.currentThread()) {
                    try {
                        thread.join();
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
            Platform.runLater(() -> {
                workers.clear();
                pendingEvents.clear();
                messageIds.set(0);
                replaceQueue(nextCapacity, nextEngine);
                eventLog.clear();
                appendLog("CONTROL  Queue and counters reset.");
                resetting = false;
                refreshView();
            });
        });
    }

    private void resumeWorkers() {
        synchronized (this) {
            paused = false;
            notifyAll();
        }
    }

    private void replaceQueue(int size, String engine) {
        queue = "Semaphores + Mutex".equals(engine)
                ? new SemaphoreQueue(size) : new LockConditionQueue(size);
        queue.setEventListener(pendingEvents::offer);
        messageIds.set(0);
        refreshView();
    }

    private void runPreset() {
        String selected = presetSelector.getValue();
        if (selected == null) {
            return;
        }
        // Presets demonstrate: (1) empty-queue consumer waits, (2) basic produce/consume,
        // (3) full-queue producer backpressure, (4) M:N contention, (5) burst production,
        // (6) slow production with fast consumption, and (7) graceful producer-stop/drain.
        switch (presetSelector.getSelectionModel().getSelectedIndex()) {
            case 0 -> {
                capacity.getValueFactory().setValue(5);
                reset();
                lifecycle.schedule(() -> Platform.runLater(() -> startWorker(WorkerRole.CONSUMER, true,
                        (int) consumerDelay.getValue())), 250, TimeUnit.MILLISECONDS);
            }
            case 1 -> {
                reset();
                lifecycle.schedule(() -> Platform.runLater(() -> {
                    startSingle(WorkerRole.PRODUCER);
                    lifecycle.schedule(() -> Platform.runLater(() -> startSingle(WorkerRole.CONSUMER)),
                            350, TimeUnit.MILLISECONDS);
                }), 250, TimeUnit.MILLISECONDS);
            }
            case 2 -> {
                reset();
                lifecycle.schedule(() -> Platform.runLater(() -> {
                    for (int i = 0; i < capacity.getValue(); i++) {
                        startSingle(WorkerRole.PRODUCER);
                    }
                    lifecycle.schedule(() -> Platform.runLater(() -> startSingle(WorkerRole.PRODUCER)),
                            350, TimeUnit.MILLISECONDS);
                }), 250, TimeUnit.MILLISECONDS);
            }
            case 3 -> {
                producerCount.getValueFactory().setValue(3);
                consumerCount.getValueFactory().setValue(3);
                producerDelay.setValue(350);
                consumerDelay.setValue(600);
                startConfiguredWorkers();
            }
            case 4 -> {
                producerCount.getValueFactory().setValue(2);
                consumerCount.getValueFactory().setValue(1);
                producerDelay.setValue(100);
                consumerDelay.setValue(1500);
                startConfiguredWorkers();
            }
            case 5 -> {
                producerCount.getValueFactory().setValue(1);
                consumerCount.getValueFactory().setValue(3);
                producerDelay.setValue(1300);
                consumerDelay.setValue(150);
                startConfiguredWorkers();
            }
            case 6 -> drainAndStop();
            default -> { }
        }
    }

    private void refreshView() {
        QueueSnapshot snapshot = queue.snapshot();
        occupancy.setText(snapshot.size() + " / " + snapshot.capacity() + " slots occupied — "
                + Math.round(100.0 * snapshot.size() / snapshot.capacity()) + "%");
        occupancyBar.setProgress((double) snapshot.size() / snapshot.capacity());
        totals.setText("Produced: " + snapshot.totalProduced() + "    Consumed: " + snapshot.totalConsumed()
                + "    In queue: " + snapshot.size() + "    Invariant: "
                + (snapshot.invariantHolds() ? "PASS" : "FAIL"));

        List<Node> slotCards = new ArrayList<>();
        for (int i = 0; i < snapshot.capacity(); i++) {
            VBox card = new VBox(4);
            card.setPrefWidth(150);
            card.setMinHeight(94);
            card.setPadding(new Insets(9));
            card.setStyle("-fx-background-color: #f8fafc; -fx-border-color: #cbd5e1; -fx-border-radius: 8; -fx-background-radius: 8;");
            Label slot = new Label("[" + i + "]");
            slot.setStyle("-fx-font-weight: bold; -fx-text-fill: #334155;");
            card.getChildren().add(slot);
            if (i < snapshot.messages().size()) {
                Message message = snapshot.messages().get(i);
                Label id = new Label("Message #" + message.id());
                Label producer = new Label(message.producer());
                Label payload = new Label(message.payload());
                Label time = new Label(TIME.format(message.createdAt()));
                id.setStyle("-fx-font-weight: bold; -fx-text-fill: #0f766e;");
                payload.setStyle("-fx-text-fill: #475569;");
                time.setStyle("-fx-font-size: 10px; -fx-text-fill: #64748b;");
                card.getChildren().addAll(id, producer, payload, time);
                card.setStyle("-fx-background-color: #ecfdf5; -fx-border-color: #34d399; -fx-border-radius: 8; -fx-background-radius: 8;");
            } else {
                Label empty = new Label("[EMPTY]");
                empty.setStyle("-fx-text-fill: #94a3b8;");
                card.getChildren().add(empty);
            }
            slotCards.add(card);
        }
        slots.getChildren().setAll(slotCards);
        workerTable.getItems().setAll(workers.values().stream()
                .sorted(Comparator.comparing(WorkerState::name))
                .map(WorkerRow::new).toList());
        drainEvents();
    }

    private void drainEvents() {
        QueueEvent event;
        int drained = 0;
        while (drained++ < 250 && (event = pendingEvents.poll()) != null) {
            String message = event.message() == null ? "" : " #" + event.message().id();
            appendLog(TIME.format(event.time()) + "  " + event.type() + "  "
                    + (event.threadName() == null ? "" : event.threadName()) + message
                    + (event.detail() == null ? "" : "  |  " + event.detail()));
            if (event.type() == QueueEvent.Type.WAIT_FULL || event.type() == QueueEvent.Type.WAIT_EMPTY) {
                waitHighlight.setText(event.type() == QueueEvent.Type.WAIT_FULL
                        ? "⏳ " + event.threadName() + " is WAITING — queue full; producer backpressure is active."
                        : "⏳ " + event.threadName() + " is WAITING — queue empty; no message was consumed.");
                waitHighlight.setStyle("-fx-background-color: #fef3c7; -fx-background-radius: 8; -fx-text-fill: #92400e;");
            } else if (event.type() == QueueEvent.Type.RESUMED_FULL || event.type() == QueueEvent.Type.RESUMED_EMPTY) {
                waitHighlight.setText(event.threadName() + " resumed — " + event.detail());
                waitHighlight.setStyle("-fx-background-color: #dcfce7; -fx-background-radius: 8; -fx-text-fill: #166534;");
            }
            WorkerState worker = workers.get(event.threadName());
            if (worker != null && worker.thread() != null && worker.thread().isAlive()) {
                if (event.type() == QueueEvent.Type.WAIT_FULL) {
                    worker.setStatus("WAITING (QUEUE FULL)");
                } else if (event.type() == QueueEvent.Type.WAIT_EMPTY) {
                    worker.setStatus("WAITING (QUEUE EMPTY)");
                } else if (event.type() == QueueEvent.Type.RESUMED_FULL || event.type() == QueueEvent.Type.RESUMED_EMPTY) {
                    worker.setStatus(worker.role() == WorkerRole.PRODUCER ? "PRODUCING" : "CONSUMING");
                }
            }
        }
    }

    private void appendLog(String line) {
        if (eventLog.getText().length() > 50_000) {
            eventLog.deleteText(0, 10_000);
        }
        eventLog.appendText(line + System.lineSeparator());
    }

    private void updateDelaySummary() {
        producerDelaySummary.setText(Math.round(producerDelay.getValue()) + " ms");
        consumerDelaySummary.setText(Math.round(consumerDelay.getValue()) + " ms");
    }

    private void showWarning(String message) {
        Alert alert = new Alert(Alert.AlertType.WARNING, message, ButtonType.OK);
        alert.setHeaderText("Queue settings cannot be changed now");
        alert.show();
    }

    private static VBox labeled(String title, Node control) {
        VBox box = new VBox(3, new Label(title), control);
        return box;
    }

    private static Button button(String text, String color) {
        Button button = new Button(text);
        button.setStyle("-fx-background-color: " + color
                + "; -fx-text-fill: white; -fx-font-weight: bold; -fx-background-radius: 7;");
        return button;
    }

    private static final class WorkerRow {
        private final javafx.beans.property.SimpleStringProperty name;
        private final javafx.beans.property.SimpleStringProperty role;
        private final javafx.beans.property.SimpleStringProperty status;
        private final javafx.beans.property.SimpleStringProperty count;

        private WorkerRow(WorkerState worker) {
            name = new javafx.beans.property.SimpleStringProperty(worker.name());
            role = new javafx.beans.property.SimpleStringProperty(worker.role().name());
            status = new javafx.beans.property.SimpleStringProperty(worker.status());
            count = new javafx.beans.property.SimpleStringProperty(Long.toString(worker.itemCount()));
        }
    }
}
