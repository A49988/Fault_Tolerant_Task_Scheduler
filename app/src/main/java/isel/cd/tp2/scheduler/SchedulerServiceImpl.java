package isel.cd.tp2.scheduler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.MessageProperties;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import isel.cd.tp2.common.JobMessage;
import isel.cd.tp2.common.RabbitTopology;
import isel.cd.tp2.common.ResultMessage;
import isel.cd.tp2.grpc.*;
import spread.*;

import java.io.IOException;
import java.net.InetAddress;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class SchedulerServiceImpl extends SchedulerGrpc.SchedulerImplBase implements AdvancedMessageListener {

    private static final DateTimeFormatter HMS = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final String SPREAD_GROUP = "sched";

    private final String replicaName;
    private final int quorumSize;
    private final Channel publishChannel;
    private final Channel consumeChannel;
    private final ObjectMapper mapper = new ObjectMapper();

    private final SpreadConnection spreadConnection;
    private final SpreadGroup schedGroup;

    private final AtomicInteger nextTaskId = new AtomicInteger(1);
    private final Map<String, TaskRecord> tasks = new ConcurrentHashMap<>();
    private final Map<String, Execution> executions = Collections.synchronizedMap(new LinkedHashMap<>());
    private final Set<StreamObserver<Execution>> watchers = ConcurrentHashMap.newKeySet();

    // Leadership & quorum state
    private volatile boolean isLeader = false;
    private volatile String currentLeader = null;
    private volatile List<String> currentMembership = List.of();
    private final Object consumerLock = new Object();
    private volatile String resultsConsumerTag = null;

    // Prevents duplicate RabbitMQ publishes while DISPATCHED is in-flight in Spread
    private final Set<String> inFlightDispatches = ConcurrentHashMap.newKeySet();

    // Pending futures awaiting Spread total-order delivery
    private final Map<String, CompletableFuture<TaskId>> pendingRegistrations = new ConcurrentHashMap<>();
    private final Map<String, CompletableFuture<Void>> pendingResultAcks = new ConcurrentHashMap<>();

    // State transfer synchronization for joining replicas
    private final CountDownLatch stateReadyLatch = new CountDownLatch(1);
    private final Object stateLock = new Object();
    private volatile boolean stateReady = false;
    private final List<SpreadEvent> bufferedEvents = new ArrayList<>();

    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "scheduler-timer");
        t.setDaemon(true);
        return t;
    });

    public SchedulerServiceImpl(
            String replicaName,
            int totalReplicas,
            String spreadHost,
            int spreadPort,
            Channel publishChannel,
            Channel consumeChannel
    ) throws Exception {
        this.replicaName = replicaName;
        this.quorumSize = (totalReplicas / 2) + 1;
        this.publishChannel = publishChannel;
        this.consumeChannel = consumeChannel;

        this.spreadConnection = new SpreadConnection();
        this.spreadConnection.connect(InetAddress.getByName(spreadHost), spreadPort, replicaName, false, true);
        this.spreadConnection.add(this);

        this.schedGroup = new SpreadGroup();
        this.schedGroup.join(this.spreadConnection, SPREAD_GROUP);

        timer.scheduleAtFixedRate(this::tick, 0, 1, TimeUnit.SECONDS);
    }

    /** Blocks until initial state transfer (or solo boot) finishes before opening gRPC. */
    public void awaitStateReady() throws InterruptedException {
        stateReadyLatch.await();
    }

    // --- Spread Callbacks (must never throw uncaught exceptions) ---

    @Override
    public void membershipMessageReceived(SpreadMessage message) {
        try {
            MembershipInfo info = message.getMembershipInfo();
            if (info == null || !info.isRegularMembership()) {
                return;
            }

            SpreadGroup[] members = info.getMembers();
            List<String> sortedReplicas = Arrays.stream(members)
                    .map(SchedulerServiceImpl::extractReplicaName)
                    .sorted()
                    .toList();

            System.out.printf("%s  [Spread %s] Membership view: %s (quorum=%d/%d)%n",
                    fmt(now()), replicaName, sortedReplicas, sortedReplicas.size(), quorumSize);

            // Handle State Transfer on JOIN
            if (info.isCausedByJoin()) {
                SpreadGroup joinedGroup = info.getJoined();
                String joinedReplica = extractReplicaName(joinedGroup);

                if (joinedReplica.equals(this.replicaName)) {
                    if (members.length == 1) {
                        synchronized (stateLock) {
                            stateReady = true;
                        }
                        stateReadyLatch.countDown();
                        System.out.printf("[Scheduler %s] First member in group; state initialized empty.%n", replicaName);
                    } else {
                        System.out.printf("[Scheduler %s] Joined existing group; waiting for STATE_TRANSFER...%n", replicaName);
                    }
                } else {
                    // Existing members pick the lowest-ID pre-existing member as single donor
                    String donor = sortedReplicas.stream()
                            .filter(name -> !name.equals(joinedReplica))
                            .findFirst()
                            .orElse(null);

                    if (this.replicaName.equals(donor)) {
                        sendStateTransfer(joinedGroup.toString());
                    }
                }
            } else {
                // Fallback if all other members left while this replica was awaiting state transfer
                synchronized (stateLock) {
                    if (!stateReady && members.length == 1) {
                        stateReady = true;
                        bufferedEvents.clear();
                        stateReadyLatch.countDown();
                    }
                }
            }

            updateLeadership(sortedReplicas);

        } catch (Throwable t) {
            System.err.printf("[Scheduler %s] Error in membership callback: %s%n", replicaName, t.getMessage());
            t.printStackTrace();
        }
    }

    @Override
    public void regularMessageReceived(SpreadMessage message) {
        try {
            SpreadEvent event = mapper.readValue(message.getData(), SpreadEvent.class);

            if (event.type() == SpreadEvent.Type.STATE_TRANSFER) {
                applyStateTransfer(event);
                return;
            }

            synchronized (stateLock) {
                if (!stateReady) {
                    bufferedEvents.add(event);
                    return;
                }
            }

            applyEvent(event);

        } catch (Throwable t) {
            System.err.printf("[Scheduler %s] Error in regularMessageReceived: %s%n", replicaName, t.getMessage());
            t.printStackTrace();
        }
    }

    private synchronized void updateLeadership(List<String> sortedReplicas) {
        currentMembership = List.copyOf(sortedReplicas);
        boolean hasQuorum = sortedReplicas.size() >= quorumSize;
        String newLeader = hasQuorum ? sortedReplicas.get(0) : null;
        boolean electedHere = replicaName.equals(newLeader);
        boolean ready;
        synchronized (stateLock) {
            ready = stateReady;
        }
        boolean nowLeader = ready && electedHere;

        boolean wasLeader = this.isLeader;
        this.currentLeader = newLeader;
        this.isLeader = nowLeader;

        if (!wasLeader && nowLeader) {
            System.out.printf("%s  [Scheduler %s] ELECTED LEADER (view=%s)%n",
                    fmt(now()), replicaName, sortedReplicas);
            inFlightDispatches.clear();
            startResultsConsumer();
        } else if (wasLeader && !nowLeader) {
            System.out.printf("%s  [Scheduler %s] LOST LEADERSHIP (newLeader=%s, view=%s)%n",
                    fmt(now()), replicaName, newLeader, sortedReplicas);
            inFlightDispatches.clear();
            stopResultsConsumer();
        } else if (!ready && electedHere) {
            System.out.printf("%s  [Scheduler %s] Elected in membership view; waiting for state transfer before activating leadership.%n",
                    fmt(now()), replicaName);
        } else {
            System.out.printf("%s  [Scheduler %s] Role=%s (leader=%s)%n",
                    fmt(now()), replicaName, nowLeader ? "LEADER" : "FOLLOWER", newLeader);
        }
    }

    // --- State Machine Application ---

    private void applyStateTransfer(SpreadEvent snapshot) {
        List<SpreadEvent> bufferedTriggers = new ArrayList<>();
        synchronized (stateLock) {
            if (stateReady) {
                return;
            }
            tasks.clear();
            if (snapshot.allTasks() != null) {
                String prefix = replicaName + "-";
                int maxSeq = 0;
                for (SpreadEvent.TaskSnapshot ts : snapshot.allTasks()) {
                    tasks.put(ts.id(), ts.toRecord());
                    if (ts.id().startsWith(prefix)) {
                        try {
                            maxSeq = Math.max(maxSeq, Integer.parseInt(ts.id().substring(prefix.length())));
                        } catch (NumberFormatException ignored) {}
                    }
                }
                nextTaskId.set(maxSeq + 1);
            }

            synchronized (executions) {
                executions.clear();
                if (snapshot.allExecutions() != null) {
                    for (SpreadEvent.ExecutionSnapshot es : snapshot.allExecutions()) {
                        executions.put(es.execId(), es.toProto());
                    }
                }
            }

            System.out.printf("[Scheduler %s] Applied STATE_TRANSFER (tasks=%d, executions=%d, buffered=%d)%n",
                    replicaName, tasks.size(), executions.size(), bufferedEvents.size());

            for (SpreadEvent buffered : bufferedEvents) {
                if (buffered.type() == SpreadEvent.Type.TRIGGER) {
                    bufferedTriggers.add(buffered);
                } else {
                    applyEvent(buffered);
                }
            }
            bufferedEvents.clear();
            stateReady = true;
        }
        // A joining replica may already be the deterministic leader. Activate it only
        // after installing the snapshot and replaying state-changing events.
        updateLeadership(currentMembership);
        for (SpreadEvent trigger : bufferedTriggers) {
            applyEvent(trigger);
        }
        stateReadyLatch.countDown();
    }

    private void sendStateTransfer(String targetPrivateGroup) {
        try {
            List<SpreadEvent.TaskSnapshot> taskSnapshots = new ArrayList<>();
            for (TaskRecord record : tasks.values()) {
                synchronized (record) {
                    taskSnapshots.add(SpreadEvent.TaskSnapshot.fromRecord(record));
                }
            }

            List<SpreadEvent.ExecutionSnapshot> execSnapshots = new ArrayList<>();
            synchronized (executions) {
                for (Execution e : executions.values()) {
                    execSnapshots.add(SpreadEvent.ExecutionSnapshot.fromProto(e));
                }
            }

            SpreadEvent transfer = SpreadEvent.stateTransfer(taskSnapshots, execSnapshots);
            SpreadMessage msg = new SpreadMessage();
            msg.setSafe();
            msg.addGroup(targetPrivateGroup);
            msg.setData(mapper.writeValueAsBytes(transfer));
            spreadConnection.multicast(msg);

            System.out.printf("[Scheduler %s] Sent STATE_TRANSFER to %s (tasks=%d, executions=%d)%n",
                    replicaName, targetPrivateGroup, taskSnapshots.size(), execSnapshots.size());
        } catch (Exception e) {
            System.err.printf("[Scheduler %s] Failed to send STATE_TRANSFER: %s%n", replicaName, e.getMessage());
        }
    }

    private void applyEvent(SpreadEvent event) {
        switch (event.type()) {
            case REGISTER -> {
                SpreadEvent.TaskSnapshot ts = event.task();
                tasks.putIfAbsent(ts.id(), ts.toRecord());
                System.out.printf("%s  [%s] Applied REGISTER %s (%s, interval=%ds, input=%s)%n",
                        fmt(now()), replicaName, ts.id(), ts.type(), ts.intervalSeconds(), ts.inputDir());

                CompletableFuture<TaskId> future = pendingRegistrations.remove(ts.id());
                if (future != null) {
                    future.complete(TaskId.newBuilder().setId(ts.id()).build());
                }
            }

            case TRIGGER -> {
                // Only the leader publishes the job and broadcasts DISPATCHED
                if (isLeader) {
                    TaskRecord record = tasks.get(event.taskId());
                    if (record != null) {
                        timer.submit(() -> {
                            if (isLeader) {
                                publishAndBroadcastDispatch(record.getDefinition(), event.scheduledTime(), false);
                            }
                        });
                    }
                }
            }

            case DISPATCHED -> {
                inFlightDispatches.remove(event.execId());

                Execution exec = Execution.newBuilder()
                        .setExecId(event.execId())
                        .setTaskId(event.taskId())
                        .setScheduledTime(event.scheduledTime())
                        .setState("DISPATCHED")
                        .setResultPath("")
                        .setError("")
                        .build();

                executions.putIfAbsent(event.execId(), exec);
                notifyWatchers(exec);

                if (event.periodic()) {
                    TaskRecord record = tasks.get(event.taskId());
                    if (record != null) {
                        synchronized (record) {
                            long expectedSt = record.getT0() + record.getK() * record.getDefinition().getIntervalSeconds();
                            if (expectedSt == event.scheduledTime()) {
                                record.incrementK();
                            }
                        }
                    }
                }

                System.out.printf("%s  [%s] Applied DISPATCHED %s (periodic=%b)%n",
                        fmt(now()), replicaName, event.execId(), event.periodic());
            }

            case FINAL_STATE -> {
                Execution existing = executions.get(event.execId());
                if (existing != null
                        && !"DONE".equals(existing.getState())
                        && !"FAILED".equals(existing.getState())) {
                    Execution updated = existing.toBuilder()
                            .setState(event.state())
                            .setResultPath(event.resultPath() != null ? event.resultPath() : "")
                            .setError(event.error() != null ? event.error() : "")
                            .build();
                    executions.put(event.execId(), updated);
                    notifyWatchers(updated);
                    System.out.printf("%s  [%s] Applied %s for %s (worker=%s)%n",
                            fmt(now()), replicaName, event.state(), event.execId(), event.worker());
                }

                CompletableFuture<Void> ackFuture = pendingResultAcks.remove(event.execId());
                if (ackFuture != null) {
                    ackFuture.complete(null);
                }
            }

            case STATE_TRANSFER -> {
                // Handled separately before applyEvent
            }
        }
    }

    // --- Periodic Dispatch (Leader Only) ---

    private void tick() {
        try {
            if (!stateReady || !isLeader) {
                return;
            }

            long now = now();
            for (TaskRecord record : tasks.values()) {
                synchronized (record) {
                    TaskDef def = record.getDefinition();
                    long interval = def.getIntervalSeconds();
                    long kCursor = record.getK();
                    long st;

                    while (isLeader && (st = record.getT0() + kCursor * interval) <= now) {
                        String execId = def.getId() + "-" + st;
                        if (!executions.containsKey(execId) && inFlightDispatches.add(execId)) {
                            boolean ok = publishAndBroadcastDispatch(def, st, true);
                            if (!ok) {
                                inFlightDispatches.remove(execId);
                                break;
                            }
                        }
                        kCursor++;
                    }
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    /**
     * Crash-safety invariant (Section 5.3):
     * 1. Publish job to RabbitMQ jobs.<type>
     * 2. Only afterward multicast DISPATCHED(execId) to Spread
     */
    private boolean publishAndBroadcastDispatch(TaskDef def, long scheduledTime, boolean periodic) {
        String execId = def.getId() + "-" + scheduledTime;
        long now = now();

        try {
            JobMessage job = new JobMessage(
                    execId,
                    def.getId(),
                    def.getType(),
                    scheduledTime,
                    def.getInputDir()
            );
            byte[] payload = mapper.writeValueAsBytes(job);

            synchronized (publishChannel) {
                publishChannel.basicPublish(
                        RabbitTopology.JOBS_EXCHANGE,
                        def.getType(),
                        MessageProperties.PERSISTENT_TEXT_PLAIN,
                        payload
                );
            }

            System.out.printf("%s  [Leader %s] publish jobs.%-8s execId=%-18s scheduled=%s  atraso=%ds%n",
                    fmt(now), replicaName, def.getType(), execId, fmt(scheduledTime), now - scheduledTime);

            broadcastSafe(SpreadEvent.dispatched(execId, def.getId(), scheduledTime, periodic));
            return true;

        } catch (Exception e) {
            System.err.printf("%s  [Leader %s] ERROR dispatching %s: %s%n",
                    fmt(now), replicaName, execId, e.getMessage());
            return false;
        }
    }

    // --- RabbitMQ Results Consumer (Leader Only) ---

    private void startResultsConsumer() {
        if (!stateReady || !isLeader) {
            return;
        }
        synchronized (consumerLock) {
            if (resultsConsumerTag != null) {
                return;
            }
            try {
                DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                    long deliveryTag = delivery.getEnvelope().getDeliveryTag();
                    try {
                        if (!stateReady || !isLeader) {
                            consumeChannel.basicNack(deliveryTag, false, true);
                            return;
                        }

                        ResultMessage result = mapper.readValue(delivery.getBody(), ResultMessage.class);

                        // Crash-safety invariant (Section 5.3):
                        // Multicast final state to Spread and wait for delivery BEFORE acking RabbitMQ
                        CompletableFuture<Void> ackFuture = new CompletableFuture<>();
                        pendingResultAcks.put(result.execId(), ackFuture);

                        broadcastSafe(SpreadEvent.finalState(
                                result.execId(),
                                result.taskId(),
                                result.state(),
                                result.resultPath(),
                                result.error(),
                                result.worker()
                        ));

                        ackFuture.get(10, TimeUnit.SECONDS);
                        consumeChannel.basicAck(deliveryTag, false);

                    } catch (Exception e) {
                        System.err.printf("[Leader %s] Error handling result; requeueing: %s%n",
                                replicaName, e.getMessage());
                        try {
                            consumeChannel.basicNack(deliveryTag, false, true);
                        } catch (IOException ignored) {}
                    }
                };

                resultsConsumerTag = consumeChannel.basicConsume(
                        RabbitTopology.RESULTS_QUEUE, false, deliverCallback, tag -> {});
                System.out.printf("[Leader %s] Started consuming RabbitMQ '%s' queue.%n",
                        replicaName, RabbitTopology.RESULTS_QUEUE);
            } catch (IOException e) {
                System.err.printf("[Leader %s] Failed to start results consumer: %s%n", replicaName, e.getMessage());
            }
        }
    }

    private void stopResultsConsumer() {
        synchronized (consumerLock) {
            if (resultsConsumerTag != null) {
                try {
                    consumeChannel.basicCancel(resultsConsumerTag);
                    System.out.printf("[Scheduler %s] Cancelled RabbitMQ '%s' consumer.%n",
                            replicaName, RabbitTopology.RESULTS_QUEUE);
                } catch (IOException e) {
                    System.err.printf("[Scheduler %s] Error cancelling results consumer: %s%n",
                            replicaName, e.getMessage());
                } finally {
                    resultsConsumerTag = null;
                }
            }
        }
    }

    private void broadcastSafe(SpreadEvent event) throws IOException, SpreadException {
        SpreadMessage msg = new SpreadMessage();
        msg.setSafe();
        msg.addGroup(SPREAD_GROUP);
        msg.setData(mapper.writeValueAsBytes(event));
        spreadConnection.multicast(msg);
    }

    private void notifyWatchers(Execution execution) {
        for (StreamObserver<Execution> watcher : watchers) {
            try {
                synchronized (watcher) {
                    watcher.onNext(execution);
                }
            } catch (Exception e) {
                watchers.remove(watcher);
            }
        }
    }

    // --- gRPC Endpoints ---

    @Override
    public void registerTask(TaskDef request, StreamObserver<TaskId> responseObserver) {
        if (!RabbitTopology.TASK_TYPES.contains(request.getType())) {
            responseObserver.onError(Status.INVALID_ARGUMENT
                    .withDescription("Invalid task type: " + request.getType() + ". Allowed: " + RabbitTopology.TASK_TYPES)
                    .asRuntimeException());
            return;
        }
        if (request.getIntervalSeconds() <= 0) {
            responseObserver.onError(Status.INVALID_ARGUMENT
                    .withDescription("interval_seconds must be > 0")
                    .asRuntimeException());
            return;
        }
        if (request.getInputDir().isBlank()) {
            responseObserver.onError(Status.INVALID_ARGUMENT
                    .withDescription("input_dir must not be empty")
                    .asRuntimeException());
            return;
        }

        String id = replicaName + "-" + nextTaskId.getAndIncrement();
        long t0 = now();
        TaskDef storedDef = request.toBuilder().setId(id).build();

        CompletableFuture<TaskId> future = new CompletableFuture<>();
        pendingRegistrations.put(id, future);

        try {
            broadcastSafe(SpreadEvent.register(storedDef, t0));
            TaskId assignedId = future.get(10, TimeUnit.SECONDS);
            responseObserver.onNext(assignedId);
            responseObserver.onCompleted();
        } catch (Exception e) {
            pendingRegistrations.remove(id);
            responseObserver.onError(Status.INTERNAL
                    .withDescription("Failed to replicate task registration: " + e.getMessage())
                    .asRuntimeException());
        }
    }

    @Override
    public void triggerNow(TaskId request, StreamObserver<ExecId> responseObserver) {
        if (!tasks.containsKey(request.getId())) {
            responseObserver.onError(Status.NOT_FOUND
                    .withDescription("Task not found: " + request.getId())
                    .asRuntimeException());
            return;
        }

        long scheduledTime = now();
        String execId = request.getId() + "-" + scheduledTime;

        try {
            broadcastSafe(SpreadEvent.trigger(request.getId(), scheduledTime));
            responseObserver.onNext(ExecId.newBuilder().setId(execId).build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(Status.INTERNAL
                    .withDescription("Failed to broadcast TriggerNow: " + e.getMessage())
                    .asRuntimeException());
        }
    }

    @Override
    public void listTasks(Empty request, StreamObserver<TaskDef> responseObserver) {
        for (TaskRecord record : tasks.values()) {
            responseObserver.onNext(record.getDefinition());
        }
        responseObserver.onCompleted();
    }

    @Override
    public void listExecutions(TaskId request, StreamObserver<Execution> responseObserver) {
        String targetTaskId = request.getId();
        synchronized (executions) {
            for (Execution exec : executions.values()) {
                if (targetTaskId.isEmpty() || exec.getTaskId().equals(targetTaskId)) {
                    responseObserver.onNext(exec);
                }
            }
        }
        responseObserver.onCompleted();
    }

    @Override
    public void watchExecutions(Empty request, StreamObserver<Execution> responseObserver) {
        if (responseObserver instanceof ServerCallStreamObserver<Execution> serverObserver) {
            serverObserver.setOnCancelHandler(() -> {
                watchers.remove(responseObserver);
                System.out.printf("[Scheduler %s] Watcher disconnected.%n", replicaName);
            });
        }
        watchers.add(responseObserver);
        System.out.printf("[Scheduler %s] Watcher subscribed (total=%d)%n", replicaName, watchers.size());
    }

    public void shutdown() {
        timer.shutdownNow();
        stopResultsConsumer();
        try {
            schedGroup.leave();
            spreadConnection.disconnect();
        } catch (Exception ignored) {}
    }

    private static String extractReplicaName(SpreadGroup group) {
        String raw = group.toString(); // e.g., "#s1#localhost"
        String[] parts = raw.split("#");
        return parts.length >= 2 ? parts[1] : raw;
    }

    private static long now() {
        return Instant.now().getEpochSecond();
    }

    private static String fmt(long epochSeconds) {
        return LocalTime.ofInstant(Instant.ofEpochSecond(epochSeconds), ZoneId.systemDefault()).format(HMS);
    }
}
