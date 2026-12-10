package isel.cd.tp2.scheduler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.MessageProperties;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import isel.cd.tp2.common.RabbitTopology;
import isel.cd.tp2.common.ResultMessage;
import isel.cd.tp2.common.JobMessage;
import isel.cd.tp2.grpc.*;

import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class SchedulerServiceImpl extends SchedulerGrpc.SchedulerImplBase {

    private final Channel publishChannel;
    private final Channel consumeChannel;
    private final ObjectMapper mapper = new ObjectMapper();

    private final AtomicInteger taskCounter = new AtomicInteger(0);
    private final Map<String, TaskRecord> tasks = new ConcurrentHashMap<>();
    private final Map<String, Execution> executions = new ConcurrentHashMap<>();
    private final Set<StreamObserver<Execution>> watchers = ConcurrentHashMap.newKeySet();

    private final ScheduledExecutorService ticker = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "scheduler-ticker");
        t.setDaemon(true);
        return t;
    });

    public SchedulerServiceImpl(Channel publishChannel, Channel consumeChannel) throws IOException {
        this.publishChannel = publishChannel;
        this.consumeChannel = consumeChannel;

        startResultsConsumer();
        // Tick every 1 second to evaluate scheduled occurrences
        ticker.scheduleAtFixedRate(this::onTick, 1, 1, TimeUnit.SECONDS);
    }

    private void onTick() {
        long now = Instant.now().getEpochSecond();

        for (TaskRecord record : tasks.values()) {
            synchronized (record) {
                TaskDef def = record.getDefinition();
                long interval = def.getIntervalSeconds();

                while (record.getT0() + record.getK() * interval <= now) {
                    long scheduledTime = record.getT0() + record.getK() * interval;
                    dispatchJob(def, scheduledTime);
                    record.incrementK();
                }
            }
        }
    }

    private String dispatchJob(TaskDef def, long scheduledTime) {
        String execId = def.getId() + "-" + scheduledTime;

        Execution exec = Execution.newBuilder()
                .setExecId(execId)
                .setTaskId(def.getId())
                .setScheduledTime(scheduledTime)
                .setState("DISPATCHED")
                .setResultPath("")
                .setError("")
                .build();

        executions.put(execId, exec);
        notifyWatchers(exec);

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
            System.out.printf("[Scheduler] Dispatched %s (type=%s, scheduledTime=%d)%n",
                    execId, def.getType(), scheduledTime);
        } catch (IOException e) {
            System.err.printf("[Scheduler] Failed to publish %s: %s%n", execId, e.getMessage());
            Execution failedExec = exec.toBuilder()
                    .setState("FAILED")
                    .setError("Broker publish error: " + e.getMessage())
                    .build();
            executions.put(execId, failedExec);
            notifyWatchers(failedExec);
        }

        return execId;
    }

    private void startResultsConsumer() throws IOException {
        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            long deliveryTag = delivery.getEnvelope().getDeliveryTag();
            try {
                ResultMessage result = mapper.readValue(delivery.getBody(), ResultMessage.class);
                handleResult(result);
                consumeChannel.basicAck(deliveryTag, false);
            } catch (Exception e) {
                System.err.println("[Scheduler] Error processing result message: " + e.getMessage());
                // Requeue on transient parsing/handling failure
                consumeChannel.basicNack(deliveryTag, false, true);
            }
        };

        consumeChannel.basicConsume(RabbitTopology.RESULTS_QUEUE, false, deliverCallback, consumerTag -> {});
    }

    private void handleResult(ResultMessage result) {
        Execution existing = executions.get(result.execId());
        if (existing == null) {
            System.err.printf("[Scheduler] Received result for unknown exec_id=%s%n", result.execId());
            return;
        }

        // Idempotency check: ignore if already finalized
        if ("DONE".equals(existing.getState()) || "FAILED".equals(existing.getState())) {
            System.out.printf("[Scheduler] Ignoring duplicate result for %s (already %s)%n",
                    result.execId(), existing.getState());
            return;
        }

        Execution updated = existing.toBuilder()
                .setState(result.state())
                .setResultPath(result.resultPath() != null ? result.resultPath() : "")
                .setError(result.error() != null ? result.error() : "")
                .build();

        executions.put(result.execId(), updated);
        System.out.printf("[Scheduler] Execution %s -> %s (by %s)%n",
                updated.getExecId(), updated.getState(), result.worker());
        notifyWatchers(updated);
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

        String id = "t" + taskCounter.incrementAndGet();
        long t0 = Instant.now().getEpochSecond();

        TaskDef storedDef = request.toBuilder().setId(id).build();
        tasks.put(id, new TaskRecord(storedDef, t0));

        System.out.printf("[Scheduler] Registered task %s (type=%s, interval=%ds, input=%s, t0=%d)%n",
                id, storedDef.getType(), storedDef.getIntervalSeconds(), storedDef.getInputDir(), t0);

        responseObserver.onNext(TaskId.newBuilder().setId(id).build());
        responseObserver.onCompleted();
    }

    @Override
    public void triggerNow(TaskId request, StreamObserver<ExecId> responseObserver) {
        TaskRecord record = tasks.get(request.getId());
        if (record == null) {
            responseObserver.onError(Status.NOT_FOUND
                    .withDescription("Task not found: " + request.getId())
                    .asRuntimeException());
            return;
        }

        long now = Instant.now().getEpochSecond();
        // TriggerNow dispatches an extra occurrence without advancing k
        String execId = dispatchJob(record.getDefinition(), now);

        responseObserver.onNext(ExecId.newBuilder().setId(execId).build());
        responseObserver.onCompleted();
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
        for (Execution exec : executions.values()) {
            if (targetTaskId.isEmpty() || exec.getTaskId().equals(targetTaskId)) {
                responseObserver.onNext(exec);
            }
        }
        responseObserver.onCompleted();
    }

    @Override
    public void watchExecutions(Empty request, StreamObserver<Execution> responseObserver) {
        if (responseObserver instanceof ServerCallStreamObserver<Execution> serverObserver) {
            serverObserver.setOnCancelHandler(() -> {
                watchers.remove(responseObserver);
                System.out.println("[Scheduler] Watcher disconnected.");
            });
        }
        watchers.add(responseObserver);
        System.out.println("[Scheduler] New watcher subscribed (total=" + watchers.size() + ")");
    }

    public void shutdown() {
        ticker.shutdownNow();
    }
}