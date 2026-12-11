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

import java.io.IOException;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class SchedulerServiceImpl extends SchedulerGrpc.SchedulerImplBase {

    private static final DateTimeFormatter HMS = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final String replicaName;
    private final Channel publishChannel;
    private final Channel consumeChannel;
    private final ObjectMapper mapper = new ObjectMapper();

    private final AtomicInteger nextTaskId = new AtomicInteger(1);
    private final Map<String, TaskRecord> tasks = new ConcurrentHashMap<>();
    private final Map<String, Execution> executions = Collections.synchronizedMap(new LinkedHashMap<>());
    private final Set<StreamObserver<Execution>> watchers = ConcurrentHashMap.newKeySet();

    // Single thread: ticks and TriggerNow do not run in parallel (matching SchedulerMock)
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "scheduler-timer");
        t.setDaemon(true);
        return t;
    });

    public SchedulerServiceImpl(String replicaName, Channel publishChannel, Channel consumeChannel) throws IOException {
        this.replicaName = replicaName;
        this.publishChannel = publishChannel;
        this.consumeChannel = consumeChannel;

        startResultsConsumer();
        timer.scheduleAtFixedRate(this::tick, 0, 1, TimeUnit.SECONDS);
    }

    /** Periodic dispatch loop matching SchedulerMock.tick() and Section 2.2 */
    private void tick() {
        try {
            long now = now();
            for (TaskRecord record : tasks.values()) {
                TaskDef def = record.getDefinition();
                long interval = def.getIntervalSeconds();
                long st;
                while ((st = record.getT0() + record.getK() * interval) <= now) {
                    dispatchJob(def, st, now);
                    record.incrementK();
                }
            }
        } catch (Exception e) {
            // Uncaught exceptions in ScheduledExecutorService cancel subsequent ticks
            e.printStackTrace();
        }
    }

    private String dispatchJob(TaskDef def, long scheduledTime, long now) {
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

            System.out.printf("%s  publish jobs.%-8s execId=%-18s scheduled=%s  atraso=%ds  input=%s%n",
                    fmt(now), def.getType(), execId, fmt(scheduledTime), now - scheduledTime, def.getInputDir());

        } catch (IOException e) {
            System.err.printf("%s  ERROR publishing %s: %s%n", fmt(now), execId, e.getMessage());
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

        // Idempotent handling: ignore duplicate terminal updates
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
        System.out.printf("%s  result  %-18s state=%-10s worker=%s%n",
                fmt(now()), updated.getExecId(), updated.getState(), result.worker());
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
        if (request.getInputDir().isBlank()) {
            responseObserver.onError(Status.INVALID_ARGUMENT
                    .withDescription("input_dir must not be empty")
                    .asRuntimeException());
            return;
        }

        String id = replicaName + "-" + nextTaskId.getAndIncrement();
        long t0 = now();

        TaskDef storedDef = request.toBuilder().setId(id).build();
        tasks.put(id, new TaskRecord(storedDef, t0));

        System.out.printf("%s  RegisterTask %s (%s, de %d em %d s, input=%s)%n",
                fmt(t0), id, storedDef.getType(), storedDef.getIntervalSeconds(),
                storedDef.getIntervalSeconds(), storedDef.getInputDir());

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

        // Submit on the timer thread so TriggerNow and tick() never run concurrently
        timer.submit(() -> {
            long now = now();
            System.out.printf("%s  TriggerNow %s%n", fmt(now), record.getDefinition().getId());
            String execId = dispatchJob(record.getDefinition(), now, now);
            responseObserver.onNext(ExecId.newBuilder().setId(execId).build());
            responseObserver.onCompleted();
        });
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
                System.out.println("[Scheduler] Watcher disconnected.");
            });
        }
        watchers.add(responseObserver);
        System.out.println("[Scheduler] Watcher subscribed (total=" + watchers.size() + ")");
    }

    public void shutdown() {
        timer.shutdownNow();
    }

    private static long now() {
        return Instant.now().getEpochSecond();
    }

    private static String fmt(long epochSeconds) {
        return LocalTime.ofInstant(Instant.ofEpochSecond(epochSeconds), ZoneId.systemDefault()).format(HMS);
    }
}