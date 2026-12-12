package isel.cd.tp2.client;

import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import isel.cd.tp2.grpc.*;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Iterator;
import java.util.Scanner;
import java.util.concurrent.TimeUnit;

public class ClientMain {

    private static final DateTimeFormatter TIME_FMT =
            DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());

    public static void main(String[] args) throws InterruptedException {
        String target = args.length > 0
                ? args[0]
                : System.getenv().getOrDefault("SCHEDULER_ADDR", "localhost:50051");

        ManagedChannel channel = ManagedChannelBuilder.forTarget(target)
                .usePlaintext()
                .build();

        SchedulerGrpc.SchedulerBlockingStub blockingStub = SchedulerGrpc.newBlockingStub(channel);
        SchedulerGrpc.SchedulerStub asyncStub = SchedulerGrpc.newStub(channel);

        System.out.println("Connected to Scheduler at " + target);
        printHelp();

        Scanner scanner = new Scanner(System.in);
        Context.CancellableContext watchContext = null;

        while (true) {
            System.out.print("> ");
            if (!scanner.hasNextLine()) break;
            String line = scanner.nextLine().trim();
            if (line.isEmpty()) continue;

            String[] parts = line.split("\\s+");
            String cmd = parts[0].toLowerCase();

            try {
                switch (cmd) {
                    case "help" -> printHelp();

                    case "register" -> {
                        if (parts.length < 4) {
                            System.out.println("Usage: register <type> <interval_seconds> <input_dir>");
                            System.out.println("Example: register report 10 input/sales");
                            break;
                        }
                        String type = parts[1];
                        int interval = Integer.parseInt(parts[2]);
                        String inputDir = parts[3];

                        TaskId id = blockingStub.registerTask(TaskDef.newBuilder()
                                .setType(type)
                                .setIntervalSeconds(interval)
                                .setInputDir(inputDir)
                                .build());
                        System.out.println("Registered task -> id: " + id.getId());
                    }

                    case "trigger" -> {
                        if (parts.length < 2) {
                            System.out.println("Usage: trigger <taskId> (e.g., trigger s1-1)");
                            break;
                        }
                        ExecId execId = blockingStub.triggerNow(TaskId.newBuilder()
                                .setId(parts[1])
                                .build());
                        System.out.println("Triggered -> exec_id: " + execId.getId());
                    }

                    case "tasks" -> {
                        Iterator<TaskDef> tasks = blockingStub.listTasks(Empty.getDefaultInstance());
                        System.out.println("--- Registered Tasks ---");
                        while (tasks.hasNext()) {
                            TaskDef t = tasks.next();
                            System.out.printf("  id=%s | type=%s | interval=%ds | input=%s%n",
                                    t.getId(), t.getType(), t.getIntervalSeconds(), t.getInputDir());
                        }
                    }

                    case "history" -> {
                        String taskId = parts.length > 1 ? parts[1] : "";
                        Iterator<Execution> execs = blockingStub.listExecutions(
                                TaskId.newBuilder().setId(taskId).build());
                        System.out.println("--- Executions" + (taskId.isEmpty() ? "" : " for " + taskId) + " ---");
                        while (execs.hasNext()) {
                            printExecution("HISTORY", execs.next());
                        }
                    }

                    case "watch" -> {
                        if (watchContext != null && !watchContext.isCancelled()) {
                            System.out.println("Already watching executions.");
                            break;
                        }
                        watchContext = Context.current().withCancellation();
                        watchContext.run(() -> asyncStub.watchExecutions(
                                Empty.getDefaultInstance(),
                                new StreamObserver<>() {
                                    @Override
                                    public void onNext(Execution exec) {
                                        printExecution("WATCH", exec);
                                    }

                                    @Override
                                    public void onError(Throwable t) {
                                        if (!Context.current().isCancelled()) {
                                            System.err.println("\n[WATCH error] " + t.getMessage());
                                        }
                                    }

                                    @Override
                                    public void onCompleted() {
                                        System.out.println("\n[WATCH stream closed by server]");
                                    }
                                }));
                        System.out.println("Subscribed to WatchExecutions (type 'unwatch' to stop)...");
                    }

                    case "unwatch" -> {
                        if (watchContext != null) {
                            watchContext.cancel(null);
                            watchContext = null;
                            System.out.println("Stopped watching executions.");
                        }
                    }

                    case "exit", "quit" -> {
                        if (watchContext != null) watchContext.cancel(null);
                        channel.shutdown().awaitTermination(3, TimeUnit.SECONDS);
                        return;
                    }

                    default -> System.out.println("Unknown command. Type 'help' for commands.");
                }
            } catch (StatusRuntimeException e) {
                System.err.println("gRPC Error [" + e.getStatus().getCode() + "]: " + e.getStatus().getDescription());
            } catch (NumberFormatException e) {
                System.err.println("Invalid number format.");
            }
        }
    }

    private static void printExecution(String prefix, Execution e) {
        String formattedTime = TIME_FMT.format(Instant.ofEpochSecond(e.getScheduledTime()));
        System.out.printf("[%s] exec_id=%s | task=%s | scheduled=%s (%d) | state=%s%s%s%n",
                prefix,
                e.getExecId(),
                e.getTaskId(),
                formattedTime,
                e.getScheduledTime(),
                e.getState(),
                e.getResultPath().isEmpty() ? "" : " | result=" + e.getResultPath(),
                e.getError().isEmpty() ? "" : " | error=" + e.getError());
    }

    private static void printHelp() {
        System.out.println("""
                Commands:
                  register <type> <interval_seconds> <input_dir>   e.g., register report 10 input/sales
                  trigger <taskId>                                 e.g., trigger s1-1
                  tasks                                            List all registered tasks
                  history [taskId]                                 List execution history (all or filtered by taskId)
                  watch                                            Stream live execution state changes
                  unwatch                                          Stop live stream
                  exit                                             Quit client
                """);
    }
}