package isel.cd.tp2.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.*;
import isel.cd.tp2.common.JobMessage;
import isel.cd.tp2.common.RabbitTopology;
import isel.cd.tp2.common.ResultMessage;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public class WorkerMain {

    private static final String TASKS_IMAGE = "tp2-tasks:1.0";
    private static final Path CONTAINER_DATA_DIR = Path.of("/data");
    private static final int MAX_ERROR_CHARS = 8_000;

    public static void main(String[] args) throws Exception {
        String defaultName = "worker-" + UUID.randomUUID().toString().substring(0, 4);
        String workerName = args.length > 0
                ? args[0]
                : System.getenv().getOrDefault("WORKER_NAME", defaultName);

        // These options are for the demo only; the actual task state comes from Docker's exit code.
        String taskDuration = args.length > 1
                ? args[1]
                : System.getenv().getOrDefault("TASK_DURATION", "0");
        boolean taskFail = args.length > 2
                ? Boolean.parseBoolean(args[2])
                : Boolean.parseBoolean(System.getenv().getOrDefault("TASK_FAIL", "false"));
        double durationSeconds = Double.parseDouble(taskDuration);
        if (!Double.isFinite(durationSeconds) || durationSeconds < 0) {
            throw new IllegalArgumentException("TASK_DURATION must be a finite number >= 0");
        }

        String dataDirSetting = System.getenv().getOrDefault("DATA_DIR", "/data");
        Path dataDir = Path.of(dataDirSetting).toAbsolutePath().normalize();
        if (!Files.isDirectory(dataDir)) {
            throw new IllegalArgumentException("DATA_DIR is not a directory: " + dataDir);
        }

        String rabbitUri = System.getenv().getOrDefault(
                "RABBITMQ_URI", "amqp://guest:guest@localhost:5672");

        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(rabbitUri);

        Connection connection = factory.newConnection("worker-" + workerName);
        Channel channel = connection.createChannel();

        RabbitTopology.declareAll(channel);

        // At most one unacknowledged job across the worker's task queues.
        channel.basicQos(1,true);

        ObjectMapper mapper = new ObjectMapper();

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            long deliveryTag = delivery.getEnvelope().getDeliveryTag();
            boolean isRedeliver = delivery.getEnvelope().isRedeliver();

            System.out.printf("[%s] Received job (redeliver=%b)%n", workerName, isRedeliver);

            final JobMessage job;
            try {
                job = mapper.readValue(delivery.getBody(), JobMessage.class);
            } catch (Exception e) {
                // Without a usable exec_id there is no valid result message to publish.
                System.err.printf("[%s] Invalid job message: %s%n", workerName, e.getMessage());
                channel.basicNack(deliveryTag, false, true);
                return;
            }

            System.out.printf("[%s] Processing exec_id=%s task=%s type=%s input=%s%n",
                    workerName, job.execId(), job.taskId(), job.type(), job.inputDir());

            ResultMessage result;
            try {
                result = executeJob(job, workerName, dataDir, durationSeconds, taskFail);
            } catch (InterruptedException e) {
                // Do not publish or ack an interrupted attempt. Closing the worker connection
                // returns this unacknowledged job to RabbitMQ for another worker to retry.
                Thread.currentThread().interrupt();
                System.err.printf("[%s] Interrupted while running exec_id=%s; leaving job unacked.%n",
                        workerName, job.execId());
                return;
            } catch (Exception e) {
                // A task/runner failure is terminal for this attempt: report FAILED rather than
                // requeueing forever. Only a failure to publish the result must keep the job unacked.
                String error = usefulMessage(e);
                System.err.printf("[%s] Job %s failed: %s%n", workerName, job.execId(), error);
                result = failedResult(job, workerName, error);
            }

            try {
                byte[] resultPayload = mapper.writeValueAsBytes(result);

                // Publish status before acking the job, as required by the assignment.
                channel.basicPublish(
                        RabbitTopology.RESULTS_EXCHANGE,
                        "",
                        MessageProperties.PERSISTENT_TEXT_PLAIN,
                        resultPayload
                );
                channel.basicAck(deliveryTag, false);
                System.out.printf("[%s] Published %s for %s (result_path=%s)%n",
                        workerName, result.state(), job.execId(), result.resultPath());
            } catch (Exception e) {
                System.err.printf("[%s] Could not publish result for %s; leaving job unacked: %s%n",
                        workerName, job.execId(), e.getMessage());
                // If publish/ack failed, let the broker redeliver when the channel closes.
                try {
                    channel.basicNack(deliveryTag, false, true);
                } catch (Exception nackError) {
                    System.err.printf("[%s] Could not nack %s: %s%n",
                            workerName, job.execId(), nackError.getMessage());
                }
            }
        };

        for (String type : RabbitTopology.TASK_TYPES) {
            String queueName = RabbitTopology.queueForType(type);
            channel.basicConsume(queueName, false, deliverCallback, consumerTag -> {});
        }

        System.out.printf("[%s] Ready on queues %s (DATA_DIR=%s, TASK_DURATION=%ss, TASK_FAIL=%b)%n",
                workerName, RabbitTopology.TASK_TYPES, dataDir, taskDuration, taskFail);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.printf("[%s] Shutting down...%n", workerName);
            try {
                channel.close();
                connection.close();
            } catch (Exception ignored) {}
        }));

        Thread.currentThread().join();
    }

    private static ResultMessage executeJob(
            JobMessage job,
            String workerName,
            Path dataDir,
            double durationSeconds,
            boolean taskFail
    ) throws IOException, InterruptedException {
        if (job.taskId() == null || !job.taskId().matches("[A-Za-z0-9][A-Za-z0-9_.-]*")) {
            throw new IllegalArgumentException("Invalid task_id: " + job.taskId());
        }
        if (job.execId() == null || !job.execId().matches("[A-Za-z0-9][A-Za-z0-9_.-]*")) {
            throw new IllegalArgumentException("Invalid exec_id: " + job.execId());
        }
        if (!RabbitTopology.TASK_TYPES.contains(job.type())) {
            throw new IllegalArgumentException("Unsupported task type: " + job.type());
        }
        if (job.scheduledTime() < 0) {
            throw new IllegalArgumentException("Invalid scheduled_time: " + job.scheduledTime());
        }

        String relativeInput = inputRelativeToData(job.inputDir(), dataDir);
        String relativeOutput = "results/" + job.taskId() + "/" + job.scheduledTime();

        Path hostOutput = dataDir.resolve(relativeOutput).normalize();
        if (!hostOutput.startsWith(dataDir)) {
            throw new IllegalArgumentException("Result directory escapes DATA_DIR");
        }
        Files.createDirectories(hostOutput);

        String containerName = "job-" + job.execId();
        removePreviousContainer(containerName);

        List<String> command = new ArrayList<>(List.of(
                "docker", "run", "--rm",
                "--name", containerName,
                "-v", dataDir + ":/data",
                TASKS_IMAGE,
                job.type(),
                "--input", relativeInput,
                "--output", relativeOutput
        ));
        if (durationSeconds > 0) {
            command.add("--duration");
            command.add(Double.toString(durationSeconds));
        }
        if (taskFail) {
            command.add("--fail");
        }

        System.out.printf("[%s] Running: %s%n", workerName, String.join(" ", command));
        CommandResult execution = runCommand(command);
        String output = execution.output().trim();

        if (execution.exitCode() == 0) {
            String resultPath = "/data/" + relativeOutput;
            return new ResultMessage(
                    job.execId(), job.taskId(), "DONE", workerName, resultPath, "");
        }

        String error = "docker run exited with code " + execution.exitCode();
        if (!output.isBlank()) {
            error += ": " + limit(output, MAX_ERROR_CHARS);
        }
        return failedResult(job, workerName, error);
    }

    private static String inputRelativeToData(String inputDir, Path dataDir) {
        if (inputDir == null || inputDir.isBlank()) {
            throw new IllegalArgumentException("input_dir must not be empty");
        }

        Path inputPath = Path.of(inputDir).normalize();
        Path relative;
        if (!inputPath.isAbsolute()) {
            relative = inputPath;
        } else if (inputPath.startsWith(CONTAINER_DATA_DIR)) {
            relative = CONTAINER_DATA_DIR.relativize(inputPath);
        } else if (inputPath.startsWith(dataDir)) {
            relative = dataDir.relativize(inputPath);
        } else {
            throw new IllegalArgumentException(
                    "Absolute input_dir must be under /data or DATA_DIR: " + inputDir);
        }

        relative = relative.normalize();
        if (relative.toString().isBlank() || relative.isAbsolute()
                || relative.startsWith("..")) {
            throw new IllegalArgumentException("input_dir must stay under /data: " + inputDir);
        }

        Path hostInput = dataDir.resolve(relative).normalize();
        if (!hostInput.startsWith(dataDir)) {
            throw new IllegalArgumentException("input_dir escapes DATA_DIR: " + inputDir);
        }
        return relative.toString().replace('\\', '/');
    }

    private static void removePreviousContainer(String containerName)
            throws IOException, InterruptedException {
        CommandResult inspect = runCommand(List.of("docker", "container", "inspect", containerName));
        if (inspect.exitCode() == 0) {
            CommandResult remove = runCommand(List.of("docker", "rm", "-f", containerName));
            if (remove.exitCode() != 0) {
                throw new IOException("Could not remove previous container " + containerName
                        + ": " + remove.output().trim());
            }
        }
        // A non-zero inspect result normally means that this is the first attempt and no
        // container exists. docker run below will report a real Docker daemon error if needed.
    }

    private static CommandResult runCommand(List<String> command)
            throws IOException, InterruptedException {
        Process process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int exitCode = process.waitFor();
        return new CommandResult(exitCode, output);
    }

    private static ResultMessage failedResult(JobMessage job, String workerName, String error) {
        return new ResultMessage(job.execId(), job.taskId(), "FAILED", workerName, "", error);
    }

    private static String usefulMessage(Exception e) {
        String message = e.getMessage();
        return limit(message == null || message.isBlank() ? e.toString() : message, MAX_ERROR_CHARS);
    }

    private static String limit(String value, int maxChars) {
        if (value.length() <= maxChars) {
            return value;
        }
        return value.substring(0, maxChars) + " ... (truncated)";
    }

    private record CommandResult(int exitCode, String output) {}
}
