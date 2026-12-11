package isel.cd.tp2.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.*;
import isel.cd.tp2.common.JobMessage;
import isel.cd.tp2.common.RabbitTopology;
import isel.cd.tp2.common.ResultMessage;

import java.util.UUID;

public class WorkerMain {

    public static void main(String[] args) throws Exception {
        String defaultName = "worker-" + UUID.randomUUID().toString().substring(0, 4);
        String workerName = args.length > 0
                ? args[0]
                : System.getenv().getOrDefault("WORKER_NAME", defaultName);

        // Duration in seconds (matches --duration N in tp2-tasks)
        int taskDurationSec = args.length > 1
                ? Integer.parseInt(args[1])
                : Integer.parseInt(System.getenv().getOrDefault("TASK_DURATION", "1"));

        // Optional simulated failure flag (matches --fail in tp2-tasks)
        boolean taskFail = args.length > 2
                ? Boolean.parseBoolean(args[2])
                : Boolean.parseBoolean(System.getenv().getOrDefault("TASK_FAIL", "false"));

        String rabbitUri = System.getenv().getOrDefault("RABBITMQ_URI", "amqp://guest:guest@localhost:5672");

        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(rabbitUri);

        Connection connection = factory.newConnection("worker-" + workerName);
        Channel channel = connection.createChannel();

        RabbitTopology.declareAll(channel);

        // Fair dispatch: receive at most 1 unacknowledged job across all task queues
        channel.basicQos(1);

        ObjectMapper mapper = new ObjectMapper();

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            long deliveryTag = delivery.getEnvelope().getDeliveryTag();
            boolean isRedeliver = delivery.getEnvelope().isRedeliver();

            try {
                JobMessage job = mapper.readValue(delivery.getBody(), JobMessage.class);

                // Normalize relative path if someone passed /data/...
                String relativeInput = job.inputDir().startsWith("/data/")
                        ? job.inputDir().substring("/data/".length())
                        : job.inputDir();
                String relativeOutput = "results/" + job.taskId() + "/" + job.scheduledTime();

                String simulatedCmd = String.format(
                        "docker run --rm --name job-%s -v /data:/data tp2-tasks:1.0 %s --input %s --output %s%s%s",
                        job.execId(),
                        job.type(),
                        relativeInput,
                        relativeOutput,
                        taskDurationSec > 0 ? " --duration " + taskDurationSec : "",
                        taskFail ? " --fail" : ""
                );

                System.out.printf("[%s] Received job %s (redeliver=%b)%n", workerName, job.execId(), isRedeliver);
                System.out.printf("[%s] [Phase 1 Mock] Would run: %s%n", workerName, simulatedCmd);

                if (taskDurationSec > 0) {
                    Thread.sleep(taskDurationSec * 1000L);
                }

                String state = taskFail ? "FAILED" : "DONE";
                String error = taskFail ? "ERRO: falha simulada (--fail)" : "";

                ResultMessage result = new ResultMessage(
                        job.execId(),
                        job.taskId(),
                        state,
                        workerName,
                        "", // Section 3.4: result_path stays empty in Phase 1
                        error
                );

                byte[] resultPayload = mapper.writeValueAsBytes(result);

                // Publish result BEFORE acknowledging the job
                channel.basicPublish(
                        RabbitTopology.RESULTS_EXCHANGE,
                        "",
                        MessageProperties.PERSISTENT_TEXT_PLAIN,
                        resultPayload
                );

                channel.basicAck(deliveryTag, false);
                System.out.printf("[%s] Published %s and acked job %s%n", workerName, state, job.execId());

            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                System.err.printf("[%s] Interrupted during job execution.%n", workerName);
            } catch (Exception e) {
                System.err.printf("[%s] Error processing job: %s%n", workerName, e.getMessage());
                channel.basicNack(deliveryTag, false, true);
            }
        };

        for (String type : RabbitTopology.TASK_TYPES) {
            String queueName = RabbitTopology.queueForType(type);
            channel.basicConsume(queueName, false, deliverCallback, consumerTag -> {});
        }

        System.out.printf("[%s] Ready on queues %s (TASK_DURATION=%ds, TASK_FAIL=%b)%n",
                workerName, RabbitTopology.TASK_TYPES, taskDurationSec, taskFail);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.printf("[%s] Shutting down...%n", workerName);
            try {
                channel.close();
                connection.close();
            } catch (Exception ignored) {}
        }));

        Thread.currentThread().join();
    }
}