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

        long simulatedSleepMs = args.length > 1
                ? Long.parseLong(args[1])
                : Long.parseLong(System.getenv().getOrDefault("SIMULATED_SLEEP_MS", "1000"));

        String rabbitUri = System.getenv().getOrDefault("RABBITMQ_URI", "amqp://guest:guest@localhost:5672");

        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(rabbitUri);

        Connection connection = factory.newConnection("worker-" + workerName);
        Channel channel = connection.createChannel();

        RabbitTopology.declareAll(channel);

        // Fair dispatch: receive at most 1 unacknowledged message across all subscribed queues
        channel.basicQos(1);

        ObjectMapper mapper = new ObjectMapper();

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            long deliveryTag = delivery.getEnvelope().getDeliveryTag();
            boolean isRedeliver = delivery.getEnvelope().isRedeliver();

            try {
                JobMessage job = mapper.readValue(delivery.getBody(), JobMessage.class);

                System.out.printf("[%s] Received job %s (type=%s, input=%s, scheduledTime=%d, redeliver=%b) -> simulating %dms work...%n",
                        workerName, job.execId(), job.type(), job.inputDir(),
                        job.scheduledTime(), isRedeliver, simulatedSleepMs);

                // Phase 1: simulate task execution
                if (simulatedSleepMs > 0) {
                    Thread.sleep(simulatedSleepMs);
                }

                ResultMessage result = new ResultMessage(
                        job.execId(),
                        job.taskId(),
                        "DONE",
                        workerName,
                        "", // result_path populated starting in Phase 2
                        ""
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
                System.out.printf("[%s] Completed and acked job %s%n", workerName, job.execId());

            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                System.err.printf("[%s] Interrupted during job execution.%n", workerName);
            } catch (Exception e) {
                System.err.printf("[%s] Error processing job: %s%n", workerName, e.getMessage());
                // Nack with requeue=true on unexpected deserialization/broker error
                channel.basicNack(deliveryTag, false, true);
            }
        };

        // Subscribe to all task type queues on the same channel
        for (String type : RabbitTopology.TASK_TYPES) {
            String queueName = RabbitTopology.queueForType(type);
            channel.basicConsume(queueName, false, deliverCallback, consumerTag -> {});
        }

        System.out.printf("[%s] Ready and listening on %s (simulatedSleep=%dms)%n",
                workerName, RabbitTopology.TASK_TYPES, simulatedSleepMs);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.printf("[%s] Shutting down...%n", workerName);
            try {
                channel.close();
                connection.close();
            } catch (Exception ignored) {}
        }));

        // Keep main thread alive while RabbitMQ consumer threads run
        Thread.currentThread().join();
    }
}