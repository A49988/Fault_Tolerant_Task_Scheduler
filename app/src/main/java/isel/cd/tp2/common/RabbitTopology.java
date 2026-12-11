package isel.cd.tp2.common;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;

import java.io.IOException;
import java.util.List;

public final class RabbitTopology {

    public static final String JOBS_EXCHANGE = "jobs";
    public static final String RESULTS_EXCHANGE = "results";
    public static final String RESULTS_QUEUE = "results";

    public static final List<String> TASK_TYPES = List.of("report", "archive", "checksum");

    private RabbitTopology() {}

    public static String queueForType(String taskType) {
        return "jobs." + taskType;
    }

    public static void declareAll(Channel channel) throws IOException {
        // 1. Direct exchange for dispatching jobs by task type
        channel.exchangeDeclare(JOBS_EXCHANGE, BuiltinExchangeType.DIRECT, true);

        // 2. Durable work queues bound with routingKey == taskType
        for (String type : TASK_TYPES) {
            String queueName = queueForType(type);
            channel.queueDeclare(queueName, true, false, false, null);
            channel.queueBind(queueName, JOBS_EXCHANGE, type);
        }

        // 3. Fanout exchange and durable queue for execution results
        channel.exchangeDeclare(RESULTS_EXCHANGE, BuiltinExchangeType.FANOUT, true);
        channel.queueDeclare(RESULTS_QUEUE, true, false, false, null);
        channel.queueBind(RESULTS_QUEUE, RESULTS_EXCHANGE, "");
    }
}