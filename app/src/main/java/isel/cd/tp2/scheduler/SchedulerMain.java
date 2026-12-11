package isel.cd.tp2.scheduler;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import isel.cd.tp2.common.RabbitTopology;

public class SchedulerMain {

    public static void main(String[] args) throws Exception {
        String replicaName = args.length > 0
                ? args[0]
                : System.getenv().getOrDefault("REPLICA_NAME", "s1");
        int grpcPort = Integer.parseInt(System.getenv().getOrDefault("GRPC_PORT", "50051"));
        String rabbitUri = System.getenv().getOrDefault("RABBITMQ_URI", "amqp://guest:guest@localhost:5672");

        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(rabbitUri);

        Connection connection = factory.newConnection("scheduler-" + replicaName);
        Channel publishChannel = connection.createChannel();
        Channel consumeChannel = connection.createChannel();

        RabbitTopology.declareAll(publishChannel);

        SchedulerServiceImpl schedulerService =
                new SchedulerServiceImpl(replicaName, publishChannel, consumeChannel);

        Server grpcServer = ServerBuilder.forPort(grpcPort)
                .addService(schedulerService)
                .build()
                .start();

        System.out.printf("[Scheduler %s] Listening on gRPC port %d (RabbitMQ: %s)%n",
                replicaName, grpcPort, rabbitUri);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.printf("[Scheduler %s] Shutting down...%n", replicaName);
            schedulerService.shutdown();
            grpcServer.shutdown();
            try {
                publishChannel.close();
                consumeChannel.close();
                connection.close();
            } catch (Exception ignored) {}
        }));

        grpcServer.awaitTermination();
    }
}