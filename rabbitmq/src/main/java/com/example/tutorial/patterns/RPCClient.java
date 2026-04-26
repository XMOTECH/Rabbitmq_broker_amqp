package com.example.tutorial.patterns;

import com.rabbitmq.client.*;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

public class RPCClient {
    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {

            String requestMessage = "10"; // On veut fib(10)
            String correlationId = UUID.randomUUID().toString();
            String replyQueueName = channel.queueDeclare().getQueue();

            AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                    .correlationId(correlationId)
                    .replyTo(replyQueueName)
                    .build();

            System.out.println(" [x] Requête : fib(" + requestMessage + ")");
            channel.basicPublish("", "rpc_queue", props, requestMessage.getBytes("UTF-8"));

            // Utilisation d'un CompletableFuture pour attendre la réponse
            final CompletableFuture<String> response = new CompletableFuture<>();

            String ctag = channel.basicConsume(replyQueueName, true, (consumerTag, delivery) -> {
                if (delivery.getProperties().getCorrelationId().equals(correlationId)) {
                    response.complete(new String(delivery.getBody(), "UTF-8"));
                }
            }, consumerTag -> { });

            String result = response.get(); // Bloque jusqu'à la réponse
            System.out.println(" [.] Réponse reçue : " + result);
            channel.basicCancel(ctag);
        }
    }
}
