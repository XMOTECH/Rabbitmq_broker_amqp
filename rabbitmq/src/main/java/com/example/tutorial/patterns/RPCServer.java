package com.example.tutorial.patterns;

import com.rabbitmq.client.*;

public class RPCServer {
    private static final String RPC_QUEUE_NAME = "rpc_queue";

    // Méthode Fibonacci
    private static int fib(int n) {
        if (n == 0) return 0;
        if (n == 1) return 1;
        return fib(n - 1) + fib(n - 2);
    }

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");
        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        channel.queueDeclare(RPC_QUEUE_NAME, false, false, false, null);
        channel.basicQos(1);

        System.out.println(" [x] Serveur RPC prêt. En attente de requêtes...");

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            // Configuration de la réponse avec le CorrelationId reçu
            AMQP.BasicProperties replyProps = new AMQP.BasicProperties.Builder()
                    .correlationId(delivery.getProperties().getCorrelationId())
                    .build();

            String response = "";
            try {
                String message = new String(delivery.getBody(), "UTF-8");
                int n = Integer.parseInt(message);
                System.out.println(" [.] Calcul de fib(" + message + ")");
                response += fib(n);
            } catch (RuntimeException e) {
                System.out.println(" [!] Erreur : " + e.toString());
            } finally {
                // Envoi de la réponse vers la queue spécifiée dans replyTo
                channel.basicPublish("", delivery.getProperties().getReplyTo(), replyProps, response.getBytes("UTF-8"));
                // Ack manuel
                channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
            }
        };

        channel.basicConsume(RPC_QUEUE_NAME, false, deliverCallback, (consumerTag) -> { });
    }
}
