package com.example.tutorial.exchange;

import com.rabbitmq.client.*;

public class TopicConsumer {
    private static final String EXCHANGE_NAME = "topic_logs";

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");
        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel(); 

        channel.exchangeDeclare(EXCHANGE_NAME, "topic");
        String queueName = channel.queueDeclare().getQueue();

        // --- TEST À FAIRE ---
        // Change cette valeur et relance le programme dans différents terminaux :
        // 1. "order.europe.*" (Matche uniquement l'Europe)
        // 2. "order.#"        (Matche toute commande, n'importe où)
        String bindingKey = "order.europe.*"; 

        channel.queueBind(queueName, EXCHANGE_NAME, bindingKey);

        System.out.println(" [*] En attente de messages pour [" + bindingKey + "].");

         DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            String message = new String(delivery.getBody(), "UTF-8");
            System.out.println(" [x] Reçu '" + delivery.getEnvelope().getRoutingKey() + "':'" + message + "'");
        };

        channel.basicConsume(queueName, true, deliverCallback, consumerTag -> { });
    }
}
