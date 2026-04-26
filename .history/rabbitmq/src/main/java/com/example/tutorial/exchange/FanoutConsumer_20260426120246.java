package com.example.tutorial.exchange;

import com.rabbitmq.client.*;

public class FanoutConsumer {
    private static final String EXCHANGE_NAME = "logs";

    public static void main(String[] args) throws Exception{
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

         channel.exchangeDeclare(EXCHANGE_NAME, "fanout");

        //  Crée une queue temporaire (non-durable, exclusive, auto-delete)
        // Son nom est généré aléatoirement par RabbitMQ
        String queueName = channel.queueDeclare().getQueue();

        // 4. Lie la queue temporaire à l'exchange
        channel.queueBind(queueName, EXCHANGE_NAME, "");

         System.out.println(" [*] En attente de messages. Appuyez sur CTRL+C");

         DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            String message = new String(delivery.getBody(), "UTF-8");
            System.out.println(" [x] Reçu par ce Consumer : '" + message + "'");
        };

        channel.basicConsume(queueName, true, deliverCallback, consumerTag -> { });
    }
}
