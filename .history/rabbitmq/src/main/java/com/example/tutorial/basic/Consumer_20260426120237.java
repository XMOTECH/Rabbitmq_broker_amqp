package com.example.tutorial.basic;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;

public class Consumer {
    private static final String QUEUE_NAME = "hello";

    public static void main(String[] args) throws Exception{
        // creer la factory
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        // Ouvrir connection + channel
        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        //  Declarer la queue (doit etre identique ou producer)
        channel.queueDeclare(QUEUE_NAME, false, false, false, null);
        System.out.println(" [*] En attente de messages. Pour sortir, appuyez sur CTRL+C");

        // Créer le DeliverCallback (lambda)
        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            String message = new String(delivery.getBody(), "UTF-8");
            System.out.println(" [x] Reçu : '" + message + "'");
        };

        // Consommer le message
        channel.basicConsume(QUEUE_NAME, true, deliverCallback, consumerTag -> { });
    }
}