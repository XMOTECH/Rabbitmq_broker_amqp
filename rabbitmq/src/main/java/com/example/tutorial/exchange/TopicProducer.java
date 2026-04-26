package com.example.tutorial.exchange;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

public class TopicProducer {
    private static final String EXCHANGE_NAME = "topic_logs";

    public static void main(String[] args) throws Exception{
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()){


                channel.exchangeDeclare(EXCHANGE_NAME, "topic");

                // On envoie deux messages différents pour le test
                String[] routingKeys = {"order.europe.created", "order.asia.created"};


                for (String key : routingKeys) {
                    String message = "Notification pour " + key;
                    channel.basicPublish(EXCHANGE_NAME, key, null, message.getBytes("UTF-8"));
                    System.out.println(" [x] Envoyé '" + key + "':'" + message + "'");
                }
             }
    }
}
