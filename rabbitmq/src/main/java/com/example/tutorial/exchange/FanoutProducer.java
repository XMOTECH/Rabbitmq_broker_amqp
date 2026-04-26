package com.example.tutorial.exchange;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

public class FanoutProducer {

    private static final String EXCHANGE_NAME = "logs";

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()){


                //  Déclare l'exchange en mode fanout
                channel.exchangeDeclare(EXCHANGE_NAME, "fanout");

                String message = "Alerte générale : ceci est un message fanout !";

                //  Routing key vide "" car elle est ignorée en fanout
                channel.basicPublish(EXCHANGE_NAME, "", null, message.getBytes("UTF-8"));
                
                System.out.println(" [x] Envoyé : '" + message + "'");
             }
    }
}