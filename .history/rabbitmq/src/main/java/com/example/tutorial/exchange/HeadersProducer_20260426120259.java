package com.example.tutorial.exchange;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import java.util.HashMap;
import java.util.Map;


public class HeadersProducer {
    private static final String EXCHANGE_NAME = "header_logs";

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()){


                // 1. Déclare l'exchange de type headers
                channel.exchangeDeclare(EXCHANGE_NAME, "headers");

                // 2. Configuration des headers
                Map<String, Object> headers = new HashMap<>();
                headers.put("format", "pdf");
                headers.put("type", "report");
             }
            AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                    .headers(headers)
                    .build();
            
            String message = "Contenu du rapport PDF";

            // La routing key est vide ""
            channel.basicPublish(EXCHANGE_NAME, "", props, message.getBytes("UTF-8"));
            
            System.out.println(" [x] Envoyé message avec headers: " + headers);

    }
}
