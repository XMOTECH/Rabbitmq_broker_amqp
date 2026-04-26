package com.example.tutorial.exchange;

import com.rabbitmq.client.*;
import java.util.HashMap;
import java.util.Map;

public class HeadersConsumer {
    private static final String EXCHANGE_NAME = "header_logs";

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");
        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        channel.exchangeDeclare(EXCHANGE_NAME, "headers");
        String queueName = channel.queueDeclare().getQueue();

        // 3. Configuration du binding avec headers
        Map<String, Object> bindHeaders = new HashMap<>();
        bindHeaders.put("x-match", "all"); // "all" = tous les headers doivent matcher
        bindHeaders.put("format", "pdf");
        bindHeaders.put("type", "report");

        // On passe la Map de headers au moment du bind
        channel.queueBind(queueName, EXCHANGE_NAME, "", bindHeaders);

        System.out.println(" [*] En attente de messages avec x-match:all (format:pdf, type:report)");

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            String message = new String(delivery.getBody(), "UTF-8");
            System.out.println(" [x] Reçu : " + message);
            System.out.println("     Headers : " + delivery.getProperties().getHeaders());
        };
        channel.basicConsume(queueName, true, deliverCallback, consumerTag -> { });
    }
}
