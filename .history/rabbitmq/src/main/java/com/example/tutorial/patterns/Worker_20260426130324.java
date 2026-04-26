package com.example.tutorial.patterns;

import com.rabbitmq.client.*;

public class Worker {
    private final static String QUEUE_NAME = "task_queue";

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");
        
        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        // 2. Queue durable identique au AckProducer
        channel.queueDeclare(QUEUE_NAME, true, false, false, null);

        // 3. basicQos(1) : Ne donne pas de nouveau message tant que l'actuel n'est pas ack
        channel.basicQos(1);

        System.out.println(" [*] Worker prêt. En attente de messages...");

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            String message = new String(delivery.getBody(), "UTF-8");
            System.out.println(" [x] Début du traitement : " + message);

            try {
                // 5. Simulation d'un travail de durée variable
                // On essaie d'extraire un chiffre du message pour le délai, sinon 1s par défaut
                long duration = extractNumber(message) * 500L;
                if (duration == 0) duration = 1000L;
                
                Thread.sleep(duration);
                
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                System.out.println(" [x] Terminé (après " + (extractNumber(message) * 500L) + "ms)");
                // Ack manuel
                channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
            }
        };

        // 4. autoAck = false
        channel.basicConsume(QUEUE_NAME, false, deliverCallback, consumerTag -> { });
    }

    private static int extractNumber(String message) {
        try {
            return Integer.parseInt(message.replaceAll("[^0-9]", ""));
        } catch (Exception e) {
            return 1;
        }
    }
}
