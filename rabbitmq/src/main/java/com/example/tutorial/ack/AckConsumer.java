package com.example.tutorial.ack;

import com.rabbitmq.client.*;

public class AckConsumer {
    private final static String QUEUE_NAME = "task_queue";

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");
        
        // 1. Connexion + channel (pas de try-with-resources pour rester en vie)
        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        // 2. Déclarer la même queue durable
        channel.queueDeclare(QUEUE_NAME, true, false, false, null);
        System.out.println(" [*] En attente de tâches. Pour sortir, appuyez sur CTRL+C");

        // 3. Fair dispatch (Prefetch à 1)
        // Ne donne pas de nouveau message au worker tant qu'il n'a pas fini le précédent
        channel.basicQos(1);

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            String message = new String(delivery.getBody(), "UTF-8");
            System.out.println(" [x] Reçu : '" + message + "'");

            try {
                // 5. Simuler un travail (1 seconde)
                Thread.sleep(1000);
                
                System.out.println(" [x] Fait !");
                
                // Envoyer l'ack manuellement après le succès
                channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };

        // 4. Auto-ack mis à FALSE
        boolean autoAck = false;
        channel.basicConsume(QUEUE_NAME, autoAck, deliverCallback, consumerTag -> { });
    }
}
