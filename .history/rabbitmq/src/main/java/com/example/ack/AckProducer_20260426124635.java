package com.example.tutorial.ack;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.MessageProperties;

public class AckProducer {
    private final static String QUEUE_NAME = "task_queue";

    public static void main(String[] args) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {

            //  Déclarer la queue comme DURABLE (2ème paramètre à true)
            boolean durable = true;
            channel.queueDeclare(QUEUE_NAME, durable, false, false, null);

            // Envoi de 5 messages dans une boucle
            for (int i = 1; i <= 5; i++) {
                String message = "Tâche numéro " + i;

                //  Publier avec PERSISTENCE
                channel.basicPublish("", QUEUE_NAME, 
                        MessageProperties.PERSISTENT_TEXT_PLAIN, 
                        message.getBytes("UTF-8"));

                System.out.println(" [x] Envoyé : '" + message + "'");
            }
        }
    }
}
