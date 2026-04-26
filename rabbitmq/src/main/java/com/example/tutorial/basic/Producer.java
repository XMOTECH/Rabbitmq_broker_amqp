package com.example.tutorial.basic;


import com.rabbitmq.client.Channel;  // le canal sur lequel tu déclares les queues et publies
import com.rabbitmq.client.Connection; // la connexion TCP vers RabbitMQ
import com.rabbitmq.client.ConnectionFactory; //  pour configurer la connexion

public class Producer {
    private static final String QUEUE_NAME = "hello";

    public static void main(String[] args) throws Exception{
        // Creer la factory 
        ConnectionFactory   factory = new ConnectionFactory();
        factory.setHost("localhost");

        //  Connection  et channel
        try(Connection connection = factory.newConnection();
            Channel channel = connection.createChannel()
        ){
            // Declarer une queue
            channel.queueDeclare(QUEUE_NAME, false, false, false, null);

            // Publier
            String message = "Dites Bonjour Rabbitmq";
            channel.basicPublish("", QUEUE_NAME,null, message.getBytes());

            System.out.println(" [x] Envoyé : " + message);
        }

    }
}
