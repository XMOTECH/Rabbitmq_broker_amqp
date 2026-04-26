package com.example.tutorial.exchange;

import com.rabbitmq.client.Channel;  // le canal sur lequel tu déclares les queues et publies
import com.rabbitmq.client.Connection; // la connexion TCP vers RabbitMQ
import com.rabbitmq.client.ConnectionFactory; //  pour configurer la connexion

public class DirectProducer {
    private static final String EXCHANGE_NAME = "direct_logs";

    public static void main(String[] args) throws Exception{
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {

                //  Déclare l'exchange de type "direct"
                channel.exchangeDeclare(EXCHANGE_NAME,"direct");

                //  Demande de sévérité à l'utilisateur
                Scanner scanner = new Scanner(System.in);
                System.out.println("Entrez le niveau de sévérité (info, warning, error) :");
                String severity = scanner.nextLine();

                String message = "Message de log de type [" + severity + "]";

                // Publie avec la sévérité comme routing key
                channel.basicPublish(EXCHANGE_NAME, severity, null, message.getBytes("UTF-8"));

                // 5. Confirmation
                System.out.println(" [x] Envoyé '" + severity + "':'" + message + "'");
             }
    }
}
