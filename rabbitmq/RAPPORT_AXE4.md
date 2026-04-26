# Rapport Axe 4 - Acknowledgements et Persistance

## Objectif

Garantir la fiabilite de la communication : les messages ne doivent pas etre perdus en cas de crash du consumer ou de redemarrage du broker RabbitMQ.

---

## Rappel du probleme (Axes 2 et 3)

Dans les axes precedents, deux faiblesses existaient :

| Probleme | Consequence |
|---|---|
| `autoAck = true` | Le message est supprime de la queue des qu'il est envoye au consumer, meme si le consumer plante avant de le traiter |
| Queue non durable + message non persistant | Tout est perdu si RabbitMQ redemarre |

---

## Les 3 mecanismes implementes

### 1. Queue durable

```java
boolean durable = true;
channel.queueDeclare("task_queue", durable, false, false, null);
```

La queue survit au redemarrage de RabbitMQ. Sans ca, il faudrait la recreer a chaque demarrage du broker.

### 2. Messages persistants

```java
channel.basicPublish("", QUEUE_NAME,
        MessageProperties.PERSISTENT_TEXT_PLAIN,
        message.getBytes("UTF-8"));
```

`PERSISTENT_TEXT_PLAIN` demande a RabbitMQ d'ecrire le message sur disque. Combine avec une queue durable, le message survit a un redemarrage.

> **Note** : la persistance n'est pas une garantie absolue. Il y a une courte fenetre entre la reception du message et l'ecriture sur disque. Pour une garantie totale, il faudrait utiliser les **publisher confirms** (hors scope de ce projet).

### 3. Acknowledgement manuel

```java
// A la reception : autoAck = false
channel.basicConsume(QUEUE_NAME, false, deliverCallback, consumerTag -> { });

// Apres traitement reussi : ack explicite
channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
```

Le consumer confirme **apres** avoir traite le message. Si le consumer plante avant l'ack, RabbitMQ remet le message dans la queue pour un autre consumer.

Le `false` dans `basicAck` signifie : "je confirme uniquement ce message" (pas les precedents).

---

## Fair dispatch avec prefetch

```java
channel.basicQos(1);
```

Sans prefetch, RabbitMQ distribue les messages en round-robin, meme si un consumer est sature. Avec `basicQos(1)`, RabbitMQ ne donne un nouveau message que lorsque le precedent est acquitte. Cela permet un equilibrage de charge naturel.

---

## Fichiers implementes

| Fichier | Role |
|---|---|
| `AckProducer.java` | Publie 5 messages persistants sur une queue durable |
| `AckConsumer.java` | Recoit les messages un par un, simule un traitement (1s), puis ack manuellement |

### Package

```
src/main/java/com/example/tutorial/ack/
    AckProducer.java
    AckConsumer.java
```

---

## Concepts mis en pratique

| Concept | Detail |
|---|---|
| **Queue durable** | `queueDeclare("task_queue", true, false, false, null)` |
| **Message persistant** | `MessageProperties.PERSISTENT_TEXT_PLAIN` |
| **Ack manuel** | `autoAck = false` + `basicAck(deliveryTag, false)` |
| **Prefetch** | `basicQos(1)` pour le fair dispatch |
| **Simulation de travail** | `Thread.sleep(1000)` pour observer le comportement |

---

## Commandes de test

```bash
# Terminal 1 : consumer
mvn compile exec:java -Pack-consumer

# Terminal 2 : producer (envoie 5 messages)
mvn compile exec:java -Pack-producer
```

---

## Tests effectues

| Test | Resultat |
|---|---|
| Compilation (`mvn compile`) | OK |
| Producer envoie 5 messages | OK - 5 messages envoyes |
| Consumer recoit et traite les 5 messages | OK - 1 par seconde, ack apres chaque traitement |
| Verification queue durable sur interface web (localhost:15672) | Queue "task_queue" visible avec flag `D` (durable) |

---

## Schema recapitulatif

```
Producer                          Broker                         Consumer
   |                                |                               |
   |-- basicPublish (persistent) -->|                               |
   |                                |-- deliver (prefetch=1) ------>|
   |                                |                               |-- traitement (1s)
   |                                |<--------- basicAck -----------|
   |                                |                               |
   |                                |-- deliver (message suivant) ->|
   |                                |                               |-- traitement (1s)
   |                                |<--------- basicAck -----------|
```

---

## Limitations connues (normales a ce stade)

| Limitation | Impact | Axe concerne |
|---|---|---|
| Un seul consumer | Pas de parallelisme du traitement | **Axe 5** - Competing consumers |
| Communication one-way | Le producer ne recoit pas de reponse | **Axe 5** - Request/Reply |

---

## Transition vers l'Axe 5

L'axe 4 garantit la fiabilite : les messages ne sont jamais perdus. L'axe 5 introduit deux patterns avances :

1. **Competing Consumers** - Plusieurs consumers se partagent les messages d'une meme queue pour paralleliser le traitement
2. **Request/Reply (RPC)** - Le producer envoie une requete et attend une reponse du consumer via une queue de retour
