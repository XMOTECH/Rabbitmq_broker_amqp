# Rapport Axe 1 - Protocole AMQP : Structure et Objectifs

## Objectif

Comprendre le protocole **AMQP (Advanced Message Queuing Protocol)** qui est le fondement de RabbitMQ. Cet axe pose les bases theoriques avant les implementations des axes suivants.

---

## Qu'est-ce qu'AMQP ?

AMQP est un **protocole standardise** (norme ISO/IEC 19464) pour la messagerie entre applications. Il definit :

- Le **format des messages** sur le reseau (format binaire, trame par trame)
- Les **entites** du broker (exchange, queue, binding)
- Les **commandes** entre client et broker (publish, consume, ack, etc.)
- Les **regles de fiabilite** (acknowledgements, persistance, transactions)

C'est un protocole **ouvert** : un client Java peut communiquer avec un broker Erlang (RabbitMQ) parce qu'ils parlent le meme langage reseau.

---

## Pourquoi AMQP ?

Avant AMQP, chaque systeme de messagerie (IBM MQ, ActiveMQ, MSMQ) avait son propre protocole proprietaire. AMQP regle ce probleme :

| Probleme | Solution AMQP |
|---|---|
| Protocoles proprietaires incompatibles | Standard ouvert, interoperable |
| Pas de garantie de livraison standard | Acknowledgements definis dans le protocole |
| Routage limite | Modele exchange/binding/queue flexible |
| Dependance a un fournisseur (vendor lock-in) | N'importe quel client AMQP parle a n'importe quel broker AMQP |

---

## Architecture du protocole

### Les 3 couches

```
+--------------------------------------------------+
|  Couche Modele (Model Layer)                      |
|  Exchange, Queue, Binding, Message                |
+--------------------------------------------------+
|  Couche Session (Session Layer)                   |
|  Channel, commandes (basic.publish, basic.ack)    |
+--------------------------------------------------+
|  Couche Transport (Transport Layer)               |
|  Connexion TCP, trames binaires                   |
+--------------------------------------------------+
```

| Couche | Role | Lien projet |
|---|---|---|
| **Modele** | Definit les entites (exchange, queue, binding) et leurs regles | Axes 2, 3 |
| **Session** | Canaux logiques multiplexes sur une connexion | Tous les axes |
| **Transport** | Connexion TCP, encodage binaire des trames | Transparent (gere par la librairie) |

### Connexion vs Channel

```
Application
    |
    +-- Connection (1 connexion TCP vers le broker, port 5672)
           |
           +-- Channel 1 (operations de publication)
           +-- Channel 2 (operations de consommation)
           +-- Channel 3 (autre flux)
```

- **Connection** : une seule connexion TCP par application (couteuse a creer)
- **Channel** : canal logique leger multiplexe sur la connexion (peu couteux)

**Lien projet** : dans tous nos exemples, on cree une `Connection` puis un `Channel` :
```java
Connection connection = factory.newConnection();  // TCP
Channel channel = connection.createChannel();     // logique
```

---

## Le modele AMQP : les entites

### Schema global

```
Producer --> Exchange --[binding]--> Queue --> Consumer
```

| Entite | Role | Implemente dans |
|---|---|---|
| **Producer** | Publie des messages vers un exchange | Axe 2 |
| **Exchange** | Recoit les messages et les route selon des regles | Axe 3 |
| **Binding** | Regle de liaison entre exchange et queue | Axe 3 |
| **Queue** | File d'attente qui stocke les messages | Axe 2 |
| **Consumer** | Recoit et traite les messages | Axe 2 |
| **Message** | Unite de donnees transportee (body + properties) | Tous |

### Les 4 types d'exchange

| Type | Regle de routage | Axe 3 |
|---|---|---|
| **Direct** | Correspondance exacte de la routing key | `DirectProducer/Consumer` |
| **Fanout** | Broadcast a toutes les queues liees | `FanoutProducer/Consumer` |
| **Topic** | Pattern matching avec wildcards `*` et `#` | `TopicProducer/Consumer` |
| **Headers** | Correspondance sur les attributs du message | `HeadersProducer/Consumer` |

---

## Structure d'un message AMQP

Un message AMQP est compose de deux parties :

```
+---------------------------+
|  Properties (metadata)    |
|  - content-type           |
|  - delivery-mode          |
|  - reply-to               |
|  - correlation-id         |
|  - headers                |
|  - ...                    |
+---------------------------+
|  Body (payload)           |
|  - contenu applicatif     |
|  - bytes arbitraires      |
+---------------------------+
```

| Property | Role | Utilise dans |
|---|---|---|
| `delivery-mode` | 1 = transient, 2 = persistent | **Axe 4** (`PERSISTENT_TEXT_PLAIN`) |
| `reply-to` | Queue de retour pour le RPC | **Axe 5** (`RPCClient`) |
| `correlation-id` | Identifiant unique de la requete/reponse | **Axe 5** (`RPCClient/Server`) |
| `headers` | Attributs personnalises pour le routage | **Axe 3** (`HeadersProducer`) |
| `content-type` | Type MIME du body (ex: `application/json`) | Non utilise dans le projet |

---

## Cycle de vie d'un message

```
1. Producer                    2. Broker                      3. Consumer
   |                              |                              |
   |-- basic.publish ------------>|                              |
   |                              |-- route via exchange         |
   |                              |-- stocke dans queue          |
   |                              |-- basic.deliver ------------>|
   |                              |                              |-- traitement
   |                              |<--------- basic.ack ---------|
   |                              |-- supprime de la queue       |
```

| Etape | Commande AMQP | Lien projet |
|---|---|---|
| Publication | `basic.publish` | `channel.basicPublish(...)` - Axe 2 |
| Routage | Regle d'exchange | Axe 3 (direct, fanout, topic, headers) |
| Livraison | `basic.deliver` (push) | `DeliverCallback` - Axe 2 |
| Confirmation | `basic.ack` | `channel.basicAck(...)` - Axe 4 |
| Suppression | Automatique apres ack | Axe 4 |

---

## Mecanismes de fiabilite AMQP

| Mecanisme | Description | Implemente dans |
|---|---|---|
| **Acknowledgement** | Le consumer confirme le traitement | Axe 4 (`basicAck`) |
| **Persistance** | Message ecrit sur disque | Axe 4 (`PERSISTENT_TEXT_PLAIN`) |
| **Queue durable** | Queue survit au redemarrage | Axe 4 (`durable=true`) |
| **Prefetch (QoS)** | Limite les messages non acquittes | Axe 4 et 5 (`basicQos(1)`) |
| **Reject/Nack** | Refuser un message (remise en queue ou dead-letter) | Non implemente |
| **Publisher Confirms** | Le broker confirme la reception au producer | Non implemente |
| **Transactions** | Grouper les operations de facon atomique | Non implemente |

---

## AMQP vs autres protocoles

| Critere | AMQP | MQTT | STOMP | HTTP |
|---|---|---|---|---|
| **Type** | Messagerie full-featured | Messagerie IoT legere | Messagerie textuelle simple | Requete/Reponse |
| **Transport** | TCP (binaire) | TCP (binaire) | TCP (texte) | TCP (texte) |
| **Routage** | Exchange/binding (riche) | Topic (hierarchique) | Destination simple | URL |
| **Fiabilite** | Ack, persistance, QoS | 3 niveaux de QoS | Ack basique | Codes HTTP |
| **Poids** | Moyen | Tres leger | Leger | Lourd |
| **Cas d'usage** | Entreprise, microservices | IoT, capteurs | Web, simple | APIs REST |

RabbitMQ supporte egalement MQTT et STOMP via des plugins, mais AMQP reste son protocole natif et le plus complet.

---

## Port et negociation

| Etape | Detail |
|---|---|
| Connexion TCP | Port **5672** (ou 5671 pour TLS) |
| Interface web | Port **15672** (plugin `rabbitmq_management`) |
| Negociation | Le client envoie le header `AMQP 0 0 9 1`, le broker repond avec ses capacites |
| Version | RabbitMQ utilise AMQP **0-9-1** (la version la plus repandue) |

**Lien projet** : `factory.setHost("localhost")` utilise le port 5672 par defaut.

---

## Resume : AMQP dans notre projet

Chaque axe du projet illustre une partie du protocole AMQP :

| Axe | Concept AMQP demonstre |
|---|---|
| **Axe 1** | Vue d'ensemble du protocole (cet axe) |
| **Axe 2** | Entites de base : connection, channel, queue, basic.publish, basic.consume |
| **Axe 3** | Modele de routage : exchange types, bindings, routing keys |
| **Axe 4** | Fiabilite : acknowledgements, persistance, QoS |
| **Axe 5** | Patterns : competing consumers (QoS + ack), RPC (replyTo + correlationId) |
| **Axe 6** | Positionnement d'AMQP face a Kafka (protocole proprietaire) |
