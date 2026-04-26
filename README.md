# TP Systemes Distribues - RabbitMQ & Protocole AMQP

## Introduction

Ce projet tutore explore **RabbitMQ**, un broker de messages open-source implementant le protocole **AMQP** (Advanced Message Queuing Protocol). Il couvre 6 axes d'etude allant de la theorie du protocole jusqu'aux patterns architecturaux avances, avec des implementations en **Java**.

---

## Table des matieres

1. [Protocole AMQP : structure et objectifs](#1-protocole-amqp--structure-et-objectifs)
2. [Composants : Producer, Exchange, Queue, Consumer](#2-composants--producer-exchange-queue-consumer)
3. [Types d'Exchange : direct, fanout, topic, headers](#3-types-dexchange--direct-fanout-topic-headers)
4. [Acknowledgements et persistance](#4-acknowledgements-et-persistance)
5. [Patterns : competing consumers, request/reply](#5-patterns--competing-consumers-requestreply)
6. [Comparaison avec Kafka](#6-comparaison-avec-kafka)
7. [Pre-requis et installation](#7-pre-requis-et-installation)
8. [Structure du projet](#8-structure-du-projet)
9. [Compilation et execution](#9-compilation-et-execution)

---

## 1. Protocole AMQP : structure et objectifs

### Qu'est-ce que AMQP ?

AMQP (Advanced Message Queuing Protocol) est un **protocole ouvert de la couche application** (couche 7 du modele OSI) concu pour le transport fiable de messages entre applications distribuees. Il standardise la communication asynchrone entre systemes heterogenes, independamment du langage de programmation.

### Objectifs fondamentaux

| Objectif | Description |
|---|---|
| **Interoperabilite** | Permet a des applications ecrites dans differents langages (Java, Python, Go...) de communiquer via un meme broker |
| **Fiabilite** | Garantit la livraison des messages grace aux acknowledgements et a la persistance |
| **Routage flexible** | Les messages sont routes via des exchanges selon des regles (bindings) vers les queues |
| **Asynchronisme** | Le producteur et le consommateur sont decouples dans le temps et dans l'espace |
| **Securite** | Supporte SASL pour l'authentification et TLS pour le chiffrement |

### Structure d'une trame AMQP

```
+----------+----------+---------+-----------+----------+
|  Type    | Channel  |  Size   |  Payload  | Frame-end|
| (1 byte) | (2 bytes)| (4 bytes)|  (N bytes)| (1 byte) |
+----------+----------+---------+-----------+----------+
```

- **Port par defaut** : 5672 (AMQP) / 5671 (AMQP sur TLS)
- **Multiplexage** : une connexion TCP unique est divisee en plusieurs **channels** (canaux logiques), evitant le cout d'ouverture de multiples connexions
- **Negociation** : a l'ouverture, le client et le serveur echangent leurs capacites (taille max de trame, nombre max de channels, heartbeat)

### Cycle de vie d'une connexion

```
Client                          Broker
  |--- Connection.Start --------->|
  |<-- Connection.Start-Ok -------|
  |--- Connection.Tune ---------->|
  |<-- Connection.Tune-Ok --------|
  |--- Connection.Open ---------->|
  |<-- Connection.Open-Ok --------|
  |                                |
  |--- Channel.Open ------------->|
  |<-- Channel.Open-Ok -----------|
  |                                |
  |    ... echange de messages ... |
  |                                |
  |--- Channel.Close ------------->|
  |--- Connection.Close ---------->|
```

---

## 2. Composants : Producer, Exchange, Queue, Consumer

### Architecture generale

```
                          RABBITMQ BROKER
                    +---------------------------+
                    |                           |
 [Producer] ------> |  Exchange ---binding---> Queue  | ------> [Consumer]
                    |      |                        |
                    |      +---binding---> Queue  | ------> [Consumer]
                    |                           |
                    +---------------------------+
```

### Producer (Producteur)

Le producer est l'application qui **publie** des messages vers le broker. Il ne connait pas les queues directement : il envoie ses messages a un **exchange** accompagnes d'une **routing key**.

Responsabilites :
- Etablir une connexion et ouvrir un channel
- Publier des messages vers un exchange avec une routing key
- Optionnellement, attendre une confirmation de publication (publisher confirms)

### Exchange

L'exchange est le **routeur** du systeme. Il recoit les messages du producer et les distribue vers une ou plusieurs queues selon des regles de routage appelees **bindings**.

Proprietes :
- **Name** : identifiant unique
- **Type** : direct, fanout, topic ou headers
- **Durable** : survit au redemarrage du broker
- **Auto-delete** : supprime automatiquement quand plus aucune queue n'est liee

### Queue

La queue est un **buffer FIFO** (First In, First Out) qui stocke les messages en attendant qu'un consumer les traite. C'est le seul composant ou les messages sont physiquement conserves.

Proprietes :
- **Name** : identifiant unique (peut etre genere automatiquement)
- **Durable** : la queue survit au redemarrage du broker
- **Exclusive** : reservee a une seule connexion, supprimee a la deconnexion
- **Auto-delete** : supprimee quand le dernier consumer se deconnecte
- **Arguments** : TTL des messages, longueur max, dead-letter exchange, etc.

### Consumer (Consommateur)

Le consumer est l'application qui **s'abonne** a une queue pour recevoir et traiter les messages. RabbitMQ pousse (push) les messages vers les consumers connectes.

Deux modes de consommation :
- **Push (basicConsume)** : le broker envoie les messages au consumer des qu'ils arrivent
- **Pull (basicGet)** : le consumer demande un message a la demande (moins performant)

### Binding

Un binding est la **regle de liaison** entre un exchange et une queue. Il definit sous quelles conditions un message recu par l'exchange doit etre copie dans la queue.

```
Exchange --[binding key]--> Queue
```

---

## 3. Types d'Exchange : direct, fanout, topic, headers

### 3.1 Direct Exchange

Le message est route vers la queue dont le **binding key correspond exactement** a la routing key du message.

```
Producer --[routing_key="error"]--> Exchange(direct)
                                      |
                         binding_key="error" --> Queue "errors"
                         binding_key="info"  --> Queue "infos"
                         binding_key="debug" --> Queue "debug"
```

**Cas d'usage** : distribution de logs par niveau de severite, routage precis vers un service specifique.

### 3.2 Fanout Exchange

Le message est **diffuse a toutes les queues liees**, sans aucune consideration de la routing key. C'est un mecanisme de **broadcast**.

```
Producer --> Exchange(fanout) ---> Queue A (Consumer 1)
                              ---> Queue B (Consumer 2)
                              ---> Queue C (Consumer 3)
```

**Cas d'usage** : notifications globales, invalidation de cache, diffusion d'evenements.

### 3.3 Topic Exchange

Le message est route selon un **pattern matching** sur la routing key. La routing key doit etre une liste de mots separes par des points. Deux caracteres speciaux :
- `*` (etoile) : remplace **exactement un mot**
- `#` (diese) : remplace **zero ou plusieurs mots**

```
routing_key = "order.europe.created"

binding "order.europe.*"    --> MATCH
binding "order.#"           --> MATCH
binding "*.europe.*"        --> MATCH
binding "order.asia.*"      --> NO MATCH
binding "#"                 --> MATCH (tout matche)
```

**Cas d'usage** : systeme d'evenements multi-criteres, microservices avec filtrage granulaire.

### 3.4 Headers Exchange

Le routage est base sur les **attributs (headers)** du message au lieu de la routing key. Le binding specifie un ensemble de paires cle-valeur et un mode de correspondance :
- `x-match = all` : **tous** les headers specifies doivent correspondre
- `x-match = any` : **au moins un** header doit correspondre

```
Message headers: {format: "pdf", type: "report"}

Binding {format: "pdf", x-match: "any"}              --> MATCH
Binding {format: "pdf", type: "report", x-match: "all"} --> MATCH
Binding {format: "csv", type: "report", x-match: "all"} --> NO MATCH
```

**Cas d'usage** : routage complexe multi-attributs, quand la routing key ne suffit pas.

### Tableau recapitulatif

| Type | Critere de routage | Pattern | Cas d'usage |
|---|---|---|---|
| Direct | routing key exacte | Non | Logs par severite |
| Fanout | aucun (broadcast) | Non | Notifications globales |
| Topic | routing key avec wildcards | `*` et `#` | Evenements multi-criteres |
| Headers | headers du message | `all` / `any` | Routage multi-attributs |

---

## 4. Acknowledgements et persistance

### 4.1 Acknowledgements (ACK)

Le mecanisme d'acquittement garantit qu'un message n'est **pas perdu** si un consumer tombe en panne pendant le traitement.

#### Auto-ack (`autoAck = true`)

Le message est considere comme livre des qu'il est envoye au consumer. Si le consumer plante avant de terminer le traitement, le message est **definitivement perdu**.

#### Manual-ack (`autoAck = false`) - Recommande

Le consumer doit explicitement confirmer le traitement du message. Trois actions possibles :

| Methode | Effet |
|---|---|
| `basicAck(deliveryTag, multiple)` | Confirme le traitement. Le message est supprime de la queue |
| `basicNack(deliveryTag, multiple, requeue)` | Refuse le message. Si `requeue=true`, il retourne dans la queue |
| `basicReject(deliveryTag, requeue)` | Comme `basicNack` mais pour un seul message |

```
Broker -----> message -----> Consumer
                               |
                          [traitement]
                               |
                   succes? --> basicAck()     --> message supprime
                   echec?  --> basicNack()    --> message re-enqueue
```

#### Prefetch (QoS)

`basicQos(prefetchCount)` limite le nombre de messages non-acquittes envoyes a un consumer. Avec `prefetchCount=1`, le broker attend l'ACK avant d'envoyer le message suivant.

### 4.2 Persistance

Pour que les messages survivent a un **redemarrage du broker**, deux conditions sont necessaires :

1. **Queue durable** : `queueDeclare("queue", durable=true, ...)`
2. **Message persistant** : `deliveryMode=2` ou `MessageProperties.PERSISTENT_TEXT_PLAIN`

> **Attention** : la persistance a un cout en performance car chaque message est ecrit sur disque. Pour des messages ephemeres ou a haut debit, la persistance peut etre desactivee.

### 4.3 Publisher Confirms

Mecanisme complementaire qui permet au **producer** de savoir si le broker a bien recu et persiste le message :

```java
channel.confirmSelect(); // active le mode confirm
channel.basicPublish(...);
channel.waitForConfirmsOrDie(5000); // attend la confirmation (timeout 5s)
```

---

## 5. Patterns : competing consumers, request/reply

### 5.1 Competing Consumers (Work Queue)

Plusieurs consumers ecoutent la **meme queue**. RabbitMQ distribue les messages en **round-robin** (tourniquet) : chaque message est traite par **un seul** consumer. Cela permet de **paralleliser** le traitement.

```
                          +---> Worker 1 (traite msg 1, 3, 5...)
Queue [1,2,3,4,5,6] -----+
                          +---> Worker 2 (traite msg 2, 4, 6...)
```

#### Equilibrage equitable (Fair dispatch)

Par defaut, le round-robin ne tient pas compte de la charge de chaque worker. Avec `basicQos(1)`, RabbitMQ ne donne un nouveau message a un worker que lorsqu'il a acquitte le precedent :

```
Sans QoS : Worker lent recoit autant que Worker rapide (desequilibre)
Avec QoS(1) : Worker rapide recoit plus car il ACK plus vite (equilibre)
```

### 5.2 Request/Reply (RPC)

Permet d'implementer un appel distant synchrone par-dessus RabbitMQ. Le client envoie une requete avec deux proprietes speciales :
- **replyTo** : nom de la queue ou le serveur doit envoyer la reponse
- **correlationId** : identifiant unique pour matcher requete et reponse

```
Client                                    Server
  |                                         |
  |-- [request]                             |
  |   replyTo = amq.gen-Xa2              |
  |   correlationId = "abc-123" ---------->|
  |                                         |
  |                         [traitement]    |
  |                                         |
  |<-- [response]                           |
  |    correlationId = "abc-123"            |
  |    via queue amq.gen-Xa2 --------------|
```

#### Flux detaille

1. Le client cree une **queue temporaire exclusive** pour les reponses
2. Il publie la requete sur `rpc_queue` avec `replyTo` et `correlationId`
3. Le serveur consomme la requete, la traite
4. Le serveur publie la reponse dans la queue `replyTo` avec le meme `correlationId`
5. Le client consomme la reponse et la correle via le `correlationId`

---

## 6. Comparaison avec Kafka

### Vue d'ensemble

| Critere | RabbitMQ | Apache Kafka |
|---|---|---|
| **Type** | Message broker (smart broker, dumb consumer) | Plateforme de streaming (dumb broker, smart consumer) |
| **Protocole** | AMQP | Protocole proprietaire Kafka |
| **Modele** | Push : le broker envoie aux consumers | Pull : les consumers lisent a leur rythme |
| **Conservation** | Message **supprime** apres acquittement | Message **conserve** selon une politique de retention |
| **Routage** | Riche (4 types d'exchange, bindings) | Basique (topics et partitions) |
| **Ordre des messages** | Garanti par queue | Garanti par partition |
| **Replay** | Impossible (message consomme = supprime) | Possible (repositionnement de l'offset) |
| **Debit** | ~20 000 - 50 000 msg/s | ~100 000 - 1 000 000+ msg/s |
| **Latence** | Tres faible (microsecondes) | Faible (millisecondes) |
| **Scaling** | Vertical + clustering | Horizontal natif (partitions) |

### Quand utiliser quoi ?

**RabbitMQ est preferable quand :**
- Tu as besoin de routage complexe (filtrage, headers, topics avec wildcards)
- Tu implementes un pattern RPC (request/reply)
- Tu veux une distribution equitable du travail (work queues)
- Les messages doivent etre traites une seule fois puis supprimes
- La latence est critique

**Kafka est preferable quand :**
- Tu as besoin de rejouer des evenements (event sourcing, CQRS)
- Le debit est tres eleve (big data, streams en temps reel)
- Plusieurs consumers independants doivent lire les memes messages
- Tu as besoin d'un journal d'evenements persistant
- Tu fais du traitement de flux (stream processing avec Kafka Streams)

### Analogie

> **RabbitMQ** est comme un **facteur** : il livre le courrier a la bonne boite aux lettres et le supprime de son sac.
>
> **Kafka** est comme un **journal officiel** : tout le monde peut le lire, le relire, et il est archive pendant une duree definie.

---

## 7. Pre-requis et installation

### Logiciels requis

| Logiciel | Version minimale | Role |
|---|---|---|
| Java JDK | 17+ | Compilation et execution |
| Apache Maven | 3.8+ | Gestion des dependances et build |
| Docker | 20+ | Execution du broker RabbitMQ |

### Lancer RabbitMQ avec Docker

```bash
docker run -d --hostname rabbitmq --name rabbitmq \
  -p 5672:5672 \
  -p 15672:15672 \
  rabbitmq:3-management
```

### Verifier l'installation

- Interface web : http://localhost:15672 (login: `guest` / `guest`)
- Port AMQP : `localhost:5672`

---

## 8. Structure du projet

```
java/
├── pom.xml
├── README.md
└── src/main/java/com/rabbitmq/tutorial/
    ├── basic/
    │   ├── Producer.java              # Axe 2 : publication simple
    │   └── Consumer.java              # Axe 2 : consommation simple
    ├── exchange/
    │   ├── DirectProducer.java        # Axe 3 : exchange direct
    │   ├── DirectConsumer.java
    │   ├── FanoutProducer.java        # Axe 3 : exchange fanout
    │   ├── FanoutConsumer.java
    │   ├── TopicProducer.java         # Axe 3 : exchange topic
    │   ├── TopicConsumer.java
    │   ├── HeadersProducer.java       # Axe 3 : exchange headers
    │   └── HeadersConsumer.java
    ├── reliability/
    │   ├── DurableProducer.java       # Axe 4 : persistance des messages
    │   ├── AckConsumer.java           # Axe 4 : acquittement manuel
    │   └── NackConsumer.java          # Axe 4 : rejet et requeue
    └── patterns/
        ├── WorkerProducer.java        # Axe 5 : competing consumers
        ├── Worker.java
        ├── RpcClient.java             # Axe 5 : request/reply (RPC)
        └── RpcServer.java
```

---

## 9. Compilation et execution

### Compiler le projet

```bash
mvn compile
```

### Executer un programme

```bash
# Lancer un producer
mvn exec:java -Dexec.mainClass="com.rabbitmq.tutorial.basic.Producer"

# Lancer un consumer (dans un autre terminal)
mvn exec:java -Dexec.mainClass="com.rabbitmq.tutorial.basic.Consumer"
```

### Ordre recommande d'execution

| Etape | Package | Classes | Concept |
|---|---|---|---|
| 1 | `basic/` | Producer + Consumer | Connexion, queue, publication/consommation |
| 2 | `exchange/` | DirectProducer + DirectConsumer | Routing key exacte |
| 3 | `exchange/` | FanoutProducer + FanoutConsumer | Broadcast |
| 4 | `exchange/` | TopicProducer + TopicConsumer | Pattern matching |
| 5 | `exchange/` | HeadersProducer + HeadersConsumer | Routage par attributs |
| 6 | `reliability/` | DurableProducer + AckConsumer | Persistance et acquittements |
| 7 | `patterns/` | WorkerProducer + Worker (x2) | Competing consumers |
| 8 | `patterns/` | RpcServer + RpcClient | Request/Reply |

---

## Technologies utilisees

- **Java 17**
- **RabbitMQ 3.x** avec plugin management
- **amqp-client 5.20.0** (client Java officiel RabbitMQ)
- **Maven** pour la gestion du build
- **Docker** pour l'environnement RabbitMQ

---

## Ressources

- [Documentation officielle RabbitMQ](https://www.rabbitmq.com/documentation.html)
- [Tutorials Java RabbitMQ](https://www.rabbitmq.com/tutorials)
- [Specification AMQP 0-9-1](https://www.rabbitmq.com/amqp-0-9-1-reference.html)
- [API Javadoc amqp-client](https://rabbitmq.github.io/rabbitmq-java-client/api/current/)
