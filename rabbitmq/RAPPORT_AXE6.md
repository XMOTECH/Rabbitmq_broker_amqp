# Rapport Axe 6 - Comparaison RabbitMQ vs Apache Kafka

## Objectif

Comparer deux solutions majeures de messagerie distribuee : **RabbitMQ** (utilise tout au long de ce projet) et **Apache Kafka**. Comprendre leurs differences fondamentales pour savoir quand utiliser l'un ou l'autre.

---

## Philosophie fondamentale

| Aspect | RabbitMQ | Kafka |
|---|---|---|
| **Modele** | **Message broker** - distribue et supprime | **Event log** - stocke et rejoue |
| **Metaphore** | Bureau de poste : livre le courrier puis le detruit | Journal : publie les articles, chacun les lit a son rythme |
| **Protocole** | AMQP (Advanced Message Queuing Protocol) | Protocole proprietaire Kafka |
| **Ecrit en** | Erlang | Scala / Java |

---

## Architecture comparee

### RabbitMQ (ce qu'on a implemente)

```
Producer --> Exchange --> Binding --> Queue --> Consumer
                                       |
                            Message supprime apres ack
```

- L'exchange route les messages selon des regles (direct, fanout, topic, headers) - **Axe 3**
- La queue stocke les messages temporairement
- Le message est **supprime** apres acknowledgement du consumer - **Axe 4**

### Kafka

```
Producer --> Topic --> Partition 0 : [msg1][msg2][msg3][msg4]
                       Partition 1 : [msg5][msg6][msg7]
                                          ^
                                     offset du Consumer Group
```

- Le topic est divise en **partitions** (fichiers journaux ordonnes)
- Les messages sont **conserves** meme apres lecture (retention configurable : heures, jours, indefini)
- Le consumer avance un **offset** (curseur de lecture)

---

## Comparaison detaillee

### 1. Routage des messages

| Critere | RabbitMQ | Kafka |
|---|---|---|
| **Mecanisme** | Exchange + binding keys | Topic + partitions |
| **Flexibilite** | Tres flexible (4 types d'exchange) | Basique (par cle de partition) |
| **Filtrage** | Routing key, headers, wildcards | Pas de filtrage natif par le broker |

**Lien Axe 3** : Les 4 types d'exchange de RabbitMQ (direct, fanout, topic, headers) offrent un routage bien plus riche que Kafka. En Kafka, le filtrage se fait cote consumer.

### 2. Distribution et parallelisme

| Critere | RabbitMQ | Kafka |
|---|---|---|
| **Parallelisme** | Competing consumers sur une queue | Consumer groups + partitions |
| **Load balancing** | Push + `basicQos(1)` | Pull + assignation de partitions |
| **Ordre des messages** | Non garanti entre consumers | Garanti par partition |

**Lien Axe 5** : Le pattern Competing Consumers de RabbitMQ a son equivalent Kafka avec les **consumer groups**. La difference : en Kafka, l'ordre est garanti au sein d'une partition, pas en RabbitMQ.

### 3. Fiabilite et persistance

| Critere | RabbitMQ | Kafka |
|---|---|---|
| **Persistance** | Optionnelle (`PERSISTENT_TEXT_PLAIN`) | Par defaut (log sur disque) |
| **Apres consommation** | Message supprime apres ack | Message conserve (retention) |
| **Replay** | Impossible (message supprime) | Possible (rembobiner l'offset) |
| **Acknowledgement** | `basicAck` explicite | Commit d'offset |

**Lien Axe 4** : En RabbitMQ, on a du activer `durable=true` + `PERSISTENT_TEXT_PLAIN` pour la persistance. En Kafka, la persistance est le comportement par defaut.

### 4. Communication bidirectionnelle

| Critere | RabbitMQ | Kafka |
|---|---|---|
| **Request/Reply** | Natif (replyTo + correlationId) | Pas natif (workaround complexe) |
| **Pattern RPC** | Simple a implementer | Non prevu dans le design |

**Lien Axe 5** : Le pattern Request/Reply est un point fort de RabbitMQ grace aux properties `replyTo` et `correlationId`. Kafka n'est pas concu pour ca.

---

## Performance et debit

| Critere | RabbitMQ | Kafka |
|---|---|---|
| **Debit** | ~50 000 msg/s | ~1 000 000 msg/s |
| **Latence** | Tres faible (< 1ms) | Faible (~5-10ms) |
| **Volume de donnees** | Moyen (messages courts) | Tres eleve (logs, events, streams) |
| **Passage a l'echelle** | Vertical (+ RAM) | Horizontal (+ partitions, + brokers) |

RabbitMQ est plus rapide pour les messages individuels. Kafka excelle en debit massif grace a l'ecriture sequentielle sur disque et au batching.

---

## Cas d'usage recommandes

### Quand utiliser RabbitMQ

| Cas d'usage | Pourquoi |
|---|---|
| **File de taches** (job queue) | Competing consumers + ack + suppression apres traitement |
| **Routage complexe** | 4 types d'exchange, filtrage fin |
| **Request/Reply (RPC)** | Support natif avec replyTo |
| **Notifications en temps reel** | Faible latence, fanout |
| **Systemes heterogenes** | AMQP est un standard ouvert |

### Quand utiliser Kafka

| Cas d'usage | Pourquoi |
|---|---|
| **Event sourcing** | Conservation et replay des evenements |
| **Streaming de donnees** | Debit massif, traitement en flux |
| **Pipeline de logs** | Retention longue, plusieurs consumers independants |
| **Analytics temps reel** | Integration avec Spark, Flink, etc. |
| **Microservices event-driven** | Chaque service lit le log a son rythme |

---

## Tableau recapitulatif

| Critere | RabbitMQ | Kafka |
|---|---|---|
| **Modele** | Message broker (push) | Event log (pull) |
| **Protocole** | AMQP (standard ouvert) | Proprietaire |
| **Routage** | Riche (4 types d'exchange) | Basique (topics + partitions) |
| **Persistance** | Optionnelle | Par defaut |
| **Replay** | Non | Oui |
| **Ordre** | Non garanti | Garanti par partition |
| **RPC** | Natif | Non prevu |
| **Debit** | ~50K msg/s | ~1M msg/s |
| **Latence** | < 1ms | ~5-10ms |
| **Scaling** | Vertical | Horizontal |
| **Complexite** | Faible | Moyenne a elevee |
| **Ideal pour** | Taches, routage, RPC | Streams, logs, events |

---

## Conclusion

RabbitMQ et Kafka ne sont pas concurrents mais **complementaires** :

- **RabbitMQ** est un **facteur** : il livre le message au bon destinataire et le detruit. Ideal pour le routage fin, les taches asynchrones et le RPC.

- **Kafka** est un **journal** : il enregistre les evenements de facon durable et chacun les consulte a son rythme. Ideal pour le streaming, l'event sourcing et les pipelines de donnees.

Dans une architecture reelle, on utilise souvent les deux ensemble : Kafka pour le flux d'evenements global, RabbitMQ pour distribuer des taches specifiques aux workers.

---

## Lien avec les axes precedents

| Axe | Concept RabbitMQ | Equivalent Kafka |
|---|---|---|
| **Axe 2** - Producer/Consumer | Queue + push | Topic + pull (offset) |
| **Axe 3** - Types d'exchange | Direct, fanout, topic, headers | Pas d'equivalent (filtrage cote consumer) |
| **Axe 4** - Ack + persistance | `basicAck` + `PERSISTENT_TEXT_PLAIN` | Commit d'offset + log persistant par defaut |
| **Axe 5** - Competing consumers | Plusieurs consumers sur une queue | Consumer groups + partitions |
| **Axe 5** - Request/Reply | `replyTo` + `correlationId` | Non natif |
