# Rapport Axe 3 - Types d'Exchange

## Objectif

Explorer les 4 types d'exchange de RabbitMQ pour maitriser le routage des messages : **Direct**, **Fanout**, **Topic** et **Headers**. Chaque type offre une strategie de distribution differente.

---

## Rappel : role de l'Exchange

Dans l'Axe 2, on utilisait l'exchange par defaut (`""`), qui route directement vers une queue nommee. L'Axe 3 introduit des exchanges explicites qui decouplent le producteur de la queue :

```
Producer  -->  Exchange  -->  Binding  -->  Queue  -->  Consumer
```

Le producteur ne connait jamais la queue : il publie vers un exchange avec une **routing key**. L'exchange applique sa logique de routage pour distribuer le message aux queues liees.

---

## 1. Exchange Direct

### Principe

L'exchange route le message vers les queues dont la **binding key correspond exactement** a la routing key du message.

```
Producer --[severity="error"]--> Exchange Direct
                                    |
                        binding key="error" --> Queue A --> Consumer A
                        binding key="info"  --> Queue B --> Consumer B
```

### Fichiers implementes

| Fichier | Role |
|---|---|
| `DirectProducer.java` | Publie un message avec une severite (info, warning, error) comme routing key |
| `DirectConsumer.java` | S'abonne a une severite specifique passee en argument |

### Concepts cles

| Concept | Implementation |
|---|---|
| `exchangeDeclare("direct_logs", "direct")` | Declaration d'un exchange de type direct |
| `basicPublish(EXCHANGE_NAME, severity, ...)` | La severite sert de routing key |
| `queueBind(queue, exchange, severity)` | Le consumer s'abonne a une severite precise |
| Queue temporaire (`queueDeclare()`) | Queue auto-generee, exclusive au consumer |

### Cas d'usage typique

Systeme de logs ou chaque consumer ne recoit que les messages du niveau qui l'interesse (ex: un service d'alerte ecoute uniquement `error`).

### Commandes de test

```bash
# Terminal 1 : consumer qui ecoute "error"
mvn compile exec:java -Pdirect-consumer -Dexec.args="error"

# Terminal 2 : producer (saisir la severite au clavier)
mvn compile exec:java -Pdirect-producer
```

---

## 2. Exchange Fanout

### Principe

L'exchange envoie le message a **toutes les queues liees**, sans tenir compte de la routing key. C'est un broadcast.

```
Producer --[message]--> Exchange Fanout
                            |
                            +--> Queue A --> Consumer A
                            +--> Queue B --> Consumer B
                            +--> Queue C --> Consumer C
```

### Fichiers implementes

| Fichier | Role |
|---|---|
| `FanoutProducer.java` | Publie un message broadcast sur l'exchange "logs" |
| `FanoutConsumer.java` | Recoit tous les messages publies sur l'exchange |

### Concepts cles

| Concept | Implementation |
|---|---|
| `exchangeDeclare("logs", "fanout")` | Declaration d'un exchange de type fanout |
| `basicPublish(EXCHANGE_NAME, "", ...)` | Routing key vide (ignoree en fanout) |
| `queueBind(queue, exchange, "")` | Binding sans routing key |
| Queue temporaire | Chaque consumer a sa propre queue temporaire |

### Cas d'usage typique

Notifications globales : chaque service connecte recoit le message (ex: alerte generale, invalidation de cache, evenement systeme).

### Commandes de test

```bash
# Terminal 1 et 2 : deux consumers
mvn compile exec:java -Pfanout-consumer

# Terminal 3 : producer
mvn compile exec:java -Pfanout-producer
# --> Les deux consumers recoivent le meme message
```

---

## 3. Exchange Topic

### Principe

L'exchange route selon un **pattern matching** sur la routing key. La routing key est une suite de mots separes par des points. Le binding utilise deux wildcards :

| Wildcard | Signification |
|---|---|
| `*` | Remplace **un seul mot** |
| `#` | Remplace **zero ou plusieurs mots** |

```
Producer --[order.europe.created]--> Exchange Topic
                                        |
                        "order.europe.*"  --> Queue A (match)
                        "order.asia.*"    --> Queue B (pas de match)
                        "order.#"         --> Queue C (match)
```

### Fichiers implementes

| Fichier | Role |
|---|---|
| `TopicProducer.java` | Publie avec des routing keys structurees (`order.europe.created`, `order.asia.created`) |
| `TopicConsumer.java` | S'abonne avec un pattern configurable |

### Concepts cles

| Concept | Implementation |
|---|---|
| `exchangeDeclare("topic_logs", "topic")` | Declaration d'un exchange de type topic |
| Routing keys structurees | Format `domaine.region.action` |
| `queueBind(queue, exchange, "order.europe.*")` | Binding avec wildcard |

### Scenarios de test

| Binding key | `order.europe.created` | `order.asia.created` |
|---|---|---|
| `order.europe.*` | Recu | Non recu |
| `order.asia.*` | Non recu | Recu |
| `order.#` | Recu | Recu |
| `#` | Recu | Recu |

### Cas d'usage typique

Routage multi-criteres : un systeme de commandes e-commerce ou chaque service filtre par region et/ou type d'evenement.

### Commandes de test

```bash
# Terminal 1 : consumer qui ecoute order.europe.*
mvn compile exec:java -Ptopic-consumer

# Terminal 2 : producer (envoie order.europe.created et order.asia.created)
mvn compile exec:java -Ptopic-producer
# --> Le consumer ne recoit que order.europe.created
```

---

## 4. Exchange Headers

### Principe

L'exchange route selon les **headers (attributs) du message**, pas selon la routing key. Le binding definit un ensemble de headers attendus et une regle de correspondance :

| Regle `x-match` | Comportement |
|---|---|
| `all` | **Tous** les headers du binding doivent correspondre |
| `any` | **Au moins un** header du binding doit correspondre |

```
Producer --[headers: format=pdf, type=report]--> Exchange Headers
                                                     |
                    x-match=all, format=pdf, type=report --> Queue A (match)
                    x-match=any, format=csv             --> Queue B (pas de match)
```

### Fichiers implementes

| Fichier | Role |
|---|---|
| `HeadersProducer.java` | Publie un message avec des headers (`format=pdf`, `type=report`) |
| `HeadersConsumer.java` | S'abonne avec un binding `x-match=all` sur ces headers |

### Concepts cles

| Concept | Implementation |
|---|---|
| `exchangeDeclare("header_logs", "headers")` | Declaration d'un exchange de type headers |
| `AMQP.BasicProperties.Builder().headers(map)` | Ajout de headers personnalises au message |
| `queueBind(queue, exchange, "", bindHeaders)` | Binding avec une Map de headers + `x-match` |
| Routing key ignoree | `basicPublish(exchange, "", props, body)` |

### Cas d'usage typique

Routage base sur des metadonnees structurees : filtrage de documents par format et type, routage de messages selon des attributs metier complexes.

### Commandes de test

```bash
# Terminal 1 : consumer (attend format=pdf ET type=report)
mvn compile exec:java -Pheaders-consumer

# Terminal 2 : producer (envoie format=pdf, type=report)
mvn compile exec:java -Pheaders-producer
# --> Le consumer recoit le message car tous les headers correspondent
```

---

## Tableau comparatif des 4 types

| Critere | Direct | Fanout | Topic | Headers |
|---|---|---|---|---|
| **Routing key utilisee** | Oui (exacte) | Non (ignoree) | Oui (pattern) | Non (ignoree) |
| **Critere de routage** | Correspondance exacte | Broadcast total | Wildcards `*` et `#` | Attributs du message |
| **Selectivite** | Moyenne | Aucune | Haute | Tres haute |
| **Performance** | Rapide | Tres rapide | Moyenne | Plus lente |
| **Complexite** | Faible | Tres faible | Moyenne | Elevee |
| **Cas d'usage** | Logs par niveau | Notifications globales | Routage multi-criteres | Filtrage par metadonnees |

---

## Tests effectues

| Test | Resultat |
|---|---|
| Compilation (`mvn compile`) | OK |
| Direct : envoi `error`, consumer ecoute `error` | OK - message recu |
| Direct : envoi `info`, consumer ecoute `error` | OK - message non recu (filtre correct) |
| Fanout : 2 consumers lances, 1 message envoye | OK - les 2 recoivent le message |
| Topic : consumer `order.europe.*`, envoi `order.europe.created` | OK - message recu |
| Topic : consumer `order.europe.*`, envoi `order.asia.created` | OK - message non recu |
| Headers : envoi `format=pdf, type=report`, consumer `x-match=all` | OK - message recu |

---

## Architecture du package `exchange/`

```
src/main/java/com/example/tutorial/exchange/
    DirectProducer.java     DirectConsumer.java
    FanoutProducer.java     FanoutConsumer.java
    TopicProducer.java      TopicConsumer.java
    HeadersProducer.java    HeadersConsumer.java
```

Chaque type d'exchange a son couple Producer/Consumer dedie, avec un exchange nomme different pour eviter les conflits.

---

## Limitations connues (normales a ce stade)

| Limitation | Impact | Axe concerne |
|---|---|---|
| Queues non durables | Perdues si RabbitMQ redemarre | **Axe 4** - Persistance |
| Auto-ack (`autoAck=true`) | Perte de message si crash du consumer | **Axe 4** - Acknowledgements |
| Un seul consumer par queue | Pas de parallelisme | **Axe 5** - Competing consumers |
| Communication one-way | Pas de reponse du consumer | **Axe 5** - Request/Reply |

---

## Transition vers l'Axe 4

L'axe 3 a permis de maitriser le routage des messages. Mais tous nos exemples utilisent `autoAck=true` (le message est considere comme traite des qu'il est recu) et des queues non durables (perdues au redemarrage). L'axe 4 introduit :

1. **Acknowledgements manuels** - Le consumer confirme explicitement le traitement
2. **Persistance des messages** - Les messages survivent au redemarrage du broker
3. **Queues durables** - Les queues survivent au redemarrage du broker
