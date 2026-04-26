# Rapport Axe 5 - Patterns : Competing Consumers et Request/Reply

## Objectif

Implementer deux patterns de messagerie avances :
1. **Competing Consumers** - Paralleliser le traitement en repartissant les messages entre plusieurs workers
2. **Request/Reply (RPC)** - Communication bidirectionnelle ou le client attend une reponse du serveur

---

## Partie 1 : Competing Consumers

### Principe

Plusieurs consumers (workers) ecoutent la **meme queue**. RabbitMQ distribue les messages entre eux. Combine avec `basicQos(1)`, la charge est equilibree en fonction de la vitesse de chaque worker.

```
                                    +--> Worker A (taches 1, 3, 5)
Producer --> Queue "task_queue" ----|
                                    +--> Worker B (taches 2, 4)
```

### Fichier implemente

| Fichier | Role |
|---|---|
| `Worker.java` | Consumer reutilisable : on lance plusieurs instances pour paralleliser |

Le producer de l'Axe 4 (`AckProducer.java`) est reutilise pour envoyer les messages.

### Concepts cles

| Concept | Implementation |
|---|---|
| Meme queue partagee | `queueDeclare("task_queue", true, false, false, null)` |
| Fair dispatch | `basicQos(1)` - un seul message non-acquitte par worker |
| Ack manuel dans `finally` | Garantit l'ack meme en cas d'erreur de traitement |
| Duree variable | `extractNumber(message) * 500ms` pour observer la repartition |

### Commandes de test

```bash
# Terminal 1 : Worker A
mvn compile exec:java -Pworker

# Terminal 2 : Worker B
mvn compile exec:java -Pworker

# Terminal 3 : Producer (5 messages)
mvn compile exec:java -Pack-producer
```

### Resultats observes

| Worker A | Worker B |
|---|---|
| Tache 1 (500ms) | Tache 2 (1000ms) |
| Tache 3 (1500ms) | Tache 4 (2000ms) |
| Tache 5 (2500ms) | |

Les messages sont repartis equitablement. Grace a `basicQos(1)`, un worker lent ne bloque pas les autres : RabbitMQ envoie le message suivant au worker qui a fini en premier.

### Cas d'usage typique

Traitement parallele de taches lourdes : envoi d'emails, generation de PDF, traitement d'images, indexation.

---

## Partie 2 : Request/Reply (RPC)

### Principe

Le client envoie une requete et attend une reponse. Le serveur traite la requete et renvoie le resultat via une queue de retour temporaire.

```
Client                              Serveur
  |                                    |
  |-- requete (replyTo + corrId) ----->|  Queue "rpc_queue"
  |                                    |-- calcul fib(n)
  |<--- reponse (corrId) -------------|  Queue temporaire (replyTo)
  |                                    |
```

### Fichiers implementes

| Fichier | Role |
|---|---|
| `RPCServer.java` | Recoit un nombre, calcule fibonacci, renvoie le resultat |
| `RPCClient.java` | Envoie un nombre, attend et affiche la reponse |

### Concepts cles

| Concept | Implementation |
|---|---|
| **replyTo** | Le client cree une queue temporaire et passe son nom dans les properties |
| **correlationId** | UUID unique pour associer la reponse a la requete |
| **Queue temporaire** | `channel.queueDeclare().getQueue()` - auto-generee, exclusive, auto-delete |
| **CompletableFuture** | Permet au client de bloquer en attendant la reponse |
| **basicCancel** | Le client se desabonne apres avoir recu la reponse |

### Flux detaille

1. Le client genere un `correlationId` (UUID) et cree une queue temporaire
2. Le client publie la requete sur `"rpc_queue"` avec `replyTo` et `correlationId`
3. Le serveur recoit la requete, calcule `fib(n)`
4. Le serveur publie la reponse sur la queue `replyTo` avec le meme `correlationId`
5. Le client recoit la reponse, verifie le `correlationId`, et affiche le resultat

### Properties AMQP utilisees

```java
// Cote client (requete)
new AMQP.BasicProperties.Builder()
    .correlationId(UUID.randomUUID().toString())
    .replyTo(callbackQueue)
    .build();

// Cote serveur (reponse)
new AMQP.BasicProperties.Builder()
    .correlationId(delivery.getProperties().getCorrelationId())
    .build();
```

### Commandes de test

```bash
# Terminal 1 : serveur RPC
mvn compile exec:java -Prpc-server

# Terminal 2 : client RPC (demande fib(10))
mvn compile exec:java -Prpc-client
```

### Resultat observe

```
Serveur : [x] Serveur RPC prêt. En attente de requêtes...
Serveur : [.] Calcul de fib(10)
Client  : [x] Requête : fib(10)
Client  : [.] Réponse reçue : 55
```

### Cas d'usage typique

Appels distants synchrones : calcul deporte, verification de stock, validation de donnees, interrogation d'un service tiers.

---

## Architecture du package `patterns/`

```
src/main/java/com/example/tutorial/patterns/
    Worker.java       -- Competing consumers (reutilise la queue de l'Axe 4)
    RPCServer.java    -- Serveur RPC (fibonacci)
    RPCClient.java    -- Client RPC
```

---

## Tableau comparatif des deux patterns

| Critere | Competing Consumers | Request/Reply (RPC) |
|---|---|---|
| **Direction** | One-way (fire and forget) | Bidirectionnelle (requete/reponse) |
| **Nombre de consumers** | Plusieurs sur une queue | Un serveur par queue |
| **Queue de retour** | Non | Oui (temporaire) |
| **correlationId** | Non necessaire | Indispensable |
| **Cas d'usage** | Paralleliser le traitement | Appels distants synchrones |

---

## Tests effectues

| Test | Resultat |
|---|---|
| Compilation (`mvn compile`) | OK |
| 2 Workers + 5 messages : repartition equilibree | OK |
| Worker avec durees variables : fair dispatch fonctionne | OK |
| RPC Server : calcul de fib(10) | OK - reponse 55 |
| RPC Client : reception de la reponse avec bon correlationId | OK |

---

## Limitations connues

| Limitation | Detail |
|---|---|
| Fibonacci recursif | Complexite O(2^n), ne pas tester avec de grandes valeurs (> 40) |
| Un seul serveur RPC | Pas de haute disponibilite |
| Pas de timeout cote client | Le client bloque indefiniment si le serveur ne repond pas |

---

## Transition vers l'Axe 6

Les axes 2 a 5 couvrent l'ensemble du fonctionnement de RabbitMQ : publication, routage, fiabilite et patterns avances. L'axe 6 prend du recul pour **comparer RabbitMQ avec Apache Kafka**, deux approches fondamentalement differentes de la messagerie distribuee.
