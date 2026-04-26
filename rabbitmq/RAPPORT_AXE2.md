# Rapport Axe 2 - Producer / Consumer basique

## Objectif

Implementer une communication simple entre un Producer et un Consumer via RabbitMQ en utilisant l'exchange par defaut et une queue nommee.

---

## Fichiers implementes

| Fichier | Role |
|---|---|
| `Producer.java` | Publie un message sur la queue "hello" |
| `Consumer.java` | Ecoute la queue "hello" et affiche les messages recus |

---

## Concepts mis en pratique

| Concept | Detail |
|---|---|
| **ConnectionFactory** | Configuration de la connexion vers le broker (localhost:5672) |
| **Connection + Channel** | Ouverture d'une connexion TCP puis d'un canal logique |
| **queueDeclare** | Declaration d'une queue nommee "hello" |
| **basicPublish** | Publication d'un message via l'exchange par defaut (`""`) |
| **DeliverCallback** | Lambda pour recevoir et traiter les messages |
| **basicConsume** | Abonnement a la queue en mode push |

---

## Tests effectues

| Test | Resultat |
|---|---|
| Compilation (`mvn compile`) | OK |
| Lancement Producer (`mvn compile exec:java -Pproducer`) | OK - message envoye |
| Lancement Consumer (`mvn compile exec:java -Pconsumer`) | OK - message recu |
| Envoi de plusieurs messages (Producer lance plusieurs fois) | OK - Consumer recoit chaque message |
| Verification sur interface web (localhost:15672) | Queue "hello" visible |

---

## Critique et ameliorations apportees

| Probleme identifie | Correction |
|---|---|
| Nom de queue en dur a plusieurs endroits | Constante `QUEUE_NAME` dans le Consumer |
| `message.getBytes()` sans encodage explicite | A corriger dans Producer : `message.getBytes("UTF-8")` |

---

## Limitations connues (normales a ce stade)

Ces limitations seront adressees dans les axes suivants :

| Limitation | Impact | Axe concerne |
|---|---|---|
| Exchange par defaut (`""`) | Pas de controle du routage | **Axe 3** - Types d'exchange |
| Queue non durable (`durable=false`) | Queue perdue si RabbitMQ redemarre | **Axe 4** - Persistance |
| Auto-ack (`autoAck=true`) | Message perdu si le consumer plante pendant le traitement | **Axe 4** - Acknowledgements |
| Un seul consumer | Pas de parallelisme du traitement | **Axe 5** - Competing consumers |
| Communication one-way | Le producer ne recoit pas de reponse | **Axe 5** - Request/Reply |

---

## Transition vers l'Axe 3

L'axe 2 valide la base : connexion, publication, consommation. L'axe 3 introduit les **4 types d'exchange** pour maitriser le routage des messages :

1. **Direct** - routage par correspondance exacte de la routing key
2. **Fanout** - broadcast a toutes les queues liees
3. **Topic** - routage par pattern matching (wildcards `*` et `#`)
4. **Headers** - routage par attributs du message

Pour chaque type, il faudra implementer un Producer et un Consumer dedies dans le package `exchange/`.
