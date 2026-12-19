# Étape 6 : indexation dans Elasticsearch

## Ce qui est en place

- Service Elasticsearch 8.15.3 dans docker-compose.yml : nœud unique, sécurité
  désactivée (acceptable en TP local uniquement), tas de 1 Go, volume es-data.
- Deux index d'un shard et sans réplique (un seul nœud) : nasa-error-rates
  (fenêtres de taux d'erreur) et nasa-logs (logs analysés). Les mappings sont
  dans elasticsearch/*.json et créés par elasticsearch/create-index.sh.
- indexer/index_windows.py : lit le topic error-rates et indexe les fenêtres.
- indexer/index_logs.py : lit le topic nasa-logs, analyse chaque ligne et
  l'indexe.
- elasticsearch/verifier-index.sh : comptes, croisement avec Spark et
  recherche de la cause de l'incident.

## Choix de conception

| Choix | Raison |
|-------|--------|
| Identifiant = window_start (fenêtres) | indexation idempotente : relancer écrase au lieu de dupliquer |
| Identifiant = partition-offset (logs) | un message Kafka a toujours le même identifiant |
| Mapping explicite (keyword, text, date) | évite les types devinés : adresse analysée en mots, date prise pour du texte |
| 0 réplique | un seul nœud : une réplique laisserait l'index en "yellow" |
| refresh_interval 30 s sur nasa-logs | indexation massive plus rapide |
| Option --min-status | permet un index léger (erreurs seulement) si la machine manque de mémoire |
| Option --follow | l'indexeur tourne en continu pour la démonstration en direct |

Les horodatages sont convertis de l'heure locale des logs (-0400) vers UTC.

## Résultats

| Contrôle | Résultat |
|----------|----------|
| Fenêtres indexées | 81 802, 0 erreur |
| Fenêtres en alerte (alert = true) | 30, comme dans Spark |
| Logs indexés | 3 461 612 sur 3 461 613 messages (1 ligne tronquée rejetée) |
| Durée d'indexation des logs | 173 s (environ 20 000 documents par seconde) |
| Erreurs 5xx | 106, comme le comptage direct (76 en juillet, 30 en août) |
| Rejeu des deux indexeurs | nombres de documents inchangés (idempotence) |

## Retrouver la cause d'un incident

Agrégation sur les erreurs 5xx du 3 juillet 1995 entre 14 h et 16 h UTC :

| Regroupement | Résultat |
|--------------|----------|
| Par hôte | 163.205.1.45 : 53 erreurs |
| Par chemin | /cgi-bin/geturlstats.pl : 53 erreurs |

Les 53 erreurs viennent d'un seul client qui redemande en boucle un script
CGI défaillant. Le même nombre ressort du comptage direct sur les fichiers
bruts (heure locale 10), de Spark et d'Elasticsearch.

## Observations

- Une recherche renvoie "total : 10000, relation : gte" : Elasticsearch
  arrête de compter à 10000 résultats par défaut. Pour un nombre exact, on
  utilise _count.
- La seule ligne rejetée est la ligne tronquée en fin du fichier de juillet.
- Les index et leurs données sont dans le volume es-data : ils survivent à
  "docker compose stop" et "down", mais pas à "down -v".

## Captures

Elasticsearch démarré et cluster en bonne santé :

![Démarrage Elasticsearch](images/etape6-es-demarrage.png)

Index créés avec leur nombre de documents :

![Index créés](images/etape6-index-crees.png)

Indexation des fenêtres (81 802 documents, 30 alertes) :

![Indexation des fenêtres](images/etape6-indexation-fenetres.png)

Indexation des logs (3 461 612 documents en 173 s) :

![Indexation des logs](images/etape6-indexation-logs.png)

Vérification complète et recherche de l'incident :

![Vérification](images/etape6-verification.png)

## Pour l'étape 7

- Elasticsearch est joignable sur localhost:9200 depuis la machine, et sur
  elasticsearch:9200 depuis un autre conteneur du Compose.
- Champ de temps : window_start pour nasa-error-rates, @timestamp pour nasa-logs.
- Les données datent de 1995 : dans Kibana, il faut choisir une plage de temps
  absolue (1er juillet au 2 septembre 1995).