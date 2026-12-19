# Projet 17 : Pipeline de logs applicatifs et détection d'incidents

Projet du module Architecture Big Data, Master 2 DevOps & Cloud Computing,
Faculté Polydisciplinaire de Larache, Université Abdelmalek Essaadi.

## Résumé

Un pipeline qui rejoue les NASA HTTP Server Logs (juillet et août 1995,
3,46 millions de requêtes) comme un flux continu, détecte les pics d'erreurs
5xx en quasi-temps réel, archive les logs bruts et les indexe pour une
recherche a posteriori.

## Équipe

- Hajar El Bachiri
- Keltouma Achguer
- Mohamed El Amine Houmada

La répartition détaillée est dans docs/bilan.md.

## Architecture

```mermaid
flowchart LR
  A["Logs NASA (fichiers)"] --> B["Producteur Python"]
  B --> C[("Kafka : nasa-logs")]
  C --> D["Spark : archivage"]
  D --> E[("HDFS")]
  C --> F["Spark Structured Streaming"]
  F --> G[("Kafka : error-rates")]
  G --> H["Indexeur des fenêtres"]
  C --> I["Indexeur des logs"]
  H --> J[("Elasticsearch")]
  I --> J
  J --> K["Kibana"]
```

Le détail de chaque composant est dans docs/architecture.md.

## Résultats

| Mesure | Valeur |
|--------|--------|
| Requêtes analysées | 3 461 612 |
| Fenêtres glissantes (5 min, glissement 1 min) | 81 802, vérifiées par recalcul direct |
| Incident principal | 3 juillet 1995 : 31 erreurs sur 371 requêtes |
| Cause retrouvée dans Elasticsearch | client 163.205.1.45, /cgi-bin/geturlstats.pl |

## Structure du dépôt

    data/            logs NASA (non versionnés, à télécharger)
    samples/         échantillon de 1000 lignes
    producer/        producteur Kafka (rejeu, option --round-robin)
    indexer/         indexeurs Kafka vers Elasticsearch
    spark/           jobs Spark (archivage, taux d'erreur glissant)
    elasticsearch/   mappings, création des index, vérification
    kibana/          data views, tableau de bord exporté, règles d'alerte
    docs/            documentation de chaque étape et captures d'écran
    scripts/         démarrage, remise à zéro, vérification des fenêtres

## Prérequis

Docker Desktop, WSL/Ubuntu, Python 3 et environ 10 Go de mémoire pour WSL
(voir docs/etape-6-elasticsearch.md pour les besoins d'Elasticsearch).

## Données

Source : NASA HTTP Server Logs (juillet et août 1995). Les fichiers ne sont
pas versionnés. Chaque membre doit les télécharger :

    cd data
    curl -O ftp://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz
    curl -O ftp://ita.ee.lbl.gov/traces/NASA_access_log_Aug95.gz
    gunzip -k NASA_access_log_Jul95.gz NASA_access_log_Aug95.gz

## Démarrage rapide

    ./scripts/demarrer.sh
    ./scripts/reset-pipeline.sh --archive
    python3 -m venv .venv && source .venv/bin/activate
    pip install -r producer/requirements.txt -r indexer/requirements.txt
    python producer/producer.py data/NASA_access_log_Jul95 data/NASA_access_log_Aug95 --rate 0 --round-robin 3
    docker compose run --rm spark-archiver
    docker compose run --rm spark-error-rate
    ./elasticsearch/create-index.sh
    python indexer/index_windows.py
    python indexer/index_logs.py
    ./elasticsearch/verifier-index.sh
    ./kibana/create-data-views.sh
    curl -s -X POST 'localhost:5601/api/saved_objects/_import?overwrite=true' -H 'kbn-xsrf: true' --form file=@kibana/tableau-de-bord.ndjson

Le job Spark de taux d'erreur se termine avec Ctrl+C une fois que les lots
affichés sont vides. Kibana est ensuite disponible sur http://localhost:5601.

Points d'attention :

- Toujours rejouer l'historique avec --round-robin 3.
- Arrêter les services avec "docker compose stop". Ne jamais utiliser
  "docker compose down -v" : il supprime les données de Kafka, HDFS et Elasticsearch.

## Documentation

- docs/exploration.md : exploration des logs NASA
- docs/etape-3-kafka.md : Kafka et producteur
- docs/etape-4-hdfs.md : archivage brut dans HDFS
- docs/etape-5-spark-streaming.md : taux d'erreur glissant et validation
- docs/seuils-alerte.md : choix du seuil d'alerte
- docs/etape-6-elasticsearch.md : indexation et recherche
- docs/etape-7-kibana.md : tableau de bord et alertes
- docs/architecture.md : schéma et rôle des composants
- docs/bilan.md : résultats, leçons, limites et améliorations

## Avancement

- [x] Étape 1 : environnement et dépôt
- [x] Étape 2 : exploration des données
- [x] Étape 3 : Kafka et producteur
- [x] Étape 4 : archivage HDFS
- [x] Étape 5 : Spark Structured Streaming
- [x] Étape 6 : Elasticsearch
- [x] Étape 7 : Kibana et alerte
- [x] Étape 8 : documentation finale