# Projet 17 : Pipeline de logs applicatifs et détection d'incidents

Projet du module Architecture Big Data, Master 2 DevOps & Cloud Computing,
Faculté Polydisciplinaire de Larache, Université Abdelmalek Essaadi.

## Équipe

- Hajar El Bachiri
- Keltouma Achguer
- Mohamed El Amine Houmada

## Objectif

Collecter des logs de serveur web en continu, détecter les incidents
(pics d'erreurs 5xx, trafic anormal) en quasi-temps réel, puis archiver
et indexer les logs pour une recherche a posteriori.

## Architecture

    Logs NASA -> Kafka -> HDFS (archive brute, partitionnée par heure)
                       -> Spark Structured Streaming -> Elasticsearch -> Kibana

## Structure du dépôt

    data/            logs NASA (non versionnés, à télécharger)
    samples/         petit échantillon de 1000 lignes pour les tests
    producer/        producteur Kafka (rejeu des logs)
    indexer/         indexeurs Kafka vers Elasticsearch
    spark/           job Spark Structured Streaming
    elasticsearch/   configuration et index
    kibana/          export du tableau de bord
    docs/            documentation et captures d'écran
    scripts/         scripts utilitaires

## Données

Source : NASA HTTP Server Logs (juillet et août 1995), environ 3,46 millions
de lignes au total. Les fichiers ne sont pas versionnés (trop volumineux).
Chaque membre de l'équipe doit les télécharger :

    cd data
    curl -O ftp://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz
    curl -O ftp://ita.ee.lbl.gov/traces/NASA_access_log_Aug95.gz
    gunzip -k NASA_access_log_Jul95.gz NASA_access_log_Aug95.gz

Un échantillon de 1000 lignes est disponible dans samples/.
L'exploration complète est dans docs/exploration.md.

## Avancement

- [x] Étape 1 : environnement et dépôt
- [x] Étape 2 : exploration des données
- [x] Étape 3 : Kafka et producteur
- [x] Étape 4 : archivage HDFS
- [x] Étape 5 : Spark Structured Streaming
- [x] Étape 6 : Elasticsearch
- [x] Étape 7 : Kibana et alerte
- [ ] Étape 8 : documentation finale

## Démarrage rapide

Prérequis : Docker Desktop, WSL/Ubuntu, Python 3 et les logs NASA dans data/.

    ./scripts/demarrer.sh                   # démarre Docker et attend HDFS
    ./scripts/reset-pipeline.sh --archive   # crée les topics et les dossiers HDFS (première fois)
    python3 -m venv .venv && source .venv/bin/activate
    pip install -r producer/requirements.txt
    python producer/producer.py data/NASA_access_log_Jul95 data/NASA_access_log_Aug95 --rate 0 --round-robin 3
    docker compose run --rm spark-archiver      # archive brute dans HDFS
    docker compose run --rm spark-error-rate    # taux d'erreur glissant (Ctrl+C pour arrêter)

Contrôle des résultats :

    docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic error-rates --from-beginning --timeout-ms 15000 > data/fenetres.json 2>/dev/null
    python3 scripts/verifier_fenetres.py data/fenetres.json

Points d'attention :

- Toujours rejouer l'historique avec --round-robin 3, sinon les partitions
  Kafka se désalignent et des fenêtres sont perdues (voir docs/etape-5-spark-streaming.md).
- Arrêter les services avec "docker compose stop" ; ne jamais utiliser
  "docker compose down -v" (supprime les données Kafka et HDFS).

## Documentation

- docs/exploration.md : exploration des logs NASA
- docs/etape-3-kafka.md : Kafka et producteur
- docs/etape-4-hdfs.md : archivage brut dans HDFS
- docs/etape-5-spark-streaming.md : taux d'erreur glissant et validation
- docs/etape-6-elasticsearch.md : indexation dans Elasticsearch et recherche des logs
- docs/seuils-alerte.md : choix du seuil d'alerte
