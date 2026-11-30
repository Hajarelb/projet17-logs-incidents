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
- [ ] Étape 4 : archivage HDFS
- [ ] Étape 5 : Spark Structured Streaming
- [ ] Étape 6 : Elasticsearch
- [ ] Étape 7 : Kibana et alerte
- [ ] Étape 8 : documentation finale

## Démarrage rapide

    docker compose up -d
    python3 -m venv .venv && source .venv/bin/activate
    pip install -r producer/requirements.txt
    python producer/producer.py samples/nasa_sample_1000.txt --rate 500

Voir docs/etape-3-kafka.md pour le détail.
