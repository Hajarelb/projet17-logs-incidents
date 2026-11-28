# Projet 17 : Pipeline de logs applicatifs et détection d'incidents

Projet du module Architecture Big Data, Master 2 DevOps & Cloud Computing,
Faculté Polydisciplinaire de Larache.

## Objectif

Collecter des logs de serveur web en continu, détecter les incidents
(pics d'erreurs 5xx, trafic anormal) en quasi-temps réel, puis archiver
et indexer les logs pour une recherche a posteriori.

## Architecture

Logs NASA -> Kafka -> HDFS (archive, partitionné par heure)
                   -> Spark Structured Streaming -> Elasticsearch -> Kibana

## Données

NASA HTTP Server Logs (Kaggle). Les fichiers ne sont pas versionnés :
voir la section "Données" du README (à compléter à l'étape 2).

## Avancement

- [x] Étape 1 : environnement et dépôt
- [ ] Étape 2 : exploration des données
- [ ] Étape 3 : Kafka et producteur
- [ ] Étape 4 : archivage HDFS
- [ ] Étape 5 : Spark Structured Streaming
- [ ] Étape 6 : Elasticsearch
- [ ] Étape 7 : Kibana et alerte
- [ ] Étape 8 : documentation finale

## Auteur

Mohamed El Amine Houmada
Keltouma Achguer
Hajar El Bachiri

