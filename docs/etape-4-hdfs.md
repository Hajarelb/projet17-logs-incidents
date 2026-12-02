# Étape 4 : archivage brut dans HDFS

## Ce qui est en place

- HDFS : un NameNode et un DataNode (apache/hadoop:3.3.6), réplication 1
- Job Spark spark/archive_to_hdfs.py : lit le topic Kafka nasa-logs et
  écrit les lignes brutes dans HDFS
- Service Docker Compose spark-archiver (profil "jobs", lancé à la demande)
- Disposition : /logs/nasa/raw/date=AAAA-MM-JJ/hour=HH/
- Lignes illisibles : /logs/nasa/raw/date=invalide/hour=invalide/

## Adresses

- Interface web HDFS : http://localhost:9870
- Depuis un conteneur : hdfs://namenode:8020
- Kafka depuis un conteneur : kafka:29092

## Commandes utiles

    docker compose up -d
    docker compose run --rm spark-archiver
    docker exec namenode hdfs dfs -ls /logs/nasa/raw
    docker exec namenode bash -c "hdfs dfs -cat '/logs/nasa/raw/*/*/part-*' | wc -l"

## Points d'attention

- Le partitionnement utilise l'heure de l'événement (dans la ligne), pas l'heure d'arrivée.
- Le job utilise trigger availableNow : il s'arrête quand tout est archivé.
- Le checkpoint est dans HDFS (/checkpoints/archive_raw) : pour réarchiver
  depuis zéro, supprimer ce dossier ET /logs/nasa/raw.
- "docker compose down" supprime les conteneurs et donc les données HDFS
  (pas de volumes). Utiliser "docker compose stop" pour garder les données.
- Les droits 777 sur /logs et /checkpoints sont réservés à ce TP local.
