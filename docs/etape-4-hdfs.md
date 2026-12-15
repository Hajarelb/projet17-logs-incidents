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
- HDFS utilise deux volumes nommés (namenode-data et datanode-data) : les
  données survivent à "docker compose stop" et à "docker compose down".
  Seul "docker compose down -v" les supprime.
- Les droits 777 sur /logs et /checkpoints sont réservés à ce TP local.

## Résultats de validation

| Contrôle | Résultat |
|----------|----------|
| Messages dans Kafka (topic nasa-logs) | 3 461 613 |
| Lignes archivées dans HDFS | 3 461 613 |
| Ligne illisible | rangée dans date=invalide/hour=invalide (contenu : alyssa.p) |
| DataNodes actifs | 1 |
| Taille archivée | 366,64 Mo répartis en 1 720 blocs |

Les deux totaux sont identiques : l'archivage n'a ni perdu ni dupliqué de ligne.

## Observations

- Petits fichiers : 366,64 Mo pour 1 720 blocs, soit environ 0,2 Mo par bloc,
  très en dessous de la taille de bloc HDFS. C'est la conséquence du
  partitionnement horaire combiné aux lots. Sans gravité sur ce volume, mais
  à surveiller en production (chaque fichier consomme de la RAM du NameNode).
- Réplication : le premier rapport dfsadmin indiquait 1697 blocs
  sous-répliqués. Le conteneur Spark utilisait le facteur par défaut (3)
  au lieu du facteur 1 défini pour notre unique DataNode. Correction :
  hdfs dfs -setrep -R 1 sur les dossiers existants, et option
  spark.hadoop.dfs.replication=1 dans docker-compose.yml.

## Captures

Interface web du NameNode (Live Nodes = 1, Safemode off) :

![Vue d'ensemble HDFS](images/etape4-hdfs-webui-overview.png)

Informations sur le DataNode :

![DataNode](images/etape4-hdfs-datanode.png)

Arborescence partitionnée par date dans /logs/nasa/raw :

![Navigateur de fichiers HDFS](images/etape4-hdfs-navigateur-fichiers.png)

Comptage des lignes archivées dans HDFS (3 461 613) :

![Comptage HDFS](images/etape4-comptage-hdfs.png)

Ligne illisible isolée dans date=invalide :

![Ligne invalide](images/etape4-ligne-invalide.png)

Rapport dfsadmin après correction de la réplication :

![Rapport dfsadmin](images/etape4-rapport-dfsadmin.png)

## Pour l'étape 5 (relais)

- Kafka depuis un conteneur : kafka:29092, topic nasa-logs.
- HDFS depuis un conteneur : hdfs://namenode:8020 (droits 777 sur /logs et /checkpoints).
- Le service spark-archiver (profil "jobs") est un modèle : l'étape 5 peut
  ajouter un service du même type pour le job de taux d'erreur glissant.
- Utiliser un autre dossier de checkpoint que /checkpoints/archive_raw.
- Les logs sont des lignes brutes : le parsing des champs (statut, horodatage)
  reste à faire dans Spark.
