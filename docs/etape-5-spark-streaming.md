# Étape 5 : taux d'erreur glissant avec Spark Structured Streaming

## Ce qui est en place

- Job spark/error_rate_stream.py : lit le topic Kafka nasa-logs, extrait
  l'horodatage et le code de statut, calcule le taux d'erreur 5xx sur des
  fenêtres glissantes et écrit un enregistrement JSON par fenêtre dans le
  topic error-rates.
- Service Docker Compose spark-error-rate (profil "jobs").
- Script scripts/reset-pipeline.sh : remet à zéro topics et checkpoint.

## Paramètres

| Paramètre | Valeur | Rôle |
|-----------|--------|------|
| Fenêtre | 5 minutes | période sur laquelle on calcule le taux |
| Glissement | 1 minute | fréquence de recalcul |
| Watermark | 10 minutes | retard maximal toléré |
| Seuil | 1 % | taux d'erreur déclenchant l'alerte |
| Minimum | 30 requêtes | volume minimal pour éviter les fausses alertes |
| Mode de sortie | append | une ligne par fenêtre finalisée |

Les fenêtres sont calculées en UTC (les logs sont en heure locale -0400).

## Format du topic error-rates

    {"window_start":"1995-07-03T14:48:00.000Z","window_end":"1995-07-03T14:53:00.000Z",
     "total":195,"errors_5xx":20,"error_rate":0.1026,"alert":true}

## Résultats

- Fenêtres produites : $NB
- Fenêtres en alerte : $NA
- Vérification : pour la fenêtre 01/07/1995 04:05 à 04:10 UTC, Spark donne 267
  requêtes, et le comptage direct dans le fichier brut donne aussi 267.
- Les alertes se concentrent le 3 juillet 1995 entre 14:46 et 14:55 UTC :
  20 erreurs 5xx en une minute environ, suivies d'un effondrement du trafic
  (de 315 à 47 requêtes par fenêtre). C'est un seul incident vu par plusieurs
  fenêtres qui se chevauchent.

## Observations

- Un incident déclenche plusieurs alertes consécutives à cause du
  chevauchement des fenêtres : à regrouper dans l'étape Kibana.
- Les messages "Current batch is falling behind" apparaissent pendant le
  rattrapage de l'historique (lots de 100000 lignes) et disparaissent en
  mode direct.
- Un watermark trop petit abandonnerait silencieusement des lignes en retard ;
  10 minutes ont donné des comptes identiques au comptage direct.
- Les 10 dernières minutes de données ne sont jamais émises (la fenêtre n'est
  finalisée qu'une fois le watermark dépassé).

## Captures

Lancement du job :

![Lancement du job](images/etape5-lancement-job-spark.png)

Démarrage de Spark :

![Démarrage Spark](images/etape5-spark-demarrage.png)

Premières fenêtres calculées (Batch 0 vide, Batch 1 rempli) :

![Fenêtres dans la console](images/etape5-console-fenetres.png)

Vérification d'une fenêtre (Spark contre grep) :

![Vérification](images/etape5-verification-fenetre.png)

Les alertes du 3 juillet 1995 :

![Alertes](images/etape5-alertes-kafka.png)

Démonstration en direct (rejeu de l'incident à 100 lignes par seconde) :

![Démo en direct](images/etape5-demo-direct.png)

## Pour l'étape 6 (relais)

- Source : topic Kafka error-rates (JSON ci-dessus), depuis un conteneur :
  kafka:29092.
- Le champ window_start peut servir d'identifiant de document, pour éviter
  les doublons lors de l'indexation.
- Le topic error-rates ne contient que les métriques. Pour la recherche de
  logs a posteriori, il faudra aussi indexer les lignes brutes (topic nasa-logs
  ou archive HDFS /logs/nasa/raw).
- Les horodatages sont en UTC.
