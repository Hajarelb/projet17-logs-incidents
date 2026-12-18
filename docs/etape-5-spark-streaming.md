# Étape 5 : taux d'erreur glissant avec Spark Structured Streaming

## Ce qui est en place

- Job spark/error_rate_stream.py : lit le topic Kafka nasa-logs, extrait
  l'horodatage et le code de statut, calcule le taux d'erreur 5xx sur des
  fenêtres glissantes et écrit un enregistrement JSON par fenêtre dans le
  topic error-rates.
- Service Docker Compose spark-error-rate (profil "jobs").
- scripts/reset-pipeline.sh : remet à zéro topics et checkpoint (attend la
  suppression effective des topics et vérifie le nombre de partitions).
- scripts/verifier_fenetres.py : compare les fenêtres de Spark avec un
  recalcul direct sur les logs bruts.
- Producteur : option --round-robin N (voir plus bas).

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

    {"window_start":"1995-08-15T19:00:00.000Z","window_end":"1995-08-15T19:05:00.000Z",
     "total":591,"errors_5xx":0,"error_rate":0.0,"alert":false}

## Un défaut trouvé et corrigé : l'alignement des partitions

Première exécution : 56 560 fenêtres produites, alors que 81 802 sont
attendues, soit environ 31 % de fenêtres manquantes (45 jours incomplets sur 62).
Les fenêtres produites étaient justes (591 requêtes le 15 août, comme le
comptage direct), mais des fenêtres entières n'existaient pas.

Cause : le producteur envoyait les lignes par gros blocs dans une même
partition (répartition initiale 179 / 666 / 155 sur l'échantillon de
l'étape 3, puis 1 303 413 / 992 723 / 1 165 477 sur le rejeu complet). Kafka ne
garantit l'ordre qu'à l'intérieur d'une partition, et Spark lit les
partitions à progression égale, sans les aligner sur le temps d'événement.
Les partitions avançaient donc à des heures différentes, et le watermark
(10 minutes) écartait sans message d'erreur les événements de la partition
en retard.

Correction : le producteur répartit les lignes à tour de rôle
(--round-robin 3). Chaque partition contient une ligne sur trois sur toute
la période, ce qui garde les trois partitions alignées et conserve le
parallélisme. La correction a éliminé le défaut, ce qui confirme la cause.

Conséquence sur l'analyse : les premières conclusions (taux d'erreur de
36 % et effondrement du trafic le 3 juillet, plateau du seuil entre 1 % et
5 %) étaient fausses, car calculées sur des totaux tronqués. Elles ont été
refaites sur les données complètes.

## Résultats après correction

| Contrôle | Résultat |
|----------|----------|
| Messages par partition (3 461 613 au total) | 1 153 871 dans chacune |
| Heures dans chaque partition | identiques (1 189, 1 188 et 1 188 messages pour le 1er juillet à 0 h) |
| Fenêtres attendues (recalcul sur les logs bruts) | 81 802 |
| Fenêtres produites par Spark | 81 802 |
| Fenêtres manquantes / totaux trop bas / incohérentes | 0 / 0 / 0 |
| Fenêtre du 01/07/1995 04:05 UTC | 267 (Spark) et 267 (comptage direct) |

Le rejeu des 3 461 613 lignes dans Kafka prend environ 12 secondes à débit libre.

## Incidents détectés (seuil de 1 %, minimum 30 requêtes)

Les alertes consécutives sont regroupées en incidents : deux fenêtres dont
les débuts sont séparés de moins de 5 minutes se chevauchent. La colonne
"Dernière fenêtre" donne le début de la dernière fenêtre en alerte.

| Début (UTC) | Dernière fenêtre | Fenêtres en alerte | Pire fenêtre |
|-------------|------------------|--------------------|--------------|
| 1995-07-03 14:46 | 14:55 | 10 | 31 erreurs sur 371 requêtes (8,4 %) |
| 1995-08-20 23:54 | 1995-08-21 00:04 | 10 | 4 erreurs sur 120 requêtes (3,3 %) |
| 1995-08-26 19:45 | 19:49 | 5 | 3 erreurs sur 136 requêtes (2,2 %) |
| 1995-08-26 19:58 | 20:02 | 5 | 2 erreurs sur 144 requêtes (1,4 %) |

Seul le premier incident est sérieux. Dans les fichiers bruts, l'heure locale
10 du 3 juillet 1995 concentre 53 erreurs 5xx, toutes émises par le client
163.205.1.45 qui redemande en boucle /cgi-bin/geturlstats.pl. Les trois autres
incidents ne comptent que 2 à 4 erreurs : ils franchissent le seuil de 1 %
parce que leurs fenêtres contiennent peu de requêtes (120 à 144). Piste
d'amélioration : exiger aussi un nombre minimal d'erreurs (par exemple 5).

## Observations

- Un incident déclenche plusieurs alertes consécutives à cause du
  chevauchement des fenêtres : à regrouper dans l'étape Kibana.
- Les messages "Current batch is falling behind" apparaissent pendant le
  rattrapage de l'historique (lots de 100 000 lignes) et disparaissent en
  mode direct.
- Un watermark trop petit écarte des lignes sans prévenir : il faut valider
  les comptes sur l'ensemble des fenêtres, pas sur une seule.
- Les 10 dernières minutes de données ne sont jamais émises (la fenêtre n'est
  finalisée qu'une fois le watermark dépassé).
- Interrompre un job PySpark avec Ctrl+C affiche une longue trace Py4J :
  c'est normal.

## Captures

Lancement du job :

![Lancement du job](images/etape5-lancement-job-spark.png)

Démarrage de Spark :

![Démarrage Spark](images/etape5-spark-demarrage.png)

Premières fenêtres calculées (Batch 0 vide, Batch 1 rempli) :

![Fenêtres dans la console](images/etape5-console-fenetres.png)

Contrôle d'une fenêtre (Spark et comptage direct) :

![Vérification d'une fenêtre](images/etape5-verification-fenetre.png)

Répartition round-robin sur l'échantillon de 1000 lignes (334, 333, 333) :

![Round-robin sur l'échantillon](images/etape5-round-robin-echantillon.png)

Rejeu complet : trois partitions de 1 153 871 messages :

![Offsets après rejeu](images/etape5-offsets-round-robin.png)

Heures rencontrées dans chaque partition (alignées) :

![Alignement des partitions](images/etape5-alignement-partitions.png)

Vérification complète : 81 802 fenêtres attendues et produites, aucune manquante :

![Vérification complète](images/etape5-verification-complete.png)

Incidents détectés après regroupement des alertes :

![Incidents détectés](images/etape5-incidents-detectes.png)

Démonstration en direct (rejeu d'un extrait contenant un incident) :

![Démo en direct](images/etape5-demo-direct.png)

## Pour l'étape 6 (relais)

- Source : topic Kafka error-rates (JSON ci-dessus), depuis un conteneur :
  kafka:29092.
- Le champ window_start peut servir d'identifiant de document, pour éviter
  les doublons lors de l'indexation.
- Le topic error-rates ne contient que les métriques. Pour la recherche de
  logs a posteriori (par exemple retrouver le client 163.205.1.45), il faudra
  aussi indexer les lignes brutes (topic nasa-logs ou archive HDFS).
- Les horodatages sont en UTC.
- Le topic nasa-logs a 3 partitions ; tout rejeu d'historique doit utiliser
  --round-robin 3.