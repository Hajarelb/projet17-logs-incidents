# Exploration des données NASA

## Source

NASA HTTP Server Logs : deux mois de requêtes HTTP reçues par le serveur
web du NASA Kennedy Space Center (Floride), juillet et août 1995.
Format : Common Log Format (une ligne par requête).

## Volumétrie

| Fichier | Lignes (wc -l) |
|---------|----------------|
| NASA_access_log_Jul95 | 1 891 714 |
| NASA_access_log_Aug95 | 1 569 898 |
| Total | 3 461 612 |

Le fichier de juillet contient une ligne supplémentaire, tronquée et sans
retour à la ligne final (voir la section Qualité).

## Période

- Juillet : début le 01/Jul/1995 à 00:00:01 (fuseau -0400).
- Août : du 01/Aug/1995 à 00:00:01 au 31/Aug/1995 à 23:59:53 (fuseau -0400).
- D'après la page de description du jeu, des données manquent en août
  à cause de l'arrêt du serveur lors de l'ouragan Erin. La plage exacte
  est à vérifier dans le fichier.

## Format d'une ligne

    199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET /history/apollo/ HTTP/1.0" 200 6245

Champs : hôte, deux champs d'identité vides, horodatage, requête
(méthode, chemin, protocole), code de statut, taille en octets.

## Codes de statut (juillet)

| Statut | Nombre | Part |
|--------|--------|------|
| 200 | 1 701 534 | 89,95 % |
| 304 | 132 627 | 7,01 % |
| 302 | 46 573 | 2,46 % |
| 404 | 10 845 | 0,57 % |
| 500 | 62 | 0,003 % |
| 403 | 54 | 0,003 % |
| 501 | 14 | 0,0007 % |
| 400 | 5 | 0,0003 % |
| ligne tronquée | 1 | 0,00005 % |

## Erreurs serveur (5xx)

| Mois | Erreurs 5xx | Taux |
|------|-------------|------|
| Juillet | 76 (62 en 500 et 14 en 501) | environ 0,004 % |
| Août | 30 | environ 0,002 % |
| Total | 106 | environ 0,003 % |

## Trafic horaire

Le trafic suit un rythme jour/nuit marqué. Le 1er juillet, il varie
entre 1 343 requêtes (05h) et 3 671 requêtes (17h) par heure.
En moyenne, juillet compte environ 42 requêtes par minute.

## Qualité des données

- 1 ligne mal formée en juillet : la dernière ligne du fichier est
  tronquée (début de nom d'hôte seulement, sans retour à la ligne).
- Le champ des octets peut valoir "-" au lieu d'un nombre.
- La requête contient des espaces : le statut doit être extrait depuis
  la fin de la ligne ou avec une expression régulière.

## Constats pour la suite

- Les erreurs 5xx sont très rares (environ 0,003 %) : le seuil d'alerte
  devra être calibré à l'étape 5 à partir des données réelles.
- Avec environ 210 requêtes par fenêtre de 5 minutes, il faudra exiger
  un nombre minimum de requêtes avant de déclencher une alerte.
- Le parseur doit rejeter proprement les lignes mal formées.
- Le rythme jour/nuit justifie le partitionnement HDFS par heure.
