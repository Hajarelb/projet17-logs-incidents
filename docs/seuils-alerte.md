# Choix du seuil d'alerte

## Méthode

Pour chaque seuil testé, on compte les fenêtres (5 minutes, glissantes
d'1 minute) dont le taux d'erreur 5xx atteint le seuil, avec au moins
30 requêtes. Résultats calculés sur les 81 802 fenêtres du topic
error-rates, après vérification de leur exactitude.

## Sensibilité du seuil

| Seuil | Fenêtres en alerte |
|-------|--------------------|
| 0,5 % | 65 |
| 1 % | 30 |
| 2 % | 18 |
| 5 % | 9 |
| 10 % | 0 |
| 20 % | 0 |

## Lecture

- Le nombre d'alertes décroît régulièrement : il n'y a pas de plage de
  seuils où le résultat serait stable.
- Sous 1 %, 35 fenêtres supplémentaires se déclenchent : de petites rafales
  isolées, donc plus de bruit.
- Aucune fenêtre n'atteint 10 % : un niveau "critique" à 20 % n'aurait
  jamais sonné.
- Les 9 fenêtres au-dessus de 5 % correspondent aux épisodes les plus
  sévères.
  - Le seuil de 1 % regroupe 4 incidents, mais seul le premier dépasse 5 %
  (31 erreurs sur 371 requêtes) ; les trois autres comptent 2 à 4 erreurs.
- Un seuil minimal d'erreurs (par exemple 5) éliminerait ces trois incidents
  mineurs ; non implémenté à ce stade.

## Décision

- Niveau "avertissement" : 1 % avec au moins 30 requêtes (valeur du job).
- Niveau "critique" envisagé dans Kibana : 5 %.

## Historique de l'analyse

Une première analyse, faite alors que 31 % des fenêtres manquaient, donnait
5 alertes et concluait à tort à un plateau entre 1 % et 5 %. Les totaux
tronqués gonflaient les taux. Elle a été refaite après correction du
producteur : seule la version ci-dessus fait foi.