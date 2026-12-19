# Règles d'alerte Kibana

Deux règles de type "Elasticsearch query", exécutées toutes les minutes sur
l'index nasa-error-rates (champ de temps : window_start).

| Règle | Requête (Query DSL) | Seuil de déclenchement |
|-------|---------------------|------------------------|
| Avertissement | alert = true (taux d'erreur >= 1 %, au moins 30 requêtes) | plus de 0 document |
| Critique | alert = true et error_rate >= 0,05 | plus de 0 document |

Action : écriture d'un document (nom de la règle, message, date) dans l'index
nasa-alertes, uniquement au changement d'état de l'alerte.

Résultats attendus sur les données du projet : 30 fenêtres correspondent à la
règle d'avertissement et 9 à la règle critique (le seul incident au-dessus de
5 % est celui du 3 juillet 1995).

## Limite assumée

Une règle évalue normalement "les N dernières minutes". Les données datent de
1995, donc la fenêtre d'évaluation est réglée sur 20000 jours pour qu'elles
soient prises en compte. En production, on utiliserait une fenêtre de quelques
minutes, par exemple 5.

## Piste d'amélioration

Exiger aussi un nombre minimal d'erreurs (par exemple 5) pour écarter les trois
incidents mineurs de 2 à 4 erreurs (voir docs/seuils-alerte.md).