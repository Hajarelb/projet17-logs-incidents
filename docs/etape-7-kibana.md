# Étape 7 : tableau de bord Kibana et alertes

## Ce qui est en place

- Service Kibana 8.15.3 dans docker-compose.yml (http://localhost:5601).
- kibana/create-data-views.sh : crée les data views (logs, fenêtres, démo) et règle
  l'affichage (fuseau UTC, plage de temps du 1er juillet au 2 septembre 1995).
- kibana/tableau-de-bord.ndjson : export du tableau de bord "Surveillance des
  logs NASA" (réimportable).
- kibana/regles-alerte.md : configuration des deux règles d'alerte.

## Tableau de bord

| Panneau | Contenu |
|---------|---------|
| Fenêtres en alerte | 30 |
| Requêtes analysées | 3 461 612 |
| Taux d'erreur maximal par heure | ligne, en pourcentage |
| Trafic par heure | barres |
| Erreurs 5xx par heure | barres, filtre status >= 500 |
| Codes HTTP | répartition en anneau |
| Clients responsables des erreurs 5xx | tableau : 163.205.1.45 en tête |
| Fenêtres en alerte (liste) | recherche enregistrée alert : true |

Import du tableau de bord sur une nouvelle installation :

    ./kibana/create-data-views.sh
    curl -s -X POST 'localhost:5601/api/saved_objects/_import?overwrite=true' -H 'kbn-xsrf: true' --form file=@kibana/tableau-de-bord.ndjson

## Règles d'alerte

Deux règles toutes les minutes sur nasa-error-rates : avertissement (taux >= 1 %)
et critique (taux >= 5 %). Chacune écrit un document dans l'index nasa-alertes.
Le détail et la limite de la fenêtre d'évaluation sont dans
kibana/regles-alerte.md.

## Démonstration de bout en bout

Rejeu de l'incident du 3 juillet 1995 à 100 lignes par seconde : Spark calcule
les fenêtres, l'indexeur (mode --follow) les envoie dans l'index demo-error-rates
et les alertes apparaissent dans Kibana pendant le rejeu.

## Captures

Page d'accueil de Kibana :

![Accueil de Kibana](images/etape7-kibana-accueil.png)

Data views :

![Data views](images/etape7-data-views.png)

Tableau de bord :

![Tableau de bord](images/etape7-dashboard.png)

Recherche de la cause de l'incident dans Discover :

![Incident dans Discover](images/etape7-discover-incident.png)

Règles d'alerte actives :

![Règles d'alerte](images/etape7-regles-alerte.png)

Documents écrits par les alertes dans nasa-alertes :

![Alertes indexées](images/etape7-alertes-indexees.png)

Démonstration de bout en bout :

![Démonstration en direct](images/etape7-demo-bout-en-bout.png)

## Observations

- Les heures s'affichent en UTC (réglage dateFormat:tz) ; sans lui, Kibana
  utilise le fuseau du navigateur.
- Les données datent de 1995 : la plage de temps par défaut est réglée sur
  l'été 1995, sinon les graphiques restent vides.
- Une même rafale d'erreurs produit plusieurs fenêtres en alerte ; l'alerte
  n'est exécutée qu'au changement d'état pour ne pas se répéter chaque minute.