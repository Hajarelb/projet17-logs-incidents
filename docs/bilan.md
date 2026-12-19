# Bilan du projet

## Résultats

| Mesure | Valeur |
|--------|--------|
| Requêtes analysées | 3 461 612 (3 461 613 lignes, dont 1 tronquée) |
| Fenêtres glissantes calculées | 81 802, toutes vérifiées par recalcul direct |
| Incidents détectés (seuil 1 %) | 4, dont un sérieux |
| Incident principal | 3 juillet 1995, 31 erreurs sur 371 requêtes (8,4 %) |
| Cause retrouvée par la recherche | client 163.205.1.45, script /cgi-bin/geturlstats.pl, 53 erreurs |
| Rejeu complet dans Kafka | 11,7 s |
| Indexation des logs | 173 s |

## Ce que l'on a appris

1. Valider à plusieurs endroits : un contrôle sur une seule fenêtre au début du
   fichier était juste alors que 31 % des fenêtres manquaient.
2. Kafka n'ordonne qu'à l'intérieur d'une partition : le désalignement des
   partitions faisait écarter des données par le watermark, sans erreur.
   Le round-robin a corrigé le défaut en gardant le parallélisme.
3. Des conclusions tirées de données incomplètes sont fausses (fausse
   "chute du trafic", faux plateau de seuil) : elles ont été refaites.
4. Rendre les opérations rejouables : identifiants stables, scripts de remise
   à zéro, volumes nommés, tableau de bord exporté.
5. Un script qui masque ses erreurs est dangereux : la remise à zéro annonçait
   un succès alors qu'elle avait échoué.

## Limites

- Un seul nœud pour chaque service : pas de tolérance aux pannes réelle.
- Sécurité désactivée (Elasticsearch, Kibana) : acceptable en TP local seulement.
- Les logs sont rejoués : le temps réel est simulé, et le débit est accéléré.
- Les règles d'alerte utilisent une fenêtre d'évaluation de 20000 jours pour
  atteindre des données de 1995.
- Le seuil de 1 % laisse passer des incidents mineurs de 2 à 4 erreurs.

## Pistes d'amélioration

- Exiger un nombre minimal d'erreurs en plus du taux.
- Détecter aussi une chute ou un pic de trafic (comportements inhabituels).
- Regrouper les alertes consécutives en un seul incident.
- Passer à plusieurs brokers Kafka et à une réplication supérieure à 1.
- Activer l'authentification et le chiffrement des communications.
- Utiliser des secrets pour les clés plutôt que des valeurs dans le Compose.

## Répartition du travail

| Membre | Réalisations |
|--------|--------------|
| Hajar El Bachiri | environnement, exploration, Kafka, archivage HDFS, documentation finale |
| Keltouma Achguer | Spark Structured Streaming, vérification des fenêtres, tableau de bord et règles d'alerte |
| Mohamed El Amine | Elasticsearch, indexeurs, Kibana, architecture |