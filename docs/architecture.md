# Architecture

```mermaid
flowchart LR
  A["Logs NASA (fichiers)"] --> B["Producteur Python (round-robin)"]
  B --> C[("Kafka : nasa-logs, 3 partitions")]
  C --> D["Spark : archivage"]
  D --> E[("HDFS : date= / hour=")]
  C --> F["Spark Structured Streaming : fenêtres de 5 min"]
  F --> G[("Kafka : error-rates")]
  G --> H["Indexeur des fenêtres"]
  C --> I["Indexeur des logs"]
  H --> J[("Elasticsearch")]
  I --> J
  J --> K["Kibana : tableau de bord et alertes"]
```

## Rôle de chaque composant

| Composant | Rôle | Choix important |
|-----------|------|-----------------|
| Producteur | rejoue les fichiers comme un flux | option --round-robin : partitions alignées |
| Kafka | tampon et découplage | 3 partitions, une réplique (nœud unique) |
| Spark (archivage) | recopie le brut dans HDFS | partitionné par date et heure de l'événement |
| HDFS | archive durable | réplication 1, volumes nommés |
| Spark Structured Streaming | taux d'erreur glissant | fenêtre 5 min, glissement 1 min, watermark 10 min |
| Indexeurs | envoient vers Elasticsearch | identifiants stables : relance sans doublon |
| Elasticsearch | recherche a posteriori | mappings explicites |
| Kibana | visualisation et alertes | tableau de bord exporté comme du code |

## Flux de données

1. Les lignes de logs sont envoyées brutes dans nasa-logs.
2. Deux consommateurs indépendants lisent ce topic : l'archivage (vers HDFS)
   et le calcul des fenêtres (vers error-rates). Un troisième, l'indexeur des
   logs, alimente la recherche. Kafka conserve les messages : chacun lit à son rythme.
3. Les fenêtres sont indexées, affichées dans Kibana et surveillées par les règles.

## Garanties et vérifications

- Spark est comparé à un recalcul direct sur les fichiers bruts (81 802
  fenêtres attendues et produites).
- Elasticsearch est comparé à Spark et à awk (30 alertes, 106 erreurs 5xx).
- Les indexeurs sont idempotents.