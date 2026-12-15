#!/usr/bin/env bash
# Réinitialise le pipeline temps réel : topics Kafka et checkpoint du job de taux d'erreur.
# Option --archive : supprime aussi l'archive HDFS et son checkpoint (pour tout refaire).
cd "$(dirname "$0")/.."

if docker ps --format '{{.Names}}' | grep -q spark; then
  echo "ERREUR : un job Spark tourne encore. Arrêtez-le (Ctrl+C) puis relancez."
  exit 1
fi

KT="docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
topic_existe() { $KT --list 2>/dev/null | grep -qx "$1"; }

echo "== 1. Suppression des topics Kafka =="
for t in nasa-logs error-rates; do
  if topic_existe "$t"; then
    $KT --delete --topic "$t"
    for i in $(seq 1 30); do
      topic_existe "$t" || break
      sleep 2
    done
    if topic_existe "$t"; then
      echo "ERREUR : le topic $t existe toujours après 60 s"
      exit 1
    fi
    echo "topic $t supprimé"
  else
    echo "topic $t absent (rien à supprimer)"
  fi
done

echo "== 2. Création des topics =="
$KT --create --topic nasa-logs --partitions 3 --replication-factor 1
$KT --create --topic error-rates --partitions 1 --replication-factor 1

echo "== 3. Dossiers et checkpoint HDFS =="
docker exec namenode hdfs dfs -mkdir -p /logs/nasa/raw /checkpoints
docker exec namenode hdfs dfs -rm -r -f -skipTrash /checkpoints/error_rate_kafka > /dev/null
if [ "$1" = "--archive" ]; then
  echo "== 3b. Suppression de l'archive HDFS et de son checkpoint =="
  docker exec namenode hdfs dfs -rm -r -f -skipTrash /logs/nasa/raw /checkpoints/archive_raw > /dev/null
  docker exec namenode hdfs dfs -mkdir -p /logs/nasa/raw
fi
docker exec namenode hdfs dfs -chmod -R 777 /logs /checkpoints

echo "== 4. Vérification =="
$KT --describe --topic nasa-logs | head -n 1
$KT --describe --topic error-rates | head -n 1
echo "Pipeline réinitialisé."