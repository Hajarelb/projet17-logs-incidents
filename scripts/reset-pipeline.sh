#!/usr/bin/env bash
# Réinitialise le pipeline temps réel : topics Kafka et checkpoint du job de taux d'erreur.
# Option --archive : supprime aussi l'archive HDFS et son checkpoint.
cd "$(dirname "$0")/.."
KT=/opt/kafka/bin/kafka-topics.sh

echo "== Suppression des topics Kafka =="
for t in nasa-logs error-rates; do
  docker exec kafka $KT --delete --topic $t --bootstrap-server localhost:9092 2>/dev/null || true
done
sleep 8

echo "== Recréation des topics =="
docker exec kafka $KT --create --topic nasa-logs --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka $KT --create --topic error-rates --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

echo "== Suppression du checkpoint du job de taux d'erreur =="
docker exec namenode hdfs dfs -rm -r -f -skipTrash /checkpoints/error_rate_kafka

if [ "$1" = "--archive" ]; then
  echo "== Suppression de l'archive HDFS et de son checkpoint =="
  docker exec namenode hdfs dfs -rm -r -f -skipTrash /logs/nasa/raw /checkpoints/archive_raw
  docker exec namenode hdfs dfs -mkdir -p /logs/nasa/raw
  docker exec namenode hdfs dfs -chmod -R 777 /logs /checkpoints
fi
echo "Pipeline réinitialisé."
