#!/usr/bin/env bash
# Reprise du travail : démarre les services et vérifie leur état.
cd "$(dirname "$0")/.."

echo "== 1. Démarrage des services Docker =="
docker compose up -d

echo "== 2. Attente du DataNode HDFS (3 minutes maximum) =="
live=""
for i in $(seq 1 36); do
  live=$(docker exec namenode hdfs dfsadmin -report 2>/dev/null | grep -E "^Live datanodes" || true)
  echo "$live" | grep -q "(1)" && break
  sleep 5
done
if echo "$live" | grep -q "(1)"; then
  echo "OK : $live"
else
  echo "ATTENTION : aucun DataNode actif. Voir : docker logs datanode --tail 30"
fi

echo "== 3. Données =="
total=0
for i in $(seq 1 12); do
  total=$(docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 --topic nasa-logs 2>/dev/null \
    | awk -F: '{s+=$3} END {print s+0}')
  [ "${total:-0}" -gt 0 ] && break
  sleep 5
done
echo "Kafka (nasa-logs) : $total messages"
if docker exec namenode hdfs dfs -test -d /logs/nasa/raw 2>/dev/null; then
  echo "Archive HDFS : présente"
else
  echo "Archive HDFS : ABSENTE"
fi

echo "== 4. Environnement =="
echo "Branche  : $(git branch --show-current)"
echo "Identité : $(git config user.name) <$(git config user.email)>"
if [ -n "$VIRTUAL_ENV" ]; then
  echo "venv     : actif"
else
  echo "venv     : NON activé (source .venv/bin/activate)"
fi
