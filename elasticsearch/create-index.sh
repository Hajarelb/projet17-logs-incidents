#!/usr/bin/env bash
# (Re)crée les index nasa-error-rates et nasa-logs avec leurs mappings.
cd "$(dirname "$0")/.."
for pair in "nasa-error-rates:error-rates-mapping.json" "nasa-logs:logs-mapping.json"; do
  index="${pair%%:*}"
  fichier="${pair##*:}"
  curl -s -X DELETE "localhost:9200/$index" > /dev/null
  echo -n "$index : "
  curl -s -X PUT "localhost:9200/$index" \
    -H 'Content-Type: application/json' \
    -d @"elasticsearch/$fichier"
  echo
done
