#!/usr/bin/env bash
# Vérifie l'indexation : comptes, croisement avec Spark et recherche de l'incident.
ES=localhost:9200
H='Content-Type: application/json'
compte() { python3 -c "import sys, json; print(json.load(sys.stdin)['count'])"; }

curl -s -X POST "$ES/_refresh" > /dev/null

echo "== 1. Nombre de documents =="
echo -n "nasa-error-rates (attendu 81802)  : "; curl -s "$ES/nasa-error-rates/_count" | compte
echo -n "nasa-logs (attendu 3461612)       : "; curl -s "$ES/nasa-logs/_count" | compte

echo "== 2. Croisement avec Spark =="
echo -n "fenêtres en alerte (attendu 30)   : "
curl -s "$ES/nasa-error-rates/_count" -H "$H" \
  -d '{"query":{"term":{"alert":true}}}' | compte
echo -n "logs 5xx (attendu 106)            : "
curl -s "$ES/nasa-logs/_count" -H "$H" \
  -d '{"query":{"range":{"status":{"gte":500}}}}' | compte

echo "== 3. Qui a causé l'incident du 3 juillet (14h à 16h UTC, erreurs 5xx) ? =="
curl -s "$ES/nasa-logs/_search" -H "$H" -d '{
  "size": 0,
  "query": { "bool": { "filter": [
    { "range": { "status": { "gte": 500 } } },
    { "range": { "@timestamp": { "gte": "1995-07-03T14:00:00Z", "lt": "1995-07-03T16:00:00Z" } } }
  ] } },
  "aggs": {
    "par_hote":   { "terms": { "field": "host",   "size": 3 } },
    "par_chemin": { "terms": { "field": "path",   "size": 3 } }
  }
}' | python3 -c "
import sys, json
r = json.load(sys.stdin)['aggregations']
for nom in ('par_hote', 'par_chemin'):
    print(nom)
    for b in r[nom]['buckets']:
        print('  ', b['key'], b['doc_count'])
"