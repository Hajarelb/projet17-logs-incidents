#!/usr/bin/env bash
# Crée les data views Kibana et règle l'affichage (fuseau UTC, plage de temps 1995).
KB=localhost:5601
JSON='Content-Type: application/json'

creer() {  # arguments : identifiant, index, champ de temps, nom affiché
  curl -s -X POST "$KB/api/data_views/data_view" \
    -H 'kbn-xsrf: true' -H "$JSON" \
    -d "{\"data_view\":{\"id\":\"$1\",\"title\":\"$2\",\"timeFieldName\":\"$3\",\"name\":\"$4\",\"allowNoIndex\":true},\"override\":true}" \
    > /dev/null && echo "data view $1 créée"
}

creer nasa-logs        nasa-logs        "@timestamp"  "Logs NASA"
creer nasa-error-rates nasa-error-rates window_start  "Fenêtres de taux d'erreur"
creer demo-error-rates demo-error-rates window_start  "Démo temps réel"

curl -s -X POST "$KB/api/kibana/settings" -H 'kbn-xsrf: true' -H "$JSON" \
  -d '{"changes":{"dateFormat:tz":"UTC","timepicker:timeDefaults":"{\"from\":\"1995-07-01T00:00:00.000Z\",\"to\":\"1995-09-02T00:00:00.000Z\"}"}}' \
  > /dev/null && echo "fuseau d'affichage UTC et plage de temps par défaut réglés"