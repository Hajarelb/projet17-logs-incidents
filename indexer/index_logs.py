#!/usr/bin/env python3
"""Analyse les lignes brutes du topic nasa-logs et les indexe dans Elasticsearch.

Identifiant = partition-décalage Kafka : relancer l'indexeur ne crée pas de
doublons. Les lignes mal formées sont comptées et ignorées.
"""
import argparse
import re
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import Consumer
from elasticsearch import Elasticsearch, helpers

LOG_RE = re.compile(r'^(\S+) \S+ \S+ \[([^\]]+)\] "(.*)" (\d{3}) (\S+)$')
MOIS = {m: i for i, m in enumerate(
    ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
     "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"], 1)}


def parse_horodatage(texte):
    """'01/Jul/1995:00:00:01 -0400' -> datetime en UTC."""
    date, fuseau = texte.split(" ")
    jour, mois, reste = date.split("/")
    annee, heure, minute, seconde = reste.split(":")
    signe = -1 if fuseau[0] == "-" else 1
    decalage = signe * timedelta(hours=int(fuseau[1:3]), minutes=int(fuseau[3:5]))
    local = datetime(int(annee), MOIS[mois], int(jour), int(heure), int(minute),
                     int(seconde), tzinfo=timezone(decalage))
    return local.astimezone(timezone.utc)


def parse_ligne(ligne):
    """Retourne un dictionnaire prêt à indexer, ou None si la ligne est mal formée."""
    m = LOG_RE.match(ligne)
    if not m:
        return None
    hote, horodatage, requete, statut, octets = m.groups()
    try:
        instant = parse_horodatage(horodatage)
    except (ValueError, KeyError):
        return None
    parties = requete.split()
    methode = parties[0] if parties else ""
    if len(parties) >= 3:
        protocole, chemin = parties[-1], " ".join(parties[1:-1])
    elif len(parties) == 2:
        protocole, chemin = "", parties[1]
    else:
        protocole, chemin = "", ""
    doc = {
        "@timestamp": instant.isoformat(),
        "host": hote,
        "method": methode,
        "path": chemin,
        "protocol": protocole,
        "status": int(statut),
        "request": requete,
    }
    if octets.isdigit():
        doc["bytes"] = int(octets)
    return doc


def parse_args():
    p = argparse.ArgumentParser(description="Kafka nasa-logs -> Elasticsearch")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="nasa-logs")
    p.add_argument("--es", default="http://localhost:9200")
    p.add_argument("--index", default="nasa-logs")
    p.add_argument("--group", default=None)
    p.add_argument("--idle", type=int, default=15,
                   help="arrêt après N secondes sans message")
    p.add_argument("--follow", action="store_true",
                   help="continue indéfiniment (mode direct)")
    p.add_argument("--limit", type=int, default=0,
                   help="nombre maximum de messages à lire (0 = tout)")
    p.add_argument("--min-status", type=int, default=0,
                   help="n'indexe que les statuts >= N (ex. 400 pour un index léger)")
    return p.parse_args()


def main():
    args = parse_args()
    es = Elasticsearch(args.es, request_timeout=120)
    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group or f"es-logs-{int(time.time())}",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([args.topic])

    lus = indexes = rejetes = erreurs = lots = 0
    derniere_activite = time.monotonic()
    debut = time.monotonic()
    try:
        while True:
            messages = [m for m in consumer.consume(num_messages=5000, timeout=1.0)
                        if m.error() is None]
            if not messages:
                if not args.follow and time.monotonic() - derniere_activite > args.idle:
                    break
                continue
            derniere_activite = time.monotonic()

            actions = []
            for m in messages:
                lus += 1
                doc = parse_ligne(m.value().decode("utf-8", errors="replace"))
                if doc is None:
                    rejetes += 1
                    continue
                if doc["status"] < args.min_status:
                    continue
                actions.append({
                    "_index": args.index,
                    "_id": f"{m.partition()}-{m.offset()}",
                    "_source": doc,
                })
            if actions:
                ok, echecs = helpers.bulk(es, actions, chunk_size=5000,
                                          raise_on_error=False)
                indexes += ok
                erreurs += len(echecs)
                if echecs:
                    print(echecs[0])
            lots += 1
            if lots % 20 == 0:
                print(f"{lus} lus, {indexes} indexés, {rejetes} rejetés", flush=True)
            if args.limit and lus >= args.limit:
                break
    finally:
        consumer.close()

    es.indices.refresh(index=args.index)
    duree = time.monotonic() - debut
    print(f"Terminé en {duree:.0f} s : {lus} lus, {indexes} indexés, "
          f"{rejetes} rejetés, {erreurs} erreur(s).")


if __name__ == "__main__":
    main()