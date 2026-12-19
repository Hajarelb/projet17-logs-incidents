#!/usr/bin/env python3
"""Indexe les fenêtres du topic Kafka error-rates dans Elasticsearch.

Identifiant du document = window_start : relancer l'indexeur écrase les
documents existants au lieu de les dupliquer.
Sans --follow, le programme s'arrête quand le topic reste vide pendant
--idle secondes.
"""
import argparse
import json
import time

from confluent_kafka import Consumer
from elasticsearch import Elasticsearch, helpers


def parse_args():
    p = argparse.ArgumentParser(description="Kafka error-rates -> Elasticsearch")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="error-rates")
    p.add_argument("--es", default="http://localhost:9200")
    p.add_argument("--index", default="nasa-error-rates")
    p.add_argument("--group", default=None,
                   help="groupe Kafka (défaut : nouveau groupe, relit tout le topic)")
    p.add_argument("--idle", type=int, default=15,
                   help="arrêt après N secondes sans message")
    p.add_argument("--follow", action="store_true",
                   help="continue indéfiniment (mode direct)")
    return p.parse_args()


def main():
    args = parse_args()
    es = Elasticsearch(args.es, request_timeout=60)
    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group or f"es-windows-{int(time.time())}",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([args.topic])

    total, erreurs = 0, 0
    derniere_activite = time.monotonic()
    try:
        while True:
            messages = [m for m in consumer.consume(num_messages=1000, timeout=1.0)
                        if m.error() is None]
            if not messages:
                if not args.follow and time.monotonic() - derniere_activite > args.idle:
                    break
                continue
            derniere_activite = time.monotonic()

            actions = []
            for m in messages:
                doc = json.loads(m.value())
                actions.append({
                    "_index": args.index,
                    "_id": doc["window_start"],
                    "_source": doc,
                })
            ok, echecs = helpers.bulk(es, actions, raise_on_error=False)
            total += ok
            erreurs += len(echecs)
            if echecs:
                print(echecs[0])
            print(f"{total} fenêtres indexées...", flush=True)
    finally:
        consumer.close()

    es.indices.refresh(index=args.index)
    print(f"Terminé : {total} documents indexés, {erreurs} erreur(s).")


if __name__ == "__main__":
    main()