#!/usr/bin/env python3
"""Producteur Kafka : rejoue des fichiers de logs NASA, ligne par ligne.

Les lignes sont envoyées brutes (non analysées) dans un topic Kafka,
à un rythme réglable, pour simuler un flux continu.
"""
import argparse
import os
import sys
import time
from itertools import islice

from confluent_kafka import Producer


def parse_args():
    parser = argparse.ArgumentParser(
        description="Rejoue des fichiers de logs dans un topic Kafka."
    )
    parser.add_argument("files", nargs="+", help="fichiers de logs à rejouer")
    parser.add_argument("--topic", default="nasa-logs", help="topic Kafka cible")
    parser.add_argument(
        "--bootstrap",
        default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        help="adresse du broker Kafka",
    )
    parser.add_argument(
        "--rate", type=int, default=1000,
        help="lignes par seconde (0 = pas de limite)",
    )
    parser.add_argument(
        "--limit", type=int, default=0,
        help="nombre maximum de lignes à envoyer (0 = tout)",
    )
    parser.add_argument(
        "--round-robin", type=int, default=0,
        help="nombre de partitions : répartit les lignes à tour de rôle (0 = désactivé)",
    )
    return parser.parse_args()


def read_lines(paths):
    """Lit les fichiers ligne par ligne, sans tout charger en mémoire."""
    for path in paths:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.rstrip("\r\n")
                if line:
                    yield line


def main():
    args = parse_args()
    producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 20})

    errors = 0

    def on_delivery(err, msg):
        nonlocal errors
        if err is not None:
            errors += 1
            print(f"Erreur d'envoi : {err}", file=sys.stderr)

    lines = islice(read_lines(args.files), args.limit or None)

    sent = 0
    in_window = 0
    window_start = time.monotonic()
    start = time.monotonic()

    for line in lines:
        while True:
            try:
                if args.round_robin:
                    producer.produce(
                        args.topic,
                        value=line.encode("utf-8"),
                        partition=sent % args.round_robin,
                        on_delivery=on_delivery,
                    )
                else:
                    producer.produce(
                        args.topic,
                        value=line.encode("utf-8"),
                        on_delivery=on_delivery,
                    )
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)
        sent += 1
        in_window += 1

        # Régulation du débit : une fenêtre de 1 seconde
        if args.rate and in_window >= args.rate:
            elapsed = time.monotonic() - window_start
            if elapsed < 1.0:
                time.sleep(1.0 - elapsed)
            window_start = time.monotonic()
            in_window = 0

        if sent % 10000 == 0:
            print(f"{sent} lignes envoyées...")

    producer.flush()
    duration = time.monotonic() - start
    print(f"Terminé : {sent} lignes envoyées en {duration:.1f} s, "
          f"{errors} erreur(s).")


if __name__ == "__main__":
    main()