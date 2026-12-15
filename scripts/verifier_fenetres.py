#!/usr/bin/env python3
"""Compare les fenêtres produites par Spark avec un recalcul direct sur les logs bruts.

Usage : python3 scripts/verifier_fenetres.py [/tmp/fenetres.json]
Hypothèse : les logs sont en heure locale -0400, les fenêtres Spark en UTC.
"""
import collections
import json
import statistics
import sys
from datetime import datetime, timedelta

FICHIERS = ["data/NASA_access_log_Jul95", "data/NASA_access_log_Aug95"]
SPARK = sys.argv[1] if len(sys.argv) > 1 else "/tmp/fenetres.json"
MOIS = {m: i for i, m in enumerate(
    ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
     "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"], 1)}
DECALAGE = timedelta(hours=4)  # heure locale -0400 -> UTC

# 1. Requêtes par minute, comptées directement dans les fichiers bruts
par_minute_locale = collections.Counter()
for chemin in FICHIERS:
    with open(chemin, "rb") as f:
        for ligne in f:
            i = ligne.find(b"[")
            if i < 0 or ligne[i + 3:i + 4] != b"/":
                continue  # ligne mal formée
            par_minute_locale[ligne[i + 1:i + 18]] += 1  # ex. b"01/Jul/1995:00:00"

par_minute = {}
for cle, n in par_minute_locale.items():
    try:
        jour, mois, reste = cle.decode().split("/")
        annee, heure, minute = reste.split(":")
        t = datetime(int(annee), MOIS[mois], int(jour),
                     int(heure), int(minute)) + DECALAGE
    except (ValueError, KeyError):
        continue
    par_minute[t] = par_minute.get(t, 0) + n

# 2. Total attendu pour chaque fenêtre de 5 minutes (début = t, t-1, ... t-4)
attendu = collections.defaultdict(int)
for t, n in par_minute.items():
    for k in range(5):
        attendu[t - timedelta(minutes=k)] += n

# 3. Fenêtres produites par Spark
spark = {}
with open(SPARK) as f:
    for ligne in f:
        if ligne.startswith("{"):
            r = json.loads(ligne)
            debut = datetime.strptime(r["window_start"][:19], "%Y-%m-%dT%H:%M:%S")
            spark[debut] = r["total"]

derniere = max(spark)
attendu = {t: n for t, n in attendu.items() if t <= derniere}

manquantes = sorted(t for t in attendu if t not in spark)
trop_bas = [t for t in attendu if t in spark and spark[t] < attendu[t]]
incoherentes = [t for t in spark if t not in attendu or spark[t] > attendu[t]]

print(f"Fenêtres attendues             : {len(attendu)}")
print(f"Fenêtres produites par Spark   : {len(spark)}")
print(f"Fenêtres manquantes            : {len(manquantes)}")
print(f"Fenêtres au total trop bas     : {len(trop_bas)}")
print(f"Fenêtres incohérentes (à 0)    : {len(incoherentes)}")

# 4. Séries de fenêtres manquantes consécutives
series, debut, prec = [], None, None
for t in manquantes:
    if prec is not None and t - prec == timedelta(minutes=1):
        prec = t
        continue
    if debut is not None:
        series.append((debut, prec))
    debut = prec = t
if debut is not None:
    series.append((debut, prec))

if series:
    longueurs = [int((b - a).total_seconds() // 60) + 1 for a, b in series]
    print(f"\nSéries de fenêtres manquantes  : {len(series)}")
    print(f"Longueur médiane               : {statistics.median(longueurs):.0f} min")
    print(f"Longueur maximale              : {max(longueurs)} min")
    print("Les 8 plus longues :")
    plus_longues = sorted(zip(series, longueurs), key=lambda x: -x[1])[:8]
    for (a, b), n in plus_longues:
        print(f"  {a:%Y-%m-%d %H:%M} -> {b:%Y-%m-%d %H:%M} UTC : {n} min")