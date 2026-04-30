"""
generate_data.py — Génère des données open data réalistes (>200 000 lignes)
Simule les validations IDFM et les incidents GTFS pour les tests.

Usage : python generate_data.py --out-dir /data/sources
"""

import argparse
import json
import random
import csv
import os
from datetime import date, timedelta

random.seed(42)

STATIONS = [
    ("ST001", "Châtelet – Les Halles", "METRO"),
    ("ST002", "Gare du Nord", "RER"),
    ("ST003", "Gare de Lyon", "RER"),
    ("ST004", "La Défense", "RER"),
    ("ST005", "Nation", "METRO"),
    ("ST006", "Montparnasse – Bienvenüe", "METRO"),
    ("ST007", "Saint-Lazare", "METRO"),
    ("ST008", "République", "METRO"),
    ("ST009", "Bastille", "METRO"),
    ("ST010", "Opéra", "METRO"),
    ("ST011", "Vincennes", "RER"),
    ("ST012", "Versailles Rive Gauche", "TRANSILIEN"),
    ("ST013", "Cergy", "RER"),
    ("ST014", "Massy – Palaiseau", "RER"),
    ("ST015", "Roissy CDG", "RER"),
    ("ST016", "Bobigny Pablo Picasso", "METRO"),
    ("ST017", "Créteil Préfecture", "METRO"),
    ("ST018", "Porte de Versailles", "METRO"),
    ("ST019", "Porte Maillot", "METRO"),
    ("ST020", "Invalides", "METRO"),
    ("ST021", "Denfert-Rochereau", "METRO"),
    ("ST022", "Châtillon – Montrouge", "METRO"),
    ("ST023", "Boulogne – Billancourt", "TRAM"),
    ("ST024", "Saint-Denis Université", "TRAM"),
    ("ST025", "Noisy-le-Grand", "RER"),
    ("ST026", "Pontoise", "TRANSILIEN"),
    ("ST027", "Évry – Courcouronnes", "TRANSILIEN"),
    ("ST028", "Melun", "TRANSILIEN"),
    ("ST029", "Provins", "TRANSILIEN"),
    ("ST030", "Rambouillet", "TRANSILIEN"),
    ("ST031", "Austerlitz", "METRO"),
    ("ST032", "Jussieu", "METRO"),
    ("ST033", "Place d'Italie", "METRO"),
    ("ST034", "Censier-Daubenton", "METRO"),
    ("ST035", "Bercy", "METRO"),
    ("ST036", "Bibliothèque François Mitterrand", "METRO"),
    ("ST037", "Oberkampf", "METRO"),
    ("ST038", "Père Lachaise", "METRO"),
    ("ST039", "Belleville", "METRO"),
    ("ST040", "Pyrénées", "METRO"),
    ("ST041", "Mairie du 15e", "BUS"),
    ("ST042", "Hôtel de Ville", "BUS"),
    ("ST043", "Palais Royal", "BUS"),
    ("ST044", "Tour Eiffel", "BUS"),
    ("ST045", "Arc de Triomphe", "BUS"),
]

TYPES_INCIDENTS = ["RETARD", "INTERRUPTION", "RALENTISSEMENT",
                   "TRAVAUX", "ACCIDENT", "GREVE"]


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--out-dir", default="data/sources", help="Répertoire de sortie")
    p.add_argument("--nb-days", default=180, type=int)
    return p.parse_args()


def _validations_for_station(station_id, nom, reseau, current_date):
    is_weekend = current_date.weekday() >= 5
    base = {"METRO": 4000, "RER": 6000, "BUS": 800,
            "TRAM": 1200, "TRANSILIEN": 2500}.get(reseau, 1000)
    rows = []
    for heure in range(5, 24):
        if heure in (8, 9):      factor = 2.4 if not is_weekend else 0.6
        elif heure in (17,18,19): factor = 2.2 if not is_weekend else 0.8
        elif heure in (12, 13):  factor = 1.3
        else:                    factor = 0.7
        noise = random.gauss(1.0, 0.15)
        nb    = max(0, int(base * factor * noise / 19))
        rows.append({"station_id": station_id, "nom_station": nom,
                     "reseau": reseau, "date": str(current_date),
                     "heure": heure, "nb_validations": nb})
    return rows


def generate_validations(out_dir, nb_days):
    path = os.path.join(out_dir, "validations_idfm.csv")
    os.makedirs(out_dir, exist_ok=True)
    fieldnames = ["station_id","nom_station","reseau","date","heure","nb_validations"]
    total = 0
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, delimiter=";")
        writer.writeheader()
        for day_offset in range(nb_days):
            current_date = date(2024, 1, 1) + timedelta(days=day_offset)
            for st_id, nom, reseau in STATIONS:
                rows = _validations_for_station(st_id, nom, reseau, current_date)
                writer.writerows(rows)
                total += len(rows)
    print(f"[CSV] {total} lignes générées → {path}")


def generate_incidents(out_dir, nb_days):
    path = os.path.join(out_dir, "incidents_gtfs.json")
    os.makedirs(out_dir, exist_ok=True)
    incidents = []
    for day_offset in range(nb_days):
        current_date = date(2024, 1, 1) + timedelta(days=day_offset)
        nb_inc = random.choices([0,1,2,3,4], weights=[0.60,0.20,0.10,0.07,0.03])[0]
        for _ in range(nb_inc):
            st_id, nom, reseau = random.choice(STATIONS)
            incidents.append({
                "incident_id":   f"INC-{len(incidents):06d}",
                "station_id":    st_id,
                "nom_station":   nom,
                "reseau":        reseau,
                "date_incident": str(current_date),
                "heure_debut":   random.randint(5, 22),
                "type_incident": random.choice(TYPES_INCIDENTS),
                "duree_min":     random.choice([5,10,15,20,30,45,60,90,120]),
                "severite":      random.randint(1, 5),
                "description":   f"Incident sur {reseau} à {nom}",
                "source":        "GTFS-RT",
                "metadata":      {"operator": "IDFM", "version": "2.0",
                                  "reported_by": random.choice(["RATP","SNCF","OPTILE"])}
            })
    with open(path, "w", encoding="utf-8") as f:
        json.dump(incidents, f, ensure_ascii=False, indent=2)
    print(f"[JSON] {len(incidents)} incidents → {path}")


if __name__ == "__main__":
    args = parse_args()
    print(f"Génération {args.nb_days} jours × {len(STATIONS)} stations...")
    generate_validations(args.out_dir, args.nb_days)
    generate_incidents(args.out_dir, args.nb_days)
    print("✓ Données générées avec succès")