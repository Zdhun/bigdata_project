"""Extraction de l'extrait parisien des fichiers BAAC (ONISR, data.gouv.fr).

Télécharge les 4 fichiers nationaux de l'année, garde les accidents du
département choisi (Paris par défaut) et les lignes liées des 3 autres
tables, puis écrit les CSV et un manifest.json (URL, licence, date,
lignes, taille, sha256). Échoue si la taille totale sort de 1 à 5 Mo.

Idempotent : les fichiers nationaux déjà téléchargés ne sont pas
retéléchargés (sauf avec --force), et l'extrait est réécrit à l'identique.

Usage : python src/extract_paris.py [--force]
"""
import argparse
import csv
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timezone

import pandas as pd
import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import config  # noqa: E402


def sha256(chemin):
    h = hashlib.sha256()
    with open(chemin, "rb") as f:
        for bloc in iter(lambda: f.read(1 << 20), b""):
            h.update(bloc)
    return h.hexdigest()


def urls_annee(meta):
    """Associe chaque table à l'URL de son fichier pour l'année voulue."""
    urls = {}
    for res in meta["resources"]:
        nom = os.path.basename(res["url"].split("?")[0])
        for table in config.TABLES:
            attendu = f"{table}-{config.ANNEE}.csv"
            if attendu in (nom, res.get("title")):
                urls[table] = res["url"]
    manquantes = [t for t in config.TABLES if t not in urls]
    if manquantes:
        sys.exit(f"ERREUR : fichiers {config.ANNEE} introuvables sur data.gouv.fr : {manquantes}")
    return urls


def telecharger(url, chemin, force):
    if os.path.exists(chemin) and not force:
        print(f"  déjà présent, pas de nouveau téléchargement ({os.path.basename(chemin)})")
        return
    t0 = time.time()
    r = requests.get(url, timeout=300)
    r.raise_for_status()
    with open(chemin + ".part", "wb") as f:
        f.write(r.content)
    os.replace(chemin + ".part", chemin)
    print(f"  téléchargé : {len(r.content):,} octets en {time.time() - t0:.1f} s")


def lire_csv(chemin):
    """Lit tout en texte, sans interpréter les valeurs manquantes."""
    for enc in ("utf-8-sig", "latin-1"):
        try:
            df = pd.read_csv(chemin, sep=";", dtype=str, keep_default_na=False, encoding=enc)
            return df, enc
        except UnicodeDecodeError:
            continue
    sys.exit(f"ERREUR : encodage non reconnu pour {chemin}")


def cle(df):
    for nom in ("Num_Acc", "Accident_Id", "num_acc"):
        if nom in df.columns:
            return nom
    sys.exit(f"ERREUR : clé d'accident absente, colonnes = {list(df.columns)}")


def main():
    p = argparse.ArgumentParser(description="Extraction BAAC Paris")
    p.add_argument("--force", action="store_true", help="retélécharger les fichiers nationaux")
    args = p.parse_args()
    t_debut = time.time()

    dossier_nat = os.path.join(config.LOCAL_DATA, "national")
    dossier_raw = os.path.join(config.LOCAL_DATA, "raw")
    os.makedirs(dossier_nat, exist_ok=True)
    os.makedirs(dossier_raw, exist_ok=True)

    print(f"Métadonnées : {config.DATASET_API}")
    meta = requests.get(config.DATASET_API, timeout=60).json()
    urls = urls_annee(meta)

    tables, sources = {}, {}
    for table in config.TABLES:
        chemin = os.path.join(dossier_nat, f"{table}-{config.ANNEE}.csv")
        print(f"[{table}] {urls[table]}")
        telecharger(urls[table], chemin, args.force)
        df, enc = lire_csv(chemin)
        tables[table] = df
        sources[table] = {
            "url": urls[table],
            "date_telechargement": datetime.fromtimestamp(
                os.path.getmtime(chemin), timezone.utc).isoformat(timespec="seconds"),
            "encodage": enc,
            "lignes": len(df),
            "octets": os.path.getsize(chemin),
            "sha256": sha256(chemin),
        }
        print(f"  national : {len(df):,} lignes, {sources[table]['octets']:,} octets, encodage {enc}")

    caract = tables["caract"]
    accidents = set(caract.loc[caract["dep"].str.strip() == config.DEP, cle(caract)])
    print(f"Accidents du département {config.DEP} : {len(accidents):,} sur {len(caract):,}")
    if not accidents:
        sys.exit("ERREUR : aucun accident trouvé pour ce département")

    extrait, total = {}, 0
    for table, df in tables.items():
        garde = df[df[cle(df)].isin(accidents)]
        chemin = os.path.join(dossier_raw, f"{table}-{config.ANNEE}-paris.csv")
        garde.to_csv(chemin, sep=";", index=False, quoting=csv.QUOTE_ALL, encoding="utf-8")
        octets = os.path.getsize(chemin)
        total += octets
        extrait[table] = {
            "fichier": os.path.basename(chemin),
            "lignes_lues": len(df),
            "lignes_gardees": len(garde),
            "lignes_rejetees": len(df) - len(garde),
            "octets": octets,
            "sha256": sha256(chemin),
        }
        print(f"[{table}] gardées {len(garde):,} / {len(df):,} lignes -> "
              f"{extrait[table]['fichier']} ({octets:,} octets)")

    print(f"Taille totale de l'extrait : {total:,} octets ({total / 1e6:.2f} Mo)")
    if not config.MIN_OCTETS <= total <= config.MAX_OCTETS:
        sys.exit(f"ERREUR : taille hors limite ({config.MIN_OCTETS:,} à {config.MAX_OCTETS:,} octets)")
    print("Contrôle de taille 1–5 Mo : OK")

    manifest = {
        "jeu_de_donnees": meta.get("title"),
        "page": meta.get("page"),
        "api": config.DATASET_API,
        "licence": meta.get("license"),
        "producteur": (meta.get("organization") or {}).get("name"),
        "annee": config.ANNEE,
        "filtre": f"caract.dep == '{config.DEP}', puis Num_Acc dans les 3 autres tables",
        "date_extraction": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "sources_nationales": sources,
        "extrait": extrait,
        "taille_totale_octets": total,
    }
    with open(os.path.join(dossier_raw, "manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)
    print(f"Manifest écrit : {os.path.join(dossier_raw, 'manifest.json')}")
    print(f"Durée : {time.time() - t_debut:.1f} s")


if __name__ == "__main__":
    main()
