# Accidents de la route à Paris (2025) — Pipeline Big Data

## Auteurs
- MORIN Clément
- HOGOMMAT JULIEN

## Prérequis
- Un service **VS Code Python** Onyxia (testé avec 2 Go de RAM) : il fournit `aws` et les variables `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_S3_ENDPOINT`. Aucun identifiant n'est écrit dans le dépôt.
- `source src/setup_onyxia.sh` installe dans `~/work` Java 21 et un venv avec `requirements.txt` (PySpark 4.0.1, pandas, pyarrow, DuckDB). Le connecteur `hadoop-aws` est téléchargé par Spark au premier lancement.
- Accès Internet vers data.gouv.fr (téléchargement des fichiers nationaux).

## Dataset
- **Nom :** Bases de données annuelles des accidents corporels de la circulation routière (BAAC, ONISR) — année 2025, extrait Paris (dép. 75)
- **URL :** https://www.data.gouv.fr/fr/datasets/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2025/
- **Licence :** Licence Ouverte / Etalab 2.0
- **Date de téléchargement :** 30/11/2026 (fichiers nationaux 2025 ; URL, date et sha256 dans `manifest.json`)
- **Taille (extrait brut) :** 2,42 Mo pour les 4 CSV (3 681 accidents, 8 053 usagers, 6 302 véhicules, 6 135 lieux) ; fichiers nationaux : 34 Mo, d'où l'extrait Paris

## Problématique
En 2025 à Paris, quels modes de déplacement et quelles situations (heure, luminosité, intersection) concentrent les tués et blessés hospitalisés ? Les usagers vulnérables y sont-ils surreprésentés par rapport à leur part dans les accidents ?

## Chemins S3
- Brut : `s3://user-c-morin-ece/bigdata_project/raw/baac_2025_paris/` (4 CSV + `manifest.json`)
- Traité, nettoyage : `s3://user-c-morin-ece/bigdata_project/processed/clean/<table>/` (Parquet)
- Traité, dataset final : `s3://user-j-hogommat-ece/bigdata_project/processed/final/usagers_enrichis/` (Parquet)
- Chaque membre écrit dans son propre bucket Onyxia ; `user-c-morin-ece` est ouvert en lecture.

## Reproduction
_À compléter._
