# Accidents de la route à Paris (2025) — Pipeline Big Data

## Auteurs
- MORIN Clément
- HOGOMMAT JULIEN

## Prérequis
_À compléter._

## Dataset
- **Nom :** Bases de données annuelles des accidents corporels de la circulation routière (BAAC, ONISR) — année 2025, extrait Paris (dép. 75)
- **URL :** https://www.data.gouv.fr/fr/datasets/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2025/
- **Licence :** Licence Ouverte / Etalab 2.0
- **Date de téléchargement :** _à compléter_
- **Taille (extrait brut) :** _à compléter_

## Problématique
En 2025 à Paris, quels modes de déplacement et quelles situations (heure, luminosité, intersection) concentrent les tués et blessés hospitalisés ? Les usagers vulnérables y sont-ils surreprésentés par rapport à leur part dans les accidents ?

## Chemins S3
- Brut : `s3://user-c-morin-ece/bigdata_project/raw/baac_2025_paris/` (4 CSV + `manifest.json`)
- Traité, nettoyage : `s3://user-c-morin-ece/bigdata_project/processed/clean/<table>/` (Parquet)
- Traité, dataset final : `s3://user-j-hogommat-ece/bigdata_project/processed/final/usagers_enrichis/` (Parquet)
- Chaque membre écrit dans son propre bucket Onyxia ; `user-c-morin-ece` est ouvert en lecture.

## Reproduction
_À compléter._
