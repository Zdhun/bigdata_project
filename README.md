# Accidents de la route à Paris (2025) — Pipeline Big Data

## Auteurs
- MORIN Clément
- HOGOMMAT JULIEN

## Prérequis
- Un service **VS Code PySpark** Onyxia avec **3 800 Mi de mémoire maximum** (onglet *Resources* au lancement ; avec 2 Go, Spark fait redémarrer le service). Le service fournit Spark 4.3, `aws` et les variables `aws` et les variables `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_S3_ENDPOINT`. Aucun identifiant n'est écrit dans le dépôt.
- `source src/setup_onyxia.sh` installe dans `~/work` Java 21 et un venv avec `requirements.txt` (pandas, pyarrow, DuckDB ; PySpark 4.0.1 seulement si le service n'en fournit pas). Le connecteur `hadoop-aws` est téléchargé par Spark au premier lancement.
- Accès Internet vers data.gouv.fr (téléchargement des fichiers nationaux).

## Dataset
- **Nom :** Bases de données annuelles des accidents corporels de la circulation routière (BAAC, ONISR) — année 2025, extrait Paris (dép. 75)
- **URL :** https://www.data.gouv.fr/fr/datasets/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2025/
- **Licence :** Licence Ouverte / Etalab 2.0
- **Date de téléchargement :** 30/11/2026 (fichiers nationaux 2025 ; URL, date et sha256 dans `manifest.json`)
- **Taille (extrait brut) :** 2,42 Mo pour les 4 CSV (3 681 accidents, 8 053 usagers, 6 302 véhicules, 6 135 lieux) ; fichiers nationaux : 34 Mo, d'où l'extrait Paris. Note : `vehicules-2025.csv` a été republié le 01/12/2026 (en-tête corrigé, même nombre de lignes)

## Problématique
En 2025 à Paris, quels modes de déplacement et quelles situations (heure, luminosité, intersection) concentrent les tués et blessés hospitalisés ? Les usagers vulnérables y sont-ils surreprésentés par rapport à leur part dans les accidents ?

## Chemins S3
- Brut : `s3://user-c-morin-ece/bigdata_project/raw/baac_2025_paris/` (4 CSV + `manifest.json`)
- Traité, nettoyage : `s3://user-c-morin-ece/bigdata_project/processed/clean/<table>/` (Parquet)
- Traité, dataset final : `s3://user-j-hogommat-ece/bigdata_project/processed/final/usagers_enrichis/` et `…/processed/final/agregats/<agrégat>/` (Parquet)
- Chaque membre écrit dans son propre bucket Onyxia ; les deux buckets sont lisibles par l'autre membre.

## Reproduction
Depuis un terminal du service Onyxia :
```bash
git clone https://github.com/Zdhun/bigdata_project && cd bigdata_project
export S3_BUCKET=<votre bucket> S3_FINAL_BUCKET=<votre bucket>   # sinon : buckets de l'équipe
bash src/run_pipeline.sh                 # extract -> upload -> clean -> final -> verify
```
- Étapes une à une : `python src/extract_paris.py` (contrôle 1–5 Mo, `--force` pour retélécharger) · `bash src/upload_raw_s3.sh` · `python src/spark_clean.py` (comptes qualité dans `src/notes/qualite_comptes.md`) · `python src/spark_final.py`.
- **Reprise après échec :** chaque étape est idempotente (pas de retéléchargement, `aws s3 sync`, Parquet en `overwrite`). Le script affiche l'étape en échec ; corriger puis `bash src/run_pipeline.sh --from <étape>` (ou `--only <étape>`). Journal : `~/work/logs/pipeline_*.log`.
- Jetons S3 expirés (`InvalidAccessKeyId`) : relancer le service ou réexporter les variables `AWS_*` depuis Onyxia (Mon compte → Connexion au stockage).
- Mesures stockage/nettoyage : `python src/bench_clean.py` → `src/notes/mesures.md`.
