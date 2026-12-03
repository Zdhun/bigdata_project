#!/usr/bin/env bash
# Pipeline de bout en bout, relançable à partir de n'importe quelle étape.
#
#   extract  : src/extract_paris.py   data.gouv.fr -> extrait Paris local + manifest (1 à 5 Mo)
#   upload   : src/upload_raw_s3.sh   extrait -> s3://$S3_BUCKET/$S3_PREFIX/raw/
#   clean    : src/spark_clean.py     raw/ -> processed/clean/<table>/ (Parquet)
#   final    : src/spark_final.py     processed/clean/ -> processed/final/ (dataset final)
#   verify   : src/verify_duckdb.py   recalcul indépendant (lancé seulement s'il existe)
#
# Chaque étape est idempotente (pas de nouveau téléchargement, "aws s3 sync",
# écritures Parquet en mode overwrite) : en cas d'échec, corriger puis relancer
# avec --from <étape qui a échoué>. Un journal horodaté est écrit dans
# ~/work/logs/pipeline_<date>.log.
#
# Usage (depuis la racine du dépôt) :
#   bash src/run_pipeline.sh                 # tout
#   bash src/run_pipeline.sh --from clean    # reprise à partir du nettoyage
#   bash src/run_pipeline.sh --only upload   # une seule étape
set -euo pipefail

ETAPES=(extract upload clean final verify)
DEPART="extract"
SEULE=""
while [ $# -gt 0 ]; do
  case "$1" in
    --from) DEPART="$2"; shift 2 ;;
    --only) SEULE="$2"; shift 2 ;;
    -h|--help) sed -n '2,19p' "$0"; exit 0 ;;
    *) echo "Option inconnue : $1 (voir --help)" >&2; exit 2 ;;
  esac
done
for e in "$DEPART" ${SEULE:+"$SEULE"}; do
  [[ " ${ETAPES[*]} " == *" $e "* ]] || { echo "Étape inconnue : $e (${ETAPES[*]})" >&2; exit 2; }
done

RACINE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$RACINE"
LOGS="${LOGS_DIR:-$HOME/work/logs}"
mkdir -p "$LOGS"
JOURNAL="$LOGS/pipeline_$(date -u +%Y%m%dT%H%M%SZ).log"
exec > >(tee -a "$JOURNAL") 2>&1

# Java 21 + venv PySpark (idempotent)
# shellcheck disable=SC1091
source src/setup_onyxia.sh

for v in AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_S3_ENDPOINT; do
  [ -n "${!v:-}" ] || { echo "ERREUR : variable $v absente (voir README, Prérequis)" >&2; exit 1; }
done

lancer() {
  local etape="$1"; shift
  local t0=$SECONDS
  echo "===== [$etape] début $(date -u +%H:%M:%S) UTC : $*"
  if ! "$@"; then
    echo "===== [$etape] ÉCHEC après $((SECONDS - t0)) s."
    echo "Corriger puis relancer : bash src/run_pipeline.sh --from $etape"
    exit 1
  fi
  echo "===== [$etape] OK en $((SECONDS - t0)) s"
}

actif=0
for etape in "${ETAPES[@]}"; do
  [ "$etape" = "$DEPART" ] && actif=1
  [ -n "$SEULE" ] && { [ "$etape" = "$SEULE" ] && actif=1 || actif=0; }
  [ "$actif" = 1 ] || { echo "===== [$etape] ignorée"; continue; }
  case "$etape" in
    extract) lancer extract python src/extract_paris.py ;;
    upload)  lancer upload bash src/upload_raw_s3.sh ;;
    clean)   lancer clean python src/spark_clean.py ;;
    final)   lancer final python src/spark_final.py ;;
    verify)
      if [ -f src/verify_duckdb.py ]; then lancer verify python src/verify_duckdb.py
      else echo "===== [verify] src/verify_duckdb.py absent, étape ignorée"; fi ;;
  esac
done
echo "Pipeline terminé. Journal : $JOURNAL"
