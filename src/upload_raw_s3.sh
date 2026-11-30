#!/usr/bin/env bash
# Envoie l'extrait parisien (4 CSV + manifest.json) vers
# s3://$S3_BUCKET/$S3_PREFIX/raw/baac_<année>_paris/ puis liste le résultat.
# Idempotent : "aws s3 sync" ne renvoie que les fichiers modifiés.
#
# Usage : bash src/upload_raw_s3.sh
set -euo pipefail

S3_BUCKET="${S3_BUCKET:-user-c-morin-ece}"
S3_PREFIX="${S3_PREFIX:-bigdata_project}"
BAAC_ANNEE="${BAAC_ANNEE:-2025}"
LOCAL_DATA="${LOCAL_DATA:-$HOME/work/data_baac}"
ENDPOINT="https://${AWS_S3_ENDPOINT:-s3.seaweedfs.adm.adaltas.cloud}"
SRC="$LOCAL_DATA/raw"
DEST="s3://$S3_BUCKET/$S3_PREFIX/raw/baac_${BAAC_ANNEE}_paris/"

if [ ! -f "$SRC/manifest.json" ]; then
  echo "ERREUR : $SRC/manifest.json absent, lancer d'abord python src/extract_paris.py" >&2
  exit 1
fi

echo "== Fichiers locaux ($SRC)"
du -b "$SRC"/*.csv "$SRC/manifest.json"
du -ch "$SRC"/*.csv | tail -1

echo "== Envoi vers $DEST"
aws s3 sync "$SRC" "$DEST" --endpoint-url "$ENDPOINT" \
  --exclude "*" --include "*.csv" --include "manifest.json"

echo "== Contenu de $DEST"
aws s3 ls "$DEST" --endpoint-url "$ENDPOINT" --recursive --human-readable --summarize
