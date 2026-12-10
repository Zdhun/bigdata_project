#!/usr/bin/env bash
# Prépare un service VS Code d'Onyxia (PySpark conseillé) pour le pipeline :
# Java 21 (JRE Temurin) et un venv avec PySpark, installés dans ~/work
# (volume persistant : l'installation survit au redémarrage du pod).
# Idempotent : ce qui est déjà installé n'est pas refait.
#
# Usage (depuis la racine du dépôt) : source src/setup_onyxia.sh

TOOLS="${TOOLS_DIR:-$HOME/work/.tools}"
VENV="${VENV_DIR:-$HOME/work/.venv}"
REQ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/requirements.txt"
mkdir -p "$TOOLS"

# "|| true" : sans Java déjà installé, ls échoue et, sous "set -euo pipefail"
# (hérité de run_pipeline.sh), le script s'arrêtait sans message.
JRE="$(ls -d "$TOOLS"/jdk-21*-jre 2>/dev/null | head -1 || true)"
if [ -z "$JRE" ]; then
  echo "Installation de Java 21 (Temurin JRE) dans $TOOLS"
  curl -sSL 'https://api.adoptium.net/v3/binary/latest/21/ga/linux/x64/jre/hotspot/normal/eclipse' \
    | tar xz -C "$TOOLS"
  JRE="$(ls -d "$TOOLS"/jdk-21*-jre | head -1)"
fi

if [ ! -x "$VENV/bin/python" ]; then
  echo "Création du venv $VENV"
  python -m venv --system-site-packages "$VENV"
fi
# Sur un service "VS Code PySpark", Spark est déjà fourni (/opt/spark) : on ne
# réinstalle pas PySpark, dont l'installation fait redémarrer le service.
if "$VENV/bin/python" -c "import pyspark" 2>/dev/null; then
  echo "PySpark déjà fourni par le service : installation des autres dépendances"
  grep -v -i '^pyspark' "$REQ" > "$TOOLS/requirements_sans_pyspark.txt"
  "$VENV/bin/pip" install -q --no-cache-dir -r "$TOOLS/requirements_sans_pyspark.txt"
else
  "$VENV/bin/pip" install -q --no-cache-dir -r "$REQ"
fi

export JAVA_HOME="$JRE"
export PATH="$VENV/bin:$JAVA_HOME/bin:$PATH"
echo "OK : $(java -version 2>&1 | head -1) | pyspark $(python -c 'import pyspark; print(pyspark.__version__)')"
