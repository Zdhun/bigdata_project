"""Configuration du pipeline, lue depuis les variables d'environnement.

Aucun identifiant n'est écrit ici : les accès S3 viennent des variables
AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN et
AWS_S3_ENDPOINT, déjà définies dans les services Onyxia.
"""
import os

# Source : BAAC (ONISR) sur data.gouv.fr, Licence Ouverte / Etalab 2.0
DATASET_ID = "53698f4ca3a729239d2036df"
DATASET_API = f"https://www.data.gouv.fr/api/1/datasets/{DATASET_ID}/"
ANNEE = os.environ.get("BAAC_ANNEE", "2025")
DEP = os.environ.get("BAAC_DEP", "75")
TABLES = ["caract", "lieux", "usagers", "vehicules"]

# Stockage
S3_BUCKET = os.environ.get("S3_BUCKET", "user-c-morin-ece")
S3_PREFIX = os.environ.get("S3_PREFIX", "bigdata_project").strip("/")
S3_ENDPOINT = os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")
RAW_PREFIX = f"{S3_PREFIX}/raw/baac_{ANNEE}_paris"
CLEAN_PREFIX = f"{S3_PREFIX}/processed/clean"

# Données locales (hors du dépôt Git)
LOCAL_DATA = os.environ.get("LOCAL_DATA", os.path.expanduser("~/work/data_baac"))

# Contrainte du sujet : données brutes entre 1 Mo et 5 Mo
MIN_OCTETS = 1 * 1024 * 1024
MAX_OCTETS = 5 * 1000 * 1000

# Connecteur S3 de Spark (doit correspondre à la version Hadoop de PySpark 4.0.1)
HADOOP_AWS_VERSION = os.environ.get("HADOOP_AWS_VERSION", "3.4.1")
IVY_DIR = os.environ.get("IVY_DIR", os.path.expanduser("~/work/.tools/ivy"))

# Dataset final (lot B) : lu depuis processed/clean/ ci-dessus, écrit dans le
# bucket du second membre (chacun n'écrit que dans son propre bucket Onyxia).
FINAL_BUCKET = os.environ.get("S3_FINAL_BUCKET", "user-j-hogommat-ece")
FINAL_PREFIX = f"{S3_PREFIX}/processed/final"
