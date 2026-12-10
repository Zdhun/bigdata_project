"""Nettoyage Spark des 4 tables BAAC (extrait Paris).

Lecture des CSV bruts sur S3 (raw/), puis pour chaque table :
- noms de colonnes en minuscules, clé d'accident renommée en num_acc ;
- espaces en début et fin de valeur supprimés ;
- valeurs manquantes ('', 'N/A', 'NA', '-1') remplacées par null ;
- codes convertis en entiers, lat/long en double (virgule -> point) ;
- colonne heure (0 à 23) dérivée de hrmn ;
- coordonnées hors de Paris et années de naissance impossibles -> null ;
- doublons exacts supprimés.
Le nombre de lignes concernées par chaque problème est affiché, puis écrit
dans un rapport Markdown. Sortie : Parquet dans processed/clean/<table>/
(mode overwrite, donc relançable sans effet de bord).

Usage : python src/spark_clean.py [--rapport src/notes/qualite_comptes.md]
"""
import argparse
import os
import sys
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import config  # noqa: E402

MANQUANTS = ["", "N/A", "NA", "-1"]
COLS_TEXTE = {"id_vehicule", "id_usager", "num_veh", "dep", "com", "adr",
              "voie", "v2", "pr", "pr1", "hrmn", "actp"}
COLS_DECIMAL = {"lat", "long", "lartpc", "larrout"}
COLS_LONG = {"num_acc"}
# Emprise de Paris, bois de Boulogne et de Vincennes compris
LAT_MIN, LAT_MAX, LON_MIN, LON_MAX = 48.80, 48.92, 2.20, 2.48

comptes = []  # (table, problème, colonne, lignes, traitement)


def note(table, probleme, colonne, lignes, traitement):
    comptes.append((table, probleme, colonne, int(lignes), traitement))
    if lignes:
        print(f"  [{table}] {probleme} ({colonne}) : {lignes:,} lignes -> {traitement}")


def session():
    endpoint = config.S3_ENDPOINT
    if not endpoint.startswith("http"):
        endpoint = "https://" + endpoint
    b = (SparkSession.builder.appName("baac-clean")
         .master(os.environ.get("SPARK_MASTER", "local[1]"))
         .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "480m"))
         .config("spark.driver.extraJavaOptions", os.environ.get(
             "SPARK_DRIVER_JAVA_OPTIONS",  # 384m : 192m ne suffit plus avec Spark 4.3
             "-XX:MaxMetaspaceSize=384m -XX:ReservedCodeCacheSize=48m "
             "-XX:MaxDirectMemorySize=64m -XX:+UseSerialGC -Xss512k"))
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.ui.enabled", "false")
         .config("spark.jars.packages", f"org.apache.hadoop:hadoop-aws:{config.HADOOP_AWS_VERSION}")
         .config("spark.jars.ivy", config.IVY_DIR)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.hadoop.fs.s3a.endpoint", endpoint)
         .config("spark.hadoop.fs.s3a.endpoint.region", os.environ.get("AWS_DEFAULT_REGION", "us-east-1"))
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
         .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"]))
    if os.environ.get("AWS_SESSION_TOKEN"):
        b = (b.config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
              .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                      "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def lire(spark, table):
    chemin = f"s3a://{config.S3_BUCKET}/{config.RAW_PREFIX}/{table}-{config.ANNEE}-paris.csv"
    # multiLine : l'en-tête de vehicules contient un retour à la ligne entre guillemets
    df = (spark.read.option("header", True).option("sep", ";").option("quote", '"')
          .option("multiLine", True).option("encoding", "UTF-8").csv(chemin))
    for c in df.columns:
        if c != c.strip():
            note(table, "nom de colonne avec retour à la ligne", repr(c), 1, "nom nettoyé (en-tête)")
    df = df.toDF(*[c.strip().lower() for c in df.columns])
    if "accident_id" in df.columns:
        df = df.withColumnRenamed("accident_id", "num_acc")
    return df


def nettoyer(df, table):
    n = df.count()
    print(f"[{table}] {n:,} lignes lues, {len(df.columns)} colonnes")

    # 1. Doublons exacts
    doublons = n - df.distinct().count()
    note(table, "doublon exact", "toutes", doublons, "ligne supprimée")
    df = df.dropDuplicates()

    # 2. Valeurs manquantes, comptées par forme ('vide', 'N/A', '-1'...)
    df = df.select([F.trim(F.col(c)).alias(c) for c in df.columns])
    if "id_vehicule" in df.columns:
        nbsp = df.filter(F.col("id_vehicule").contains("\u00a0")).count()
        note(table, "espace insécable", "id_vehicule", nbsp, "remplacée par une espace simple")
        df = df.withColumn("id_vehicule", F.regexp_replace("id_vehicule", "\u00a0", " "))
    aggs = []
    for c in df.columns:
        aggs.append(F.sum(F.when(F.col(c).isNull() | (F.col(c) == ""), 1).otherwise(0)).alias(f"{c}||vide"))
        for tok in MANQUANTS[1:]:
            aggs.append(F.sum(F.when(F.col(c) == tok, 1).otherwise(0)).alias(f"{c}||{tok}"))
    for cle, val in df.agg(*aggs).first().asDict().items():
        col, tok = cle.split("||")
        if val:
            note(table, f"manquant codé « {tok} »", col, val, "null")
    df = df.select([F.when(F.col(c).isin(MANQUANTS[1:]) | (F.col(c) == ""), None)
                    .otherwise(F.col(c)).alias(c) for c in df.columns])

    # 3. Décimales écrites avec une virgule, et 4. typage des codes en entiers.
    # Les comptes sont faits en une seule agrégation, puis une seule projection.
    cibles = {}
    for c in df.columns:
        if c in COLS_DECIMAL:
            cibles[c] = F.expr(f"try_cast(replace(`{c}`, ',', '.') AS DOUBLE)")
        elif c not in COLS_TEXTE:
            cibles[c] = F.expr(f"try_cast(`{c}` AS {'BIGINT' if c in COLS_LONG else 'INT'})")
    aggs = [F.sum(F.when(F.col(c).contains(","), 1).otherwise(0)).alias(f"virgule||{c}")
            for c in cibles if c in COLS_DECIMAL]
    aggs += [F.sum(F.when(F.col(c).isNotNull() & e.isNull(), 1).otherwise(0)).alias(f"echec||{c}")
             for c, e in cibles.items()]
    for cle, val in df.agg(*aggs).first().asDict().items():
        quoi, c = cle.split("||")
        if quoi == "virgule":
            note(table, "virgule décimale", c, val, "remplacée par un point")
        else:
            note(table, "valeur non numérique", c, val, "null")
    df = df.select([cibles.get(c, F.col(c)).alias(c) for c in df.columns]).cache()

    # 5. Contrôles propres à chaque table
    if table == "caract":
        df = df.withColumn("heure", F.regexp_extract("hrmn", r"^(\d{1,2}):?(\d{2})$", 1))
        heure = F.expr("try_cast(heure AS INT)")
        df = df.withColumn("heure", F.when((heure >= 0) & (heure <= 23), heure))
        note(table, "heure illisible", "hrmn", df.filter(F.col("heure").isNull()).count(), "heure = null")
        hors = ~(F.col("lat").between(LAT_MIN, LAT_MAX) & F.col("long").between(LON_MIN, LON_MAX))
        n_hors = df.filter(F.col("lat").isNotNull() & F.col("long").isNotNull() & hors).count()
        note(table, "coordonnées hors de Paris", "lat/long", n_hors, "lat et long = null")
        df = (df.withColumn("lat_ok", F.col("lat").isNotNull() & F.col("long").isNotNull() & ~hors)
                .withColumn("lat", F.when(F.col("lat_ok"), F.col("lat")))
                .withColumn("long", F.when(F.col("lat_ok"), F.col("long")))
                .drop("lat_ok"))
        note(table, "clé en double", "num_acc", n - doublons - df.select("num_acc").distinct().count(),
             "signalé et conservé")
    if table == "usagers":
        impossible = F.col("an_nais").isNotNull() & ((F.col("an_nais") < 1900) | (F.col("an_nais") > int(config.ANNEE)))
        note(table, "année de naissance impossible", "an_nais", df.filter(impossible).count(), "null")
        df = df.withColumn("an_nais", F.when(~impossible, F.col("an_nais")))
        note(table, "clé en double", "id_usager",
             df.count() - df.select("id_usager").distinct().count(), "signalé et conservé")
    if table == "lieux":
        note(table, "plusieurs lieux pour un accident", "num_acc",
             df.count() - df.select("num_acc").distinct().count(), "signalé et conservé")
    if table == "vehicules":
        note(table, "clé en double", "num_acc + id_vehicule",
             df.count() - df.select("num_acc", "id_vehicule").distinct().count(), "signalé et conservé")
    return df


def orphelins(tables):
    acc = tables["caract"].select("num_acc")
    for t in ("lieux", "vehicules", "usagers"):
        n = tables[t].join(acc, "num_acc", "left_anti").count()
        note(t, "accident absent de caract", "num_acc", n, "signalé et conservé")
    veh = tables["vehicules"].select("num_acc", "id_vehicule")
    n = tables["usagers"].join(veh, ["num_acc", "id_vehicule"], "left_anti").count()
    note("usagers", "véhicule absent de vehicules", "id_vehicule", n, "signalé et conservé")


def ecrire_rapport(chemin, lignes_lues, lignes_ecrites, duree):
    os.makedirs(os.path.dirname(chemin) or ".", exist_ok=True)
    with open(chemin, "w", encoding="utf-8") as f:
        f.write("# Comptes de qualité des données (BAAC 2025, Paris)\n\n")
        f.write(f"Généré par `src/spark_clean.py` le "
                f"{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}, "
                f"en {duree:.0f} s.\n\n")
        f.write(f"Entrée : `s3://{config.S3_BUCKET}/{config.RAW_PREFIX}/`  \n")
        f.write(f"Sortie : `s3://{config.S3_BUCKET}/{config.CLEAN_PREFIX}/<table>/` (Parquet)\n\n")
        f.write("| Table | Lignes lues | Lignes écrites |\n|---|---:|---:|\n")
        for t in config.TABLES:
            f.write(f"| {t} | {lignes_lues[t]:,} | {lignes_ecrites[t]:,} |\n".replace(",", " "))
        f.write("\n| Table | Problème | Colonne | Lignes | Traitement |\n|---|---|---|---:|---|\n")
        for t, p, c, n, tr in comptes:
            if n:
                f.write(f"| {t} | {p} | `{c}` | {n:,} | {tr} |\n".replace(",", " "))
    print(f"Rapport écrit : {chemin}")


def main():
    p = argparse.ArgumentParser(description="Nettoyage Spark BAAC")
    p.add_argument("--rapport", default=os.path.join(os.path.dirname(__file__), "notes", "qualite_comptes.md"))
    args = p.parse_args()
    t0 = time.time()

    spark = session()
    print(f"Spark {spark.version}, master {spark.sparkContext.master}")
    tables, lus = {}, {}
    for t in config.TABLES:
        brut = lire(spark, t)
        lus[t] = brut.count()
        tables[t] = nettoyer(brut, t).cache()
    orphelins(tables)

    ecrits = {}
    for t, df in tables.items():
        sortie = f"s3a://{config.S3_BUCKET}/{config.CLEAN_PREFIX}/{t}/"
        df.coalesce(1).write.mode("overwrite").parquet(sortie)
        ecrits[t] = spark.read.parquet(sortie).count()
        print(f"[{t}] {ecrits[t]:,} lignes écrites ({lus[t] - ecrits[t]:,} supprimées) -> {sortie}")
    tables["caract"].printSchema()

    duree = time.time() - t0
    ecrire_rapport(args.rapport, lus, ecrits, duree)
    print(f"Durée totale : {duree:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()
