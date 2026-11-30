"""Dataset final : une ligne par usager accidenté à Paris en 2025.

Lit les 4 tables nettoyées (Parquet, processed/clean/) et :
- relie chaque usager à son véhicule (num_acc + id_vehicule) et à son accident ;
- résume lieux en une ligne par accident (un accident peut avoir plusieurs
  lieux : les joindre tel quel dupliquerait des usagers) ;
- attribue le mode de déplacement (piéton si catu = 3, sinon le catv de son
  véhicule, via src/ref/catv_mode.csv) et l'indicateur KSI (grav 2 ou 3) ;
- ajoute les libellés des codes (src/ref/*.csv).
Contrôle que les jointures ne créent ni ne perdent aucun usager, affiche les
comptes, puis écrit processed/final/usagers_enrichis/ (Parquet, overwrite :
relançable sans effet de bord) et un rapport Markdown.

Usage : python src/spark_final.py [--rapport src/notes/final_comptes.md]
"""
import argparse
import csv
import os
import sys
import time
from datetime import datetime, timezone

from pyspark.sql import Row
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import config  # noqa: E402
from spark_clean import session  # noqa: E402  (même configuration Spark/S3)

REF_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ref")
ENTIERS = {"catv", "catu", "grav", "lum", "int", "atm", "vulnerable", "ksi", "ordre"}

lignes_rapport = []


def log(msg):
    print(msg)
    lignes_rapport.append(msg)


def ref(spark, nom):
    """Charge une table de correspondance (petit CSV versionné dans src/ref/)."""
    with open(os.path.join(REF_DIR, f"{nom}.csv"), encoding="utf-8") as f:
        lignes = list(csv.DictReader(f))
    lignes = [{k: (int(v) if k in ENTIERS else v) for k, v in l.items()} for l in lignes]
    return spark.createDataFrame([Row(**l) for l in lignes])


def lire_clean(spark, table):
    return spark.read.parquet(f"s3a://{config.S3_BUCKET}/{config.CLEAN_PREFIX}/{table}/")


def construire(spark):
    caract = lire_clean(spark, "caract")
    lieux = lire_clean(spark, "lieux")
    usagers = lire_clean(spark, "usagers")
    vehicules = lire_clean(spark, "vehicules")
    n_usagers = usagers.count()
    log(f"Entrée : caract {caract.count():,} | lieux {lieux.count():,} | "
        f"usagers {n_usagers:,} | vehicules {vehicules.count():,}")

    # Lieux : une ligne par accident (2 454 lieux en trop dans clean/)
    lieux_acc = lieux.groupBy("num_acc").agg(
        F.count("*").alias("nb_lieux"),
        F.min("catr").alias("catr"),          # plus petite valeur = route la plus importante
        F.max("vma").alias("vma_max"))

    # Véhicules : clé (num_acc, id_vehicule) supposée unique, on le vérifie
    veh = vehicules.select("num_acc", "id_vehicule", "catv", "motor")
    doublons = veh.count() - veh.select("num_acc", "id_vehicule").distinct().count()
    log(f"Véhicules en double sur (num_acc, id_vehicule) : {doublons}")
    veh = veh.dropDuplicates(["num_acc", "id_vehicule"])

    acc = caract.select("num_acc", "jour", "mois", "heure", "lum", "agg", "int", "atm",
                        "col", "com", "lat", "long")

    df = (usagers.select("num_acc", "id_usager", "id_vehicule", "num_veh", "place",
                         "catu", "grav", "sexe", "an_nais", "trajet", "secu1")
          .join(veh, ["num_acc", "id_vehicule"], "left")
          .join(acc, "num_acc", "left")
          .join(lieux_acc, "num_acc", "left"))

    sans_veh = df.filter(F.col("catv").isNull()).count()
    sans_acc = df.filter(F.col("heure").isNull() & F.col("lum").isNull()).count()
    log(f"Usagers sans véhicule retrouvé (ou catv null) : {sans_veh:,}")
    log(f"Usagers sans accident retrouvé dans caract : {sans_acc:,}")

    # Mode de déplacement : piéton prioritaire, sinon catv de son véhicule
    catv_mode = ref(spark, "catv_mode").select("catv", "mode", F.col("libelle").alias("catv_libelle"))
    df = df.join(F.broadcast(catv_mode), "catv", "left")
    pieton = F.coalesce(F.col("catu") == 3, F.lit(False))
    df = (df.withColumn("catv_tiers", F.when(pieton, F.col("catv")))
            .withColumn("mode", F.when(pieton, F.lit("pieton"))
                                 .when(F.col("mode").isNull(), F.lit("inconnu"))
                                 .otherwise(F.col("mode")))
            .withColumn("catv", F.when(~pieton, F.col("catv")))
            .withColumn("catv_libelle", F.when(~pieton, F.col("catv_libelle"))))
    codes_inconnus = df.filter(F.col("catv").isNotNull() & (F.col("mode") == "inconnu")).count()
    log(f"Codes catv absents de catv_mode.csv : {codes_inconnus}")

    # Libellés, KSI, âge
    modes = ref(spark, "modes").select("mode", "mode_libelle", "vulnerable")
    grav = ref(spark, "grav")
    df = (df.join(F.broadcast(modes), "mode", "left")
            .join(F.broadcast(grav), "grav", "left")
            .join(F.broadcast(ref(spark, "catu")), "catu", "left")
            .join(F.broadcast(ref(spark, "lum")), "lum", "left")
            .join(F.broadcast(ref(spark, "int")), "int", "left")
            .join(F.broadcast(ref(spark, "atm")), "atm", "left")
            .withColumn("ksi", F.coalesce(F.col("ksi"), F.lit(0)))
            .withColumn("tue", (F.col("grav") == 2).cast("int"))
            .withColumn("hospitalise", (F.col("grav") == 3).cast("int"))
            .withColumn("age", F.lit(int(config.ANNEE)) - F.col("an_nais")))

    colonnes = ["num_acc", "id_usager", "id_vehicule", "num_veh",
                "catu", "catu_libelle", "place", "sexe", "an_nais", "age", "trajet", "secu1",
                "grav", "grav_libelle", "ksi", "tue", "hospitalise",
                "mode", "mode_libelle", "vulnerable", "catv", "catv_libelle", "catv_tiers", "motor",
                "jour", "mois", "heure", "lum", "lum_libelle", "int", "int_libelle",
                "atm", "atm_libelle", "agg", "col", "com", "lat", "long",
                "nb_lieux", "catr", "vma_max"]
    df = df.select(*colonnes)

    n_final = df.count()
    log(f"Usagers en sortie : {n_final:,} (entrée {n_usagers:,})")
    if n_final != n_usagers:
        sys.exit(f"ERREUR : les jointures ont changé le nombre d'usagers ({n_usagers} -> {n_final})")
    return df


def apercu(df):
    """Comptes par mode : contrôle de cohérence (les agrégats complets sont à part)."""
    t = (df.groupBy("mode_libelle").agg(
            F.count("*").alias("usagers"), F.sum("tue").alias("tues"),
            F.sum("hospitalise").alias("hospitalises"), F.sum("ksi").alias("ksi"))
         .orderBy(F.desc("usagers")).collect())
    log("")
    log("| Mode | Usagers | Tués | Hospitalisés | KSI |")
    log("|---|---:|---:|---:|---:|")
    for r in t:
        log(f"| {r['mode_libelle']} | {r['usagers']:,} | {r['tues']} | {r['hospitalises']} | {r['ksi']} |"
            .replace(",", " "))
    tot = df.agg(F.count("*"), F.sum("tue"), F.sum("hospitalise"), F.sum("ksi")).first()
    log(f"| **Total** | {tot[0]:,} | {tot[1]} | {tot[2]} | {tot[3]} |".replace(",", " "))


def main():
    p = argparse.ArgumentParser(description="Dataset final BAAC : usagers enrichis")
    p.add_argument("--rapport", default=os.path.join(os.path.dirname(__file__), "notes", "final_comptes.md"))
    args = p.parse_args()
    t0 = time.time()

    spark = session()
    log(f"Spark {spark.version}, master {spark.sparkContext.master}")
    log(f"Entrée : s3a://{config.S3_BUCKET}/{config.CLEAN_PREFIX}/")
    df = construire(spark)  # pas de cache : service limité à 2 Go de RAM

    sortie = f"s3a://{config.FINAL_BUCKET}/{config.FINAL_PREFIX}/usagers_enrichis/"
    df.coalesce(1).write.mode("overwrite").parquet(sortie)
    relu = spark.read.parquet(sortie)
    log(f"Écrit : {relu.count():,} lignes, {len(relu.columns)} colonnes -> {sortie}")
    apercu(relu)
    relu.printSchema()

    duree = time.time() - t0
    log("")
    log(f"Durée totale : {duree:.1f} s")
    os.makedirs(os.path.dirname(args.rapport) or ".", exist_ok=True)
    with open(args.rapport, "w", encoding="utf-8") as f:
        f.write("# Dataset final `usagers_enrichis` (BAAC 2025, Paris)\n\n")
        f.write(f"Généré par `src/spark_final.py` le "
                f"{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}.\n\n")
        f.write("\n".join(l if l.startswith("|") or not l else l + "  " for l in lignes_rapport) + "\n")
    print(f"Rapport écrit : {args.rapport}")
    spark.stop()


if __name__ == "__main__":
    main()
