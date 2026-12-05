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
relançable sans effet de bord). Calcule ensuite les agrégats qui répondent à
la question (par mode, indice de surreprésentation, par heure, luminosité et
type d'intersection) dans processed/final/agregats/<nom>/, et écrit le tout
dans un rapport Markdown.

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


def agregats(df):
    """Agrégats qui répondent à la question de recherche (B3).

    - par_mode : usagers, tués, hospitalisés, KSI ; part du mode parmi les
      usagers impliqués, part parmi les KSI, et indice de surreprésentation
      = part KSI / part usagers (> 1 : le mode pèse plus dans les tués et
      blessés graves que dans les accidents) ; taux de KSI = KSI / usagers ;
    - par_vulnerable : même chose pour vulnérables (piétons, vélos, EDP, 2RM)
      contre non vulnérables ;
    - par_heure, par_lum, par_int : KSI selon la situation de l'accident.
    """
    tot = df.agg(F.count("*").alias("n"), F.sum("ksi").alias("ksi")).first()

    def base(cles):
        return (df.groupBy(*cles).agg(
                    F.count("*").alias("usagers"),
                    F.countDistinct("num_acc").alias("accidents"),
                    F.sum("tue").alias("tues"),
                    F.sum("hospitalise").alias("hospitalises"),
                    F.sum("ksi").alias("ksi"))
                .withColumn("part_usagers", F.col("usagers") / F.lit(tot["n"]))
                .withColumn("part_ksi", F.col("ksi") / F.lit(tot["ksi"]))
                .withColumn("indice_surrepresentation", F.col("part_ksi") / F.col("part_usagers"))
                .withColumn("taux_ksi", F.col("ksi") / F.col("usagers")))

    return {
        "par_mode": base(["mode", "mode_libelle", "vulnerable"]).orderBy(F.desc("ksi"), "mode"),
        "par_vulnerable": base(["vulnerable"]).orderBy(F.desc("vulnerable")),
        "par_heure": base(["heure"]).orderBy("heure"),
        "par_lum": base(["lum", "lum_libelle"]).orderBy("lum"),
        "par_int": base(["int", "int_libelle"]).orderBy("int"),
    }


def journal_table(nom, lignes, cle):
    """Écrit un agrégat dans le journal sous forme de tableau Markdown."""
    log("")
    log(f"### {nom}")
    log("")
    log(f"| {cle} | Usagers | Accidents | Tués | Hosp. | KSI | Part usagers | Part KSI | Indice | Taux KSI |")
    log("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in lignes:
        lib = r[cle] if r[cle] is not None else "non renseigné"
        if cle == "vulnerable":
            lib = "Vulnérables (piétons, vélos, EDP, 2RM)" if r[cle] == 1 else "Non vulnérables"
        log(f"| {lib} | {r['usagers']} | {r['accidents']} | {r['tues']} | {r['hospitalises']} | {r['ksi']} | "
            f"{100 * r['part_usagers']:.1f} % | {100 * r['part_ksi']:.1f} % | "
            f"{r['indice_surrepresentation']:.2f} | {100 * r['taux_ksi']:.1f} % |")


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
    relu.printSchema()

    # B3 : agrégats, écrits à côté du dataset final
    tot = relu.agg(F.count("*"), F.sum("tue"), F.sum("hospitalise"), F.sum("ksi"),
                   F.countDistinct("num_acc")).first()
    log(f"Total : {tot[0]:,} usagers, {tot[4]:,} accidents, {tot[1]} tués, "
        f"{tot[2]} hospitalisés, {tot[3]} KSI")
    libelles = {"par_mode": "mode_libelle", "par_vulnerable": "vulnerable",
                "par_heure": "heure", "par_lum": "lum_libelle", "par_int": "int_libelle"}
    for nom, agg in agregats(relu).items():
        chemin = f"s3a://{config.FINAL_BUCKET}/{config.FINAL_PREFIX}/agregats/{nom}/"
        agg.coalesce(1).write.mode("overwrite").parquet(chemin)
        lignes = spark.read.parquet(chemin).collect()
        log(f"Écrit : agregats/{nom} ({len(lignes)} lignes) -> {chemin}")
        ordre = {"par_heure": "heure", "par_lum": "lum", "par_int": "int"}.get(nom)
        if ordre:
            lignes.sort(key=lambda r: (r[ordre] is None, r[ordre] or 0))
        else:
            lignes.sort(key=lambda r: -r["ksi"])
        journal_table(nom, lignes, libelles[nom])

    duree = time.time() - t0
    log("")
    log(f"Durée totale : {duree:.1f} s")
    os.makedirs(os.path.dirname(args.rapport) or ".", exist_ok=True)
    with open(args.rapport, "w", encoding="utf-8") as f:
        f.write("# Dataset final et agrégats (BAAC 2025, Paris)\n\n")
        f.write(f"Généré par `src/spark_final.py` le "
                f"{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}.\n\n")
        f.write("\n".join(l if l.startswith("|") or not l else l + "  " for l in lignes_rapport) + "\n")
    print(f"Rapport écrit : {args.rapport}")
    spark.stop()


if __name__ == "__main__":
    main()
