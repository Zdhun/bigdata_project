"""Vérification indépendante des résultats (lot B, B4).

Recalcule les agrégats de la question de recherche avec un second moteur,
DuckDB, en repartant des CSV BRUTS de raw/ (et non des sorties de Spark) :
le nettoyage utile (valeurs manquantes, clés, heure), les jointures et le
mode de déplacement sont réécrits en SQL, indépendamment de spark_clean.py
et de spark_final.py. Seules les tables de correspondance src/ref/*.csv sont
partagées, puisqu'elles définissent les catégories.

Les agrégats obtenus sont ensuite comparés valeur par valeur à ceux écrits
par Spark dans processed/final/agregats/ : comptes égaux à l'unité près,
parts et indices à 1e-9 près. Le script affiche OK ou la liste des écarts,
écrit src/notes/verification_duckdb.md et sort en erreur s'il y a un écart.

Usage : python src/verify_duckdb.py [--rapport src/notes/verification_duckdb.md]
"""
import argparse
import os
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone

import duckdb
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import config  # noqa: E402

REF = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ref")
AGREGATS = {  # nom -> colonnes de regroupement (mêmes noms que côté Spark)
    "par_mode": ["mode", "mode_libelle", "vulnerable"],
    "par_vulnerable": ["vulnerable"],
    "par_heure": ["heure"],
    "par_lum": ["lum", "lum_libelle"],
    "par_int": ["int", "int_libelle"],
}
COMPTES = ["usagers", "accidents", "tues", "hospitalises", "ksi"]
RATIOS = ["part_usagers", "part_ksi", "indice_surrepresentation", "taux_ksi"]
TOLERANCE = 1e-9


def s3_copie(source, dest, recursif=False):
    endpoint = config.S3_ENDPOINT if config.S3_ENDPOINT.startswith("http") else "https://" + config.S3_ENDPOINT
    cmd = ["aws", "s3", "cp", source, dest, "--endpoint-url", endpoint, "--only-show-errors"]
    if recursif:
        cmd.append("--recursive")
    subprocess.run(cmd, check=True)


def lire_csv_brut(chemin):
    """Lecture brute, tout en texte. Les noms de colonnes sont normalisés
    (l'en-tête de vehicules contient un retour à la ligne)."""
    df = pd.read_csv(chemin, sep=";", dtype=str, keep_default_na=False, encoding="utf-8")
    df.columns = [c.strip().lower() for c in df.columns]
    return df.rename(columns={"accident_id": "num_acc"})


def charger(con, dossier):
    for t in config.TABLES:
        con.register(f"{t}_brut", lire_csv_brut(os.path.join(dossier, f"{t}-{config.ANNEE}-paris.csv")))
    for nom in ("catv_mode", "modes", "lum", "int"):
        con.execute(f"CREATE TABLE ref_{nom} AS SELECT * FROM read_csv('{REF}/{nom}.csv', header=true)")
    # Valeur manquante : vide, N/A, NA ou -1 (codes du PDF de description)
    con.execute("CREATE MACRO val(x) AS CASE WHEN trim(x) IN ('', 'N/A', 'NA', '-1') THEN NULL ELSE trim(x) END")
    # Clé véhicule : espaces et espaces insécables retirés des deux côtés
    con.execute(r"CREATE MACRO cle(x) AS regexp_replace(x, '[\s\x{00A0}]', '', 'g')")


def construire(con):
    con.execute(r"""
    CREATE TABLE base AS
    WITH u AS (SELECT DISTINCT * FROM usagers_brut),
    v AS (
        SELECT trim(num_acc) AS num_acc, cle(id_vehicule) AS k,
               any_value(TRY_CAST(val(catv) AS INTEGER)) AS catv
        FROM (SELECT DISTINCT * FROM vehicules_brut)
        GROUP BY 1, 2),
    c AS (
        SELECT trim(num_acc) AS num_acc,
               TRY_CAST(NULLIF(regexp_extract(trim(hrmn), '^(\d{1,2}):?(\d{2})$', 1), '') AS INTEGER) AS h,
               TRY_CAST(val(lum) AS INTEGER) AS lum,
               TRY_CAST(val("int") AS INTEGER) AS "int"
        FROM (SELECT DISTINCT * FROM caract_brut)),
    j AS (
        SELECT trim(u.num_acc) AS num_acc,
               TRY_CAST(val(u.catu) AS INTEGER) AS catu,
               TRY_CAST(val(u.grav) AS INTEGER) AS grav,
               v.catv, c.h, c.lum, c."int"
        FROM u
        LEFT JOIN v ON v.num_acc = trim(u.num_acc) AND v.k = cle(u.id_vehicule)
        LEFT JOIN c ON c.num_acc = trim(u.num_acc))
    SELECT j.num_acc, j.grav,
           CASE WHEN j.catu = 3 THEN 'pieton' ELSE coalesce(r.mode, 'inconnu') END AS mode,
           CASE WHEN j.h BETWEEN 0 AND 23 THEN j.h END AS heure,
           j.lum, j."int",
           (j.grav = 2)::INTEGER AS tue,
           (j.grav = 3)::INTEGER AS hospitalise,
           (j.grav IN (2, 3))::INTEGER AS ksi
    FROM j LEFT JOIN ref_catv_mode r ON r.catv = j.catv
    """)
    con.execute("""
    CREATE TABLE enrichi AS
    SELECT b.*, m.mode_libelle, m.vulnerable, l.lum_libelle, i.int_libelle
    FROM base b
    LEFT JOIN ref_modes m USING (mode)
    LEFT JOIN ref_lum l USING (lum)
    LEFT JOIN ref_int i ON i."int" = b."int"
    """)


def agreger(con, cles):
    g = ", ".join(f'"{c}"' for c in cles)
    return con.execute(f"""
    WITH t AS (SELECT count(*) AS n, sum(ksi) AS k FROM enrichi)
    SELECT {g}, count(*) AS usagers, count(DISTINCT num_acc) AS accidents,
           sum(tue) AS tues, sum(hospitalise) AS hospitalises, sum(ksi) AS ksi,
           count(*) / any_value(t.n) AS part_usagers,
           sum(ksi) / any_value(t.k) AS part_ksi,
           (sum(ksi) / any_value(t.k)) / (count(*) / any_value(t.n)) AS indice_surrepresentation,
           sum(ksi) / count(*) AS taux_ksi
    FROM enrichi, t GROUP BY {g}
    """).df()


def comparer(nom, cles, duck, spark):
    """Jointure sur les clés (null = null) puis comparaison colonne à colonne."""
    d = duck.copy()
    s = spark[cles + COMPTES + RATIOS].copy()
    for df in (d, s):
        for c in cles:
            df[c] = df[c].astype("object").where(df[c].notna(), "<null>").astype(str)
    m = d.merge(s, on=cles, how="outer", suffixes=("_duck", "_spark"), indicator=True)
    ecarts = []
    for _, r in m.iterrows():
        cle = " / ".join(str(r[c]) for c in cles)
        if r["_merge"] != "both":
            ecarts.append(f"{nom} [{cle}] : ligne présente seulement côté {'DuckDB' if r['_merge'] == 'left_only' else 'Spark'}")
            continue
        for c in COMPTES:
            if int(r[f"{c}_duck"]) != int(r[f"{c}_spark"]):
                ecarts.append(f"{nom} [{cle}] {c} : DuckDB {int(r[f'{c}_duck'])} / Spark {int(r[f'{c}_spark'])}")
        for c in RATIOS:
            if abs(float(r[f"{c}_duck"]) - float(r[f"{c}_spark"])) > TOLERANCE:
                ecarts.append(f"{nom} [{cle}] {c} : DuckDB {r[f'{c}_duck']:.12f} / Spark {r[f'{c}_spark']:.12f}")
    valeurs = len(m) * (len(COMPTES) + len(RATIOS))
    return len(m), valeurs, ecarts


def main():
    p = argparse.ArgumentParser(description="Vérification indépendante DuckDB")
    p.add_argument("--rapport", default=os.path.join(os.path.dirname(__file__), "notes", "verification_duckdb.md"))
    args = p.parse_args()
    t0 = time.time()
    raw = f"s3://{config.S3_BUCKET}/{config.RAW_PREFIX}/"
    agg = f"s3://{config.FINAL_BUCKET}/{config.FINAL_PREFIX}/agregats/"
    print(f"DuckDB {duckdb.__version__}")
    print(f"Entrée brute (CSV) : {raw}")
    print(f"Résultats Spark à vérifier : {agg}")

    with tempfile.TemporaryDirectory() as tmp:
        s3_copie(raw, os.path.join(tmp, "raw"), recursif=True)
        s3_copie(agg, os.path.join(tmp, "agregats"), recursif=True)
        con = duckdb.connect()
        charger(con, os.path.join(tmp, "raw"))
        t1 = time.time()
        construire(con)
        n, ksi, tues, hosp, legers, acc = con.execute(
            "SELECT count(*), sum(ksi), sum(tue), sum(hospitalise), sum((grav = 4)::INTEGER), "
            "count(DISTINCT num_acc) FROM enrichi").fetchone()
        resultats, total_valeurs, tous_ecarts = [], 0, []
        for nom, cles in AGREGATS.items():
            duck = agreger(con, cles)
            spark = con.execute(
                f"SELECT * FROM read_parquet('{tmp}/agregats/{nom}/*.parquet')").df()
            lignes, valeurs, ecarts = comparer(nom, cles, duck, spark)
            resultats.append((nom, lignes, valeurs, len(ecarts)))
            total_valeurs += valeurs
            tous_ecarts += ecarts
            print(f"[{nom}] {lignes} lignes, {valeurs} valeurs comparées : "
                  f"{'OK' if not ecarts else f'{len(ecarts)} ÉCART(S)'}")
        duree_calc = time.time() - t1

    print(f"DuckDB depuis raw/ : {n:,} usagers, {acc:,} accidents, {tues} tués, "
          f"{hosp} hospitalisés, {legers} blessés légers, {ksi} KSI (calcul {duree_calc:.2f} s)")
    for e in tous_ecarts:
        print("  ÉCART :", e)
    bilan = ("OK : les {} valeurs des 5 agrégats sont identiques entre Spark et DuckDB".format(total_valeurs)
             if not tous_ecarts else f"ÉCHEC : {len(tous_ecarts)} écart(s) sur {total_valeurs} valeurs")
    print(bilan)

    os.makedirs(os.path.dirname(args.rapport) or ".", exist_ok=True)
    with open(args.rapport, "w", encoding="utf-8") as f:
        f.write("# Vérification indépendante : Spark contre DuckDB\n\n")
        f.write(f"Généré par `src/verify_duckdb.py` le "
                f"{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} (DuckDB {duckdb.__version__}).\n\n")
        f.write(f"- Recalcul DuckDB **depuis les CSV bruts** `{raw}` (nettoyage, jointures et mode réécrits en SQL).\n")
        f.write(f"- Comparé aux agrégats écrits par Spark : `{agg}`.\n")
        f.write("- Règle : comptes égaux à l'unité près, parts et indices à 1e-9 près.\n\n")
        f.write("| Agrégat | Lignes | Valeurs comparées | Écarts |\n|---|---:|---:|---:|\n")
        for nom, lignes, valeurs, ne in resultats:
            f.write(f"| {nom} | {lignes} | {valeurs} | {ne} |\n")
        f.write(f"\n**{bilan}.**\n\n")
        f.write(f"Totaux DuckDB : {n} usagers, {acc} accidents, {tues} tués, {hosp} blessés hospitalisés, "
                f"{legers} blessés légers, {ksi} KSI.\n")
        if tous_ecarts:
            f.write("\n## Écarts\n\n" + "\n".join(f"- {e}" for e in tous_ecarts) + "\n")
    print(f"Rapport écrit : {args.rapport} ({time.time() - t0:.1f} s au total)")
    sys.exit(1 if tous_ecarts else 0)


if __name__ == "__main__":
    main()
