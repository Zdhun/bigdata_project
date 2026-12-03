"""Mesures du lot A : stockage (CSV contre Parquet) et nettoyage (pandas contre Spark).

1. Nettoyage pandas : les mêmes règles que src/spark_clean.py, appliquées aux
   CSV bruts locaux (copie exacte de raw/ sur S3, voir manifest.json). Lancé
   dans un sous-processus pour mesurer sa durée et son pic de mémoire (RSS).
   Les valeurs nulles obtenues par pandas sont comparées colonne par colonne à
   celles du Parquet écrit par Spark : c'est un contrôle croisé du nettoyage.
2. Stockage : taille sur S3 de raw/ (CSV) et de processed/clean/ (Parquet),
   puis temps de lecture complète de chaque format par Spark depuis S3
   (1 lecture à froid + N lectures, médiane retenue).
Les résultats sont affichés et écrits dans src/notes/mesures.md, entre les
marqueurs du lot A (le reste du fichier n'est pas modifié).

Usage : python src/bench_clean.py [--repetitions 3]
"""
import argparse
import json
import os
import re
import resource
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import config  # noqa: E402

MANQUANTS = {"", "N/A", "NA", "-1"}
COLS_TEXTE = {"id_vehicule", "id_usager", "num_veh", "dep", "com", "adr",
              "voie", "v2", "pr", "pr1", "hrmn", "actp"}
COLS_DECIMAL = {"lat", "long", "lartpc", "larrout"}
LAT_MIN, LAT_MAX, LON_MIN, LON_MAX = 48.80, 48.92, 2.20, 2.48
NOTES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "notes", "mesures.md")
DEBUT, FIN = "<!-- lot A : debut -->", "<!-- lot A : fin -->"


# ---------------------------------------------------------------- pandas
def nettoyage_pandas():
    """Nettoie les 4 tables avec pandas ; renvoie les comptes de nulls."""
    import pandas as pd

    t0 = time.perf_counter()
    dossier = os.path.join(config.LOCAL_DATA, "raw")
    resultat = {}
    for table in config.TABLES:
        df = pd.read_csv(os.path.join(dossier, f"{table}-{config.ANNEE}-paris.csv"),
                         sep=";", dtype=str, keep_default_na=False, encoding="utf-8")
        df.columns = [c.strip().lower() for c in df.columns]
        df = df.rename(columns={"accident_id": "num_acc"}).drop_duplicates()
        df = df.apply(lambda s: s.str.strip().str.replace("\u00a0", " ", regex=False))
        df = df.mask(df.isin(MANQUANTS))
        for c in df.columns:
            if c in COLS_DECIMAL:
                df[c] = pd.to_numeric(df[c].str.replace(",", ".", regex=False), errors="coerce")
            elif c not in COLS_TEXTE:
                v = pd.to_numeric(df[c], errors="coerce")
                df[c] = v.where(v == v.round()).astype("Int64")  # « 12.5 » -> null, comme try_cast
        if table == "caract":
            m = df["hrmn"].str.extract(r"^(\d{1,2}):?(\d{2})$")[0]
            h = pd.to_numeric(m, errors="coerce")
            df["heure"] = h.where(h.between(0, 23)).astype("Int64")
            ok = df["lat"].between(LAT_MIN, LAT_MAX) & df["long"].between(LON_MIN, LON_MAX)
            df.loc[~ok, ["lat", "long"]] = None
        if table == "usagers":
            an = df["an_nais"]
            df.loc[((an < 1900) | (an > int(config.ANNEE))).fillna(False), "an_nais"] = pd.NA
        resultat[table] = {"lignes": len(df),
                           "nulls": {c: int(n) for c, n in df.isna().sum().items()}}
    duree = time.perf_counter() - t0
    pic_mo = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024  # pic du processus pandas
    return {"duree_s": duree, "pic_rss_mo": pic_mo, "tables": resultat}


def rss_arbre_mo(pid):
    """RSS total (Mo) d'un processus et de tous ses descendants, lu dans /proc."""
    enfants = {}
    for d in os.listdir("/proc"):
        if d.isdigit():
            try:
                with open(f"/proc/{d}/stat") as f:
                    ppid = int(f.read().rsplit(")", 1)[1].split()[1])
                enfants.setdefault(ppid, []).append(int(d))
            except (OSError, ValueError, IndexError):
                continue
    total, pile = 0, [pid]
    while pile:
        p = pile.pop()
        pile.extend(enfants.get(p, []))
        try:
            with open(f"/proc/{p}/status") as f:
                for ligne in f:
                    if ligne.startswith("VmRSS:"):
                        total += int(ligne.split()[1])
        except OSError:
            pass
    return total / 1024


def mesurer_spark_clean():
    """Relance src/spark_clean.py : durée et pic de RSS de tout l'arbre (Python + JVM)."""
    script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "spark_clean.py")
    t0 = time.perf_counter()
    proc = subprocess.Popen([sys.executable, script, "--rapport", os.devnull],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    pic = 0.0
    while proc.poll() is None:
        pic = max(pic, rss_arbre_mo(proc.pid))
        time.sleep(0.5)
    if proc.returncode:
        sys.exit(f"ERREUR : spark_clean.py a échoué (code {proc.returncode})")
    return {"duree_s": time.perf_counter() - t0, "pic_rss_mo": pic}


def mesurer_pandas():
    t0 = time.perf_counter()
    sortie = subprocess.run([sys.executable, os.path.abspath(__file__), "--pandas-seul"],
                            check=True, capture_output=True, text=True).stdout
    res = json.loads(sortie.strip().splitlines()[-1])
    res["duree_processus_s"] = time.perf_counter() - t0  # import de pandas compris
    return res


# ----------------------------------------------------------------- Spark
def taille_s3(spark, chemin):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(chemin)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    return int(fs.getContentSummary(p).getLength())


def lecture_complete(df):
    """Force la lecture de toutes les colonnes de toutes les lignes."""
    from pyspark.sql import functions as F
    return df.agg(*[F.count(F.col(f"`{c}`")) for c in df.columns]).collect()


def chrono(fn, repetitions):
    t0 = time.perf_counter()
    fn()
    froid = time.perf_counter() - t0
    chaud = []
    for _ in range(repetitions):
        t0 = time.perf_counter()
        fn()
        chaud.append(time.perf_counter() - t0)
    return froid, statistics.median(chaud)


def mesurer_spark(repetitions, nulls_pandas):
    from spark_clean import session  # même configuration Spark/S3 que le nettoyage

    spark = session()
    print(f"Spark {spark.version}, master {spark.sparkContext.master}, "
          f"driver {spark.conf.get('spark.driver.memory')}")
    # Préchauffage (JVM, connexion S3) pour ne pas l'imputer au premier format lu
    lecture_complete(spark.read.parquet(f"s3a://{config.S3_BUCKET}/{config.CLEAN_PREFIX}/caract/"))
    lignes, ecarts = [], []
    for t in config.TABLES:
        csv_path = f"s3a://{config.S3_BUCKET}/{config.RAW_PREFIX}/{t}-{config.ANNEE}-paris.csv"
        pq_path = f"s3a://{config.S3_BUCKET}/{config.CLEAN_PREFIX}/{t}/"

        def lire_csv():
            return lecture_complete(spark.read.option("header", True).option("sep", ";")
                                    .option("multiLine", True).csv(csv_path))

        def lire_pq():
            return lecture_complete(spark.read.parquet(pq_path))

        csv_froid, csv_med = chrono(lire_csv, repetitions)
        pq_froid, pq_med = chrono(lire_pq, repetitions)
        lignes.append({"table": t, "csv_octets": taille_s3(spark, csv_path),
                       "parquet_octets": taille_s3(spark, pq_path),
                       "csv_froid": csv_froid, "csv_med": csv_med,
                       "pq_froid": pq_froid, "pq_med": pq_med})
        print(f"[{t}] CSV {lignes[-1]['csv_octets']:,} o, lecture {csv_med:.2f} s | "
              f"Parquet {lignes[-1]['parquet_octets']:,} o, lecture {pq_med:.2f} s")

        # Contrôle croisé : nulls pandas contre nulls du Parquet Spark
        from pyspark.sql import functions as F
        df = spark.read.parquet(pq_path)
        nulls_spark = df.agg(*[F.sum(F.col(f"`{c}`").isNull().cast("int")).alias(c)
                               for c in df.columns]).first().asDict()
        attendu = nulls_pandas[t]
        if attendu["lignes"] != df.count():
            ecarts.append((t, "lignes", attendu["lignes"], df.count()))
        for c, n in nulls_spark.items():
            if c in attendu["nulls"] and attendu["nulls"][c] != n:
                ecarts.append((t, c, attendu["nulls"][c], n))
        communes = len(set(nulls_spark) & set(attendu["nulls"]))
        print(f"[{t}] nulls comparés sur {communes} colonnes : "
              f"{'OK' if not [e for e in ecarts if e[0] == t] else 'ÉCART'}")
    version = spark.version
    spark.stop()
    return lignes, ecarts, version


# -------------------------------------------------------------- rapport
def ecrire_notes(pandas_res, lignes, ecarts, spark_ref):
    mo = lambda o: o / 1e6  # noqa: E731
    tot_csv = sum(l["csv_octets"] for l in lignes)
    tot_pq = sum(l["parquet_octets"] for l in lignes)
    bloc = [DEBUT, "## Lot A : stockage et nettoyage",
            "",
            f"Généré par `src/bench_clean.py` le "
            f"{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} sur le service "
            f"VS Code Onyxia (2 Go de RAM, Spark `local[1]`). Lectures depuis S3.",
            "",
            "### Stockage : CSV brut contre Parquet nettoyé (lecture complète par Spark)",
            "",
            "| Table | CSV (Mo) | Parquet (Mo) | Gain | Lecture CSV (s) | Lecture Parquet (s) |",
            "|---|---:|---:|---:|---:|---:|"]
    for l in lignes:
        bloc.append(f"| {l['table']} | {mo(l['csv_octets']):.2f} | {mo(l['parquet_octets']):.2f} | "
                    f"÷{l['csv_octets'] / l['parquet_octets']:.1f} | {l['csv_med']:.2f} | {l['pq_med']:.2f} |")
    bloc.append(f"| **Total** | {mo(tot_csv):.2f} | {mo(tot_pq):.2f} | ÷{tot_csv / tot_pq:.1f} | "
                f"{sum(l['csv_med'] for l in lignes):.2f} | {sum(l['pq_med'] for l in lignes):.2f} |")
    bloc += ["", "Temps : médiane de lectures répétées, après un préchauffage de la JVM et de la connexion S3 ; "
             "la 1re lecture de chaque fichier (« à froid ») est donnée à part. "
             f"À froid : CSV {sum(l['csv_froid'] for l in lignes):.2f} s, "
             f"Parquet {sum(l['pq_froid'] for l in lignes):.2f} s au total.",
             "",
             "### Nettoyage : pandas contre Spark (mêmes règles)",
             "",
             "| Moteur | Durée du nettoyage | Durée totale du processus | Pic de mémoire (RSS) |",
             "|---|---:|---:|---:|",
             f"| pandas {pandas_res.get('version', '')} | {pandas_res['duree_s']:.2f} s | "
             f"{pandas_res['duree_processus_s']:.2f} s | {pandas_res['pic_rss_mo']:.0f} Mo |",
             f"| Spark {spark_ref.get('version', '')} (`src/spark_clean.py`) | — | "
             f"{spark_ref['duree_s']:.1f} s | {spark_ref['pic_rss_mo']:.0f} Mo |",
             "",
             "pandas lit les CSV locaux et ne fait que nettoyer (aucune écriture). Spark est mesuré "
             "de bout en bout (démarrage de la JVM, lecture S3, contrôles de qualité, écriture "
             "Parquet sur S3) ; pic de mémoire = somme des RSS du processus Python et de la JVM, "
             "relevée toutes les 0,5 s dans /proc.",
             "",
             "### Contrôle croisé du nettoyage",
             "",
             "Nombre de valeurs nulles par colonne après nettoyage, pandas contre Parquet Spark : "
             + ("**identiques sur les 4 tables**." if not ecarts else
                f"**{len(ecarts)} écart(s)** : " + "; ".join(
                    f"{t}.{c} pandas {a} / Spark {b}" for t, c, a, b in ecarts)),
             FIN]
    texte = open(NOTES, encoding="utf-8").read() if os.path.exists(NOTES) else "# Mesures\n"
    if DEBUT in texte and FIN in texte:
        texte = re.sub(re.escape(DEBUT) + ".*?" + re.escape(FIN), lambda _: "\n".join(bloc),
                       texte, flags=re.S)
    else:
        texte = texte.rstrip("\n") + "\n\n" + "\n".join(bloc) + "\n"
    os.makedirs(os.path.dirname(NOTES), exist_ok=True)
    with open(NOTES, "w", encoding="utf-8") as f:
        f.write(texte)
    print(f"Notes écrites : {NOTES}")


def main():
    p = argparse.ArgumentParser(description="Benchmark stockage et nettoyage")
    p.add_argument("--repetitions", type=int, default=3)
    p.add_argument("--sans-spark-clean", action="store_true",
                   help="ne pas relancer spark_clean.py (gagne ~2 min, ligne Spark vide)")
    p.add_argument("--pandas-seul", action="store_true", help=argparse.SUPPRESS)
    args = p.parse_args()

    if args.pandas_seul:
        import pandas as pd
        res = nettoyage_pandas()
        res["version"] = pd.__version__
        print(json.dumps(res))
        return

    t0 = time.perf_counter()
    spark_ref = {"duree_s": float("nan"), "pic_rss_mo": float("nan")}
    if not args.sans_spark_clean:
        print("== Nettoyage Spark (src/spark_clean.py relancé en sous-processus)")
        spark_ref = mesurer_spark_clean()
        print(f"Spark : nettoyage complet {spark_ref['duree_s']:.1f} s, pic RSS {spark_ref['pic_rss_mo']:.0f} Mo")
    print("== Nettoyage pandas (sous-processus)")
    pandas_res = mesurer_pandas()
    print(f"pandas {pandas_res['version']} : nettoyage {pandas_res['duree_s']:.2f} s, "
          f"processus {pandas_res['duree_processus_s']:.2f} s, pic RSS {pandas_res['pic_rss_mo']:.0f} Mo")
    print(f"== Lecture CSV contre Parquet par Spark ({args.repetitions} répétitions)")
    lignes, ecarts, version = mesurer_spark(args.repetitions, pandas_res["tables"])
    spark_ref["version"] = version
    for e in ecarts:
        print(f"  ÉCART {e[0]}.{e[1]} : pandas {e[2]} / Spark {e[3]}")
    print(f"Contrôle croisé des nulls pandas/Spark : {'OK' if not ecarts else f'{len(ecarts)} écart(s)'}")
    ecrire_notes(pandas_res, lignes, ecarts, spark_ref)
    print(f"Durée totale : {time.perf_counter() - t0:.1f} s")


if __name__ == "__main__":
    main()
