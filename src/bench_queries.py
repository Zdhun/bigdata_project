"""Mesures du lot B (B6) : calcul des agrégats en Spark contre DuckDB.

Les deux moteurs calculent les 5 agrégats de la question (par mode, par
vulnérabilité, par heure, par luminosité, par intersection) sur le MÊME
fichier : le Parquet du dataset final, copié une fois depuis S3 en local,
pour ne mesurer que le moteur. Chaque moteur tourne dans un sous-processus :
- durée totale du processus (démarrage compris : JVM pour Spark) ;
- durée du calcul seul : 1 passage à froid puis N passages, médiane ;
- pic de mémoire (RSS de tout l'arbre de processus, relevé dans /proc).
Les résultats sont affichés et écrits dans src/notes/mesures.md, entre les
marqueurs du lot B (la partie du lot A n'est pas modifiée).

Usage : python src/bench_queries.py [--repetitions 5]
"""
import argparse
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import config  # noqa: E402
from bench_clean import rss_arbre_mo  # noqa: E402  (même mesure de mémoire que le lot A)

DEBUT, FIN = "<!-- lot B : debut -->", "<!-- lot B : fin -->"
CLES = [["mode", "mode_libelle", "vulnerable"], ["vulnerable"], ["heure"],
        ["lum", "lum_libelle"], ["int", "int_libelle"]]


def passage_spark(fichier, n):
    from pyspark.sql import functions as F
    from spark_clean import session
    spark = session()
    df = spark.read.parquet(fichier)

    def calcul():
        tot = df.agg(F.count("*"), F.sum("ksi")).first()
        lignes = 0
        for cles in CLES:
            lignes += len(df.groupBy(*cles).agg(
                F.count("*").alias("usagers"), F.countDistinct("num_acc").alias("accidents"),
                F.sum("tue"), F.sum("hospitalise"), F.sum("ksi").alias("ksi"))
                .withColumn("part_ksi", F.col("ksi") / F.lit(tot[1]))
                .withColumn("part_usagers", F.col("usagers") / F.lit(tot[0])).collect())
        return lignes
    return chronometrer(calcul, n, lambda: spark.stop())


def passage_duckdb(fichier, n):
    import duckdb
    con = duckdb.connect()
    con.execute(f"CREATE VIEW u AS SELECT * FROM read_parquet('{fichier}')")

    def calcul():
        n_tot, k_tot = con.execute("SELECT count(*), sum(ksi) FROM u").fetchone()
        lignes = 0
        for cles in CLES:
            g = ", ".join(f'"{c}"' for c in cles)
            lignes += len(con.execute(f"""
                SELECT {g}, count(*) AS usagers, count(DISTINCT num_acc), sum(tue), sum(hospitalise),
                       sum(ksi) / {k_tot} AS part_ksi, count(*) / {n_tot} AS part_usagers
                FROM u GROUP BY {g}""").fetchall())
        return lignes
    return chronometrer(calcul, n, con.close)


def chronometrer(calcul, n, fin):
    t = time.perf_counter()
    lignes = calcul()
    froid = time.perf_counter() - t
    chauds = []
    for _ in range(n):
        t = time.perf_counter()
        calcul()
        chauds.append(time.perf_counter() - t)
    fin()
    return {"lignes": lignes, "froid_s": froid, "chaud_s": statistics.median(chauds)}


def mesurer(moteur, fichier, n):
    """Lance un moteur dans un sous-processus : durée totale et pic de RSS."""
    t0 = time.perf_counter()
    proc = subprocess.Popen([sys.executable, os.path.abspath(__file__), "--moteur", moteur,
                             "--fichier", fichier, "--repetitions", str(n)],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    pic = 0.0
    while proc.poll() is None:
        pic = max(pic, rss_arbre_mo(proc.pid))
        time.sleep(0.2)
    sortie = proc.stdout.read().strip().splitlines()
    if proc.returncode or not sortie:
        sys.exit(f"ERREUR : le passage {moteur} a échoué (code {proc.returncode})")
    res = json.loads(sortie[-1])
    res.update(total_s=time.perf_counter() - t0, pic_rss_mo=pic)
    return res


def version(moteur):
    if moteur == "duckdb":
        import duckdb
        return f"DuckDB {duckdb.__version__}"
    import pyspark
    return f"Spark {pyspark.__version__}"


def ecrire_notes(res, n, taille_mo):
    bloc = [DEBUT, "## Lot B : calcul des agrégats",
            "",
            f"Généré par `src/bench_queries.py` le {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} "
            f"sur le service VS Code Onyxia. Entrée commune : le Parquet du dataset final "
            f"`usagers_enrichis` ({taille_mo:.2f} Mo, 8 053 lignes), copié en local pour ne mesurer que le moteur. "
            f"Calcul = les 5 agrégats de la question ({res['duckdb']['lignes']} lignes de résultat).",
            "",
            "| Moteur | Durée totale du processus | Calcul à froid | Calcul à chaud (médiane de "
            f"{n}) | Pic de mémoire (RSS) |",
            "|---|---:|---:|---:|---:|"]
    for m in ("spark", "duckdb"):
        r = res[m]
        bloc.append(f"| {version(m)} | {r['total_s']:.1f} s | {r['froid_s']:.2f} s | {r['chaud_s']:.3f} s | "
                    f"{r['pic_rss_mo']:.0f} Mo |")
    s, d = res["spark"], res["duckdb"]
    bloc += ["",
             f"DuckDB calcule les agrégats {s['chaud_s'] / d['chaud_s']:.0f} fois plus vite que Spark à chaud, "
             f"avec {s['pic_rss_mo'] / d['pic_rss_mo']:.0f} fois moins de mémoire ; le processus complet dure "
             f"{d['total_s']:.1f} s contre {s['total_s']:.1f} s (démarrage de la JVM compris). "
             "Spark `local[1]` ; pic de mémoire = somme des RSS de l'arbre de processus, relevée toutes les 0,2 s.",
             FIN]
    chemin = os.path.join(os.path.dirname(os.path.abspath(__file__)), "notes", "mesures.md")
    texte = open(chemin, encoding="utf-8").read() if os.path.exists(chemin) else "# Mesures\n"
    if DEBUT in texte and FIN in texte:
        avant, reste = texte.split(DEBUT, 1)
        texte = avant + "\n".join(bloc) + reste.split(FIN, 1)[1]
    else:
        texte = texte.rstrip("\n") + "\n\n" + "\n".join(bloc) + "\n"
    with open(chemin, "w", encoding="utf-8") as f:
        f.write(texte)
    print(f"Notes écrites : {chemin}")


def main():
    p = argparse.ArgumentParser(description="Benchmark des agrégats : Spark contre DuckDB")
    p.add_argument("--repetitions", type=int, default=5)
    p.add_argument("--moteur", choices=["spark", "duckdb"])
    p.add_argument("--fichier")
    args = p.parse_args()

    if args.moteur:  # sous-processus : un seul moteur, résultat en JSON sur la dernière ligne
        f = passage_spark if args.moteur == "spark" else passage_duckdb
        print(json.dumps(f(args.fichier, args.repetitions)))
        return

    source = f"s3://{config.FINAL_BUCKET}/{config.FINAL_PREFIX}/usagers_enrichis/"
    endpoint = config.S3_ENDPOINT if config.S3_ENDPOINT.startswith("http") else "https://" + config.S3_ENDPOINT
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run(["aws", "s3", "cp", source, tmp, "--recursive", "--exclude", "*", "--include", "*.parquet",
                        "--endpoint-url", endpoint, "--only-show-errors"], check=True)
        fichier = next(os.path.join(tmp, x) for x in os.listdir(tmp) if x.endswith(".parquet"))
        taille = os.path.getsize(fichier) / 1e6
        print(f"Entrée : {source} -> {fichier} ({taille:.2f} Mo)")
        res = {}
        for m in ("spark", "duckdb"):
            res[m] = mesurer(m, fichier, args.repetitions)
            r = res[m]
            print(f"{version(m):14s} total {r['total_s']:6.1f} s | froid {r['froid_s']:6.2f} s | "
                  f"chaud (médiane de {args.repetitions}) {r['chaud_s']:7.3f} s | pic RSS {r['pic_rss_mo']:5.0f} Mo")
    if res["spark"]["lignes"] != res["duckdb"]["lignes"]:
        sys.exit("ERREUR : les deux moteurs ne renvoient pas le même nombre de lignes")
    ecrire_notes(res, args.repetitions, taille)


if __name__ == "__main__":
    main()
