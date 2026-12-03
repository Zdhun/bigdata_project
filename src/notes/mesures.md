# Mesures

<!-- lot A : debut -->
## Lot A : stockage et nettoyage

Généré par `src/bench_clean.py` le 2026-12-03 13:34 UTC sur le service VS Code Onyxia (2 Go de RAM, Spark `local[1]`). Lectures depuis S3.

### Stockage : CSV brut contre Parquet nettoyé (lecture complète par Spark)

| Table | CSV (Mo) | Parquet (Mo) | Gain | Lecture CSV (s) | Lecture Parquet (s) |
|---|---:|---:|---:|---:|---:|
| caract | 0.45 | 0.12 | ÷3.7 | 1.18 | 1.03 |
| lieux | 0.66 | 0.07 | ÷8.9 | 0.78 | 0.82 |
| usagers | 0.88 | 0.16 | ÷5.5 | 0.67 | 0.81 |
| vehicules | 0.43 | 0.08 | ÷5.2 | 0.61 | 0.78 |
| **Total** | 2.42 | 0.44 | ÷5.5 | 3.24 | 3.44 |

Temps : médiane de lectures répétées, après un préchauffage de la JVM et de la connexion S3 ; la 1re lecture de chaque fichier (« à froid ») est donnée à part. À froid : CSV 5.03 s, Parquet 4.65 s au total.

### Nettoyage : pandas contre Spark (mêmes règles)

| Moteur | Durée du nettoyage | Durée totale du processus | Pic de mémoire (RSS) |
|---|---:|---:|---:|
| pandas 3.1.1 | 0.88 s | 2.01 s | 137 Mo |
| Spark 4.0.1 (`src/spark_clean.py`) | — | 117.7 s | 1156 Mo |

pandas lit les CSV locaux et ne fait que nettoyer (aucune écriture). Spark est mesuré de bout en bout (démarrage de la JVM, lecture S3, contrôles de qualité, écriture Parquet sur S3) ; pic de mémoire = somme des RSS du processus Python et de la JVM, relevée toutes les 0,5 s dans /proc.

### Contrôle croisé du nettoyage

Nombre de valeurs nulles par colonne après nettoyage, pandas contre Parquet Spark : **identiques sur les 4 tables**.
<!-- lot A : fin -->
