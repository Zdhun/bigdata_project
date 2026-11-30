# Comptes de qualité des données (BAAC 2025, Paris)

Généré par `src/spark_clean.py` le 2026-11-30 08:35 UTC, en 148 s.

Entrée : `s3://user-c-morin-ece/bigdata_project/raw/baac_2025_paris/`  
Sortie : `s3://user-c-morin-ece/bigdata_project/processed/clean/<table>/` (Parquet)

| Table | Lignes lues | Lignes écrites |
|---|---:|---:|
| caract | 3 681 | 3 681 |
| lieux | 6 135 | 6 135 |
| usagers | 8 053 | 8 053 |
| vehicules | 6 302 | 6 302 |

| Table | Problème | Colonne | Lignes | Traitement |
|---|---|---|---:|---|
| caract | manquant codé « N/A » | `adr` | 2 | null |
| caract | virgule décimale | `lat` | 3 681 | remplacée par un point |
| caract | virgule décimale | `long` | 3 681 | remplacée par un point |
| lieux | manquant codé « N/A » | `voie` | 1 434 | null |
| lieux | manquant codé « -1 » | `v1` | 1 475 | null |
| lieux | manquant codé « N/A » | `v2` | 6 091 | null |
| lieux | manquant codé « -1 » | `circ` | 248 | null |
| lieux | manquant codé « -1 » | `nbv` | 1 482 | null |
| lieux | manquant codé « -1 » | `vosp` | 678 | null |
| lieux | manquant codé « -1 » | `pr` | 5 671 | null |
| lieux | manquant codé « -1 » | `pr1` | 5 676 | null |
| lieux | manquant codé « vide » | `lartpc` | 6 135 | null |
| lieux | manquant codé « -1 » | `larrout` | 6 096 | null |
| lieux | manquant codé « -1 » | `infra` | 225 | null |
| lieux | manquant codé « -1 » | `vma` | 174 | null |
| lieux | virgule décimale | `larrout` | 14 | remplacée par un point |
| lieux | valeur non numérique | `nbv` | 5 | null |
| lieux | plusieurs lieux pour un accident | `num_acc` | 2 454 | signalé et conservé |
| usagers | espace insécable | `id_vehicule` | 8 053 | remplacée par une espace simple |
| usagers | manquant codé « -1 » | `sexe` | 239 | null |
| usagers | manquant codé « vide » | `an_nais` | 354 | null |
| usagers | manquant codé « -1 » | `trajet` | 217 | null |
| usagers | manquant codé « -1 » | `secu1` | 215 | null |
| usagers | manquant codé « -1 » | `secu2` | 1 160 | null |
| usagers | manquant codé « -1 » | `secu3` | 7 953 | null |
| usagers | manquant codé « -1 » | `locp` | 1 328 | null |
| usagers | manquant codé « -1 » | `actp` | 1 329 | null |
| usagers | manquant codé « -1 » | `etatp` | 6 822 | null |
| vehicules | nom de colonne avec retour à la ligne | `'id_vehicule\n'` | 1 | nom nettoyé (en-tête) |
| vehicules | espace insécable | `id_vehicule` | 6 302 | remplacée par une espace simple |
| vehicules | manquant codé « -1 » | `obs` | 1 | null |
| vehicules | manquant codé « -1 » | `choc` | 3 | null |
| vehicules | manquant codé « -1 » | `manv` | 1 | null |
| vehicules | manquant codé « -1 » | `motor` | 5 | null |
| vehicules | manquant codé « vide » | `occutc` | 6 190 | null |
