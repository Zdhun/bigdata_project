# Vérification indépendante : Spark contre DuckDB

Généré par `src/verify_duckdb.py` le 2026-12-05 22:22 UTC (DuckDB 2.0.1).

- Recalcul DuckDB **depuis les CSV bruts** `s3://user-c-morin-ece/bigdata_project/raw/baac_2025_paris/` (nettoyage, jointures et mode réécrits en SQL).
- Comparé aux agrégats écrits par Spark : `s3://user-j-hogommat-ece/bigdata_project/processed/final/agregats/`.
- Règle : comptes égaux à l'unité près, parts et indices à 1e-9 près.

| Agrégat | Lignes | Valeurs comparées | Écarts |
|---|---:|---:|---:|
| par_mode | 10 | 90 | 0 |
| par_vulnerable | 2 | 18 | 0 |
| par_heure | 24 | 216 | 0 |
| par_lum | 5 | 45 | 0 |
| par_int | 8 | 72 | 0 |

**OK : les 441 valeurs des 5 agrégats sont identiques entre Spark et DuckDB.**

Totaux DuckDB : 8053 usagers, 3681 accidents, 32 tués, 357 blessés hospitalisés, 3838 blessés légers, 389 KSI.
