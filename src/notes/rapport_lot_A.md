# Rapport — sections du lot A (brouillon à intégrer au PDF)

Chiffres tirés de `manifest.json`, `qualite_comptes.md` et `mesures.md` (exécutions du 03/12/2026 sur Onyxia, namespace `user-c-morin-ece`).

## Dataset (page 1)

- **Source :** BAAC 2025 (ONISR, ministère de l'Intérieur), data.gouv.fr, Licence Ouverte / Etalab 2.0. Fichiers 2025 publiés le 30/10/2026, téléchargés le 30/11/2026 ; URL, date et sha256 de chaque fichier dans `manifest.json`.
- **Taille :** les 4 fichiers nationaux font 34 Mo (55 093 accidents), au-dessus de la limite de 5 Mo. Un extrait Île-de-France fait encore 9,5 Mo. Nous gardons donc **Paris (dép. 75)** : 3 681 accidents, **2,42 Mo** pour les 4 CSV (`caract` 0,45 Mo, `lieux` 0,66 Mo, `usagers` 0,88 Mo, `vehicules` 0,43 Mo). `extract_paris.py` échoue si la taille sort de 1–5 Mo.
- **Schéma :** 4 tables reliées par `Num_Acc` : `caract` (1 ligne par accident : date, heure, luminosité, intersection, météo, coordonnées, 15 col.), `lieux` (route, vitesse max., 18 col., 6 135 lignes), `vehicules` (catégorie `catv`, 11 col., 6 302 lignes), `usagers` (catégorie `catu`, gravité `grav`, année de naissance, 16 col., 8 053 lignes) ; usager → véhicule par (`num_acc`, `id_vehicule`).

## Workflow et choix techniques (page 2)

```
data.gouv.fr ─ extract_paris.py (pandas) ─► S3 raw/ (CSV + manifest) ─ spark_clean.py ─► S3 processed/clean/ (Parquet)
             ─ spark_final.py ─► S3 processed/final/ (dataset final) ─ vérification (2ᵉ moteur)
```

- **S3 Onyxia** pour toutes les données (brut et traité), chemins paramétrés par variables d'environnement ; aucun identifiant dans le dépôt.
- **Extraction en pandas** : simple filtre sur 34 Mo, fait une seule fois ; ce qui compte est la traçabilité (manifest, sha256, contrôle de taille).
- **Nettoyage en Spark** (local, driver 480 Mo sur un pod de 2 Go) : c'est le composant « Big Data » du cours ; le même code tourne tel quel sur un cluster.
- **Parquet** en sortie : typé, compressé, lu par Spark, DuckDB et Trino.
- **Idempotence** : pas de retéléchargement, `aws s3 sync`, écritures en `overwrite` ; `run_pipeline.sh --from <étape>` relance après un échec.

### Alternatives mesurées (stockage et nettoyage)

Mesures de `bench_clean.py` (tableaux complets dans `mesures.md`, capture 05) :

| | CSV brut | Parquet nettoyé |
|---|---:|---:|
| Taille des 4 tables | 2,42 Mo | 0,44 Mo (÷5,5) |
| Lecture complète par Spark depuis S3, à chaud (médiane) | 3,24 s | 3,44 s |
| Première lecture (à froid) | 5,03 s | 4,65 s |

| Nettoyage (mêmes règles) | Durée | Pic de mémoire |
|---|---:|---:|
| pandas 3.1.1 | 0,88 s (2,0 s avec le démarrage) | 137 Mo |
| Spark 4.0.1 `local[1]`, de bout en bout | 117,7 s | 1 156 Mo (Python + JVM) |

- **CSV contre Parquet :** Parquet divise la taille par 5,5 et garde les types. À cette échelle, les temps de lecture sont équivalents : ils sont dominés par le coût fixe de Spark et de S3 (≈ 0,8 s par fichier), pas par le volume.
- **pandas contre Spark :** sur 2,4 Mo, pandas (2,0 s démarrage compris) va ≈ 60 fois plus vite que Spark et consomme 8 fois moins de mémoire. Le périmètre n'est pas tout à fait identique (Spark lit et écrit aussi sur S3), mais l'écart reste d'un ordre de grandeur. À 2,4 Mo, pandas est le meilleur choix technique ; nous gardons Spark parce qu'il passe à l'échelle (voir « 100 fois plus gros ») et parce que le sujet porte sur l'écosystème du cours. Les deux moteurs produisent exactement les mêmes nombres de nulls par colonne (contrôle croisé automatique).

## Qualité des données (page 3)

Comptes affichés par `spark_clean.py` (lignes concernées sur l'extrait Paris) :

| Problème | Exemple réel | Lignes | Traitement |
|---|---|---:|---|
| Virgule décimale | `lat` = `"48,87053600"`, `long` = `"2,41322400"` | 3 681 (`lat`), 3 681 (`long`), 14 (`larrout`) | virgule → point, `double` |
| Manquant codé `-1` | `secu3`, `etatp`, `locp` | 7 953, 6 822, 1 328 | `null` |
| Manquant codé `N/A` | `lieux.v2`, `lieux.voie` | 6 091, 1 434 | `null` |
| Manquant vide | `an_nais`, `occutc`, `lartpc` | 354, 6 190, 6 135 | `null` |
| Valeur non numérique | `lieux.nbv` | 5 | `null` |
| Espace insécable dans la clé | `id_vehicule` | 8 053 usagers, 6 302 véhicules | remplacée par une espace simple (sinon la jointure échoue) |
| Retour à la ligne dans un en-tête | `"id_vehicule\n"` (vehicules) | 1 | nom nettoyé |
| Plusieurs lieux par accident | `num_acc` | 2 454 | conservé, agrégé en aval |
| Doublons exacts, orphelins | — | 0 | contrôlé |

Aucune ligne n'est supprimée (lu = écrit pour les 4 tables) : les problèmes portent sur des valeurs, pas sur des lignes entières.

## Et si le dataset était 100 fois plus gros ? (page 4)

- **Volume :** ≈ 240 Mo de CSV (≈ 45 Mo en Parquet), soit l'équivalent de 7 années de la France entière. pandas chargerait encore les données, mais sans marge sur un pod de 2 Go (les DataFrames texte occupent plusieurs fois la taille du CSV) ; le coût fixe de Spark (≈ 1 min) devient négligeable devant le traitement.
- **Changements :** Spark sur un vrai cluster (exécuteurs Kubernetes au lieu de `local[1]`), partitionnement du Parquet par année et département, plus de `coalesce(1)`, comptes qualité calculés en une seule passe (les `count()` successifs relisent les données), extraction faite directement par Spark depuis S3 au lieu de pandas, et téléchargement des sources par streaming.
- **Ce qui ne change pas :** le schéma, les règles de nettoyage, les chemins S3 et la reprise par étape.
