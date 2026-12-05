# Vérification externe : nos chiffres contre le bilan officiel (B5)

Source officielle : DRIEAT Île-de-France, Observatoire régional de sécurité routière,
« Bilan 2025 des accidents corporels de la circulation routière » (bilan synthétique,
dépôt légal juin 2026), tableau départemental, ligne « 75 ».
URL : https://www.drieat.ile-de-france.developpement-durable.gouv.fr/IMG/pdf/bilan_synthetique_securite_routiere_idf_2025.pdf
(consulté le 05/12/2026).

| Indicateur, Paris 2025 | Bilan DRIEAT | Notre pipeline | Écart |
|---|---:|---:|---:|
| Accidents corporels | 3 681 | 3 681 (`caract`, dep = 75) | 0 |
| Personnes tuées (à 30 jours) | 32 | 32 (`grav` = 2) | 0 |
| Blessés (hospitalisés + légers) | 4 195 | 4 195 (357 hospitalisés + 3 838 légers, `grav` = 3 ou 4) | 0 |

Lecture :

- Les **accidents**, les **tués** et les **blessés** concordent exactement : le bilan régional est lui-même
  calculé à partir du fichier BAAC, que nous avons extrait et traité sans perte de ligne.
- Le nombre de tués est aussi celui que calculent indépendamment Spark (`spark_final.py`)
  et DuckDB (`verify_duckdb.py`).
- Le bilan ONISR national ne donne pas de chiffres par département ; la répartition des
  tués par mode n'est publiée qu'au niveau régional, donc la comparaison par mode n'est
  pas possible au niveau de Paris.
