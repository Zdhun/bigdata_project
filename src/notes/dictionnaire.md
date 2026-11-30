# Dictionnaire des variables utilisées (BAAC 2025)

Source : « description-des-bases-de-donnees-annuelles.pdf » (ONISR), publié avec le
jeu de données sur data.gouv.fr le 30/10/2026, 13 pages. Les libellés des codes sont
dans `src/ref/*.csv` et sont joints au dataset final par `src/spark_final.py`.

Dans `processed/clean/`, les codes « -1 – Non renseigné » et les valeurs vides sont
déjà remplacés par `null` (voir `qualite_comptes.md`).

## Variables retenues pour la question de recherche

| Variable | Table | Rôle | Codes (table de correspondance) |
|---|---|---|---|
| `num_acc` | les 4 | clé de l'accident | — |
| `id_vehicule` | usagers, vehicules | clé usager → véhicule | — |
| `catu` | usagers | catégorie d'usager | 1 conducteur, 2 passager, 3 piéton (`catu.csv`) |
| `grav` | usagers | gravité | 1 indemne, 2 tué, 3 blessé hospitalisé, 4 blessé léger (`grav.csv`) |
| `an_nais` | usagers | âge = 2025 − `an_nais` | — |
| `sexe` | usagers | 1 masculin, 2 féminin | — |
| `catv` | vehicules | catégorie du véhicule → mode | 40 codes (`catv_mode.csv`) |
| `heure` | caract | dérivée de `hrmn` (0 à 23) | — |
| `lum` | caract | luminosité | 1 à 5 (`lum.csv`) |
| `int` | caract | type d'intersection | 1 à 9 (`int.csv`) |
| `atm` | caract | conditions atmosphériques | 1 à 9 (`atm.csv`) |
| `agg` | caract | 1 hors agglomération, 2 en agglomération | — |
| `catr`, `vma` | lieux | catégorie de route, vitesse max. autorisée | agrégés par accident |

## Indicateur KSI (« Killed or Seriously Injured »)

`ksi = 1` si `grav` vaut 2 (tué) ou 3 (blessé hospitalisé), sinon 0. C'est l'indicateur
standard des bilans de sécurité routière ; il est défini dans `grav.csv`.

## Mode de déplacement de chaque usager

1. Si `catu = 3`, l'usager est un **piéton**, quel que soit le véhicule lié.
   Le `catv` du véhicule qui l'a heurté est gardé à part (`catv_tiers`).
2. Sinon, le mode est celui du `catv` de son véhicule (`catv_mode.csv`).
3. Si le véhicule est introuvable ou son `catv` est `null` : mode `inconnu`.

| Mode | Codes `catv` | Vulnérable |
|---|---|:---:|
| Piéton | `catu = 3` | oui |
| Vélo (dont VAE) | 01, 80 | oui |
| Trottinette / EDP motorisé | 50 | oui |
| EDP sans moteur (trottinette mécanique, rollers…) | 60 | oui |
| Deux-roues motorisé (2RM/3RM) | 02, 30 à 34, 41 à 43 (et 04 à 06, inutilisés) | oui |
| Voiture (VL) | 03, 07 (et 08, 09, inutilisés) | non |
| Utilitaire / poids lourd | 10, 13 à 17 (et 11, 12, inutilisés) | non |
| Bus / car | 37, 38 (et 18, inutilisé) | non |
| Tramway / train | 39, 40 (et 19, inutilisé) | non |
| Autre / indéterminé | 00, 20, 21, 35, 36, 99 | non |

Choix discutables, à rappeler dans le rapport :

- Les **3RM** (41 à 43) sont regroupés avec les 2RM : ce sont des motos à trois roues,
  exposées comme les 2RM.
- La **voiturette** (03, quadricycle carrossé) est classée avec les voitures.
- Les **quads** (35, 36) vont dans « autre » : véhicules marginaux à Paris.
- Le code 50 (« EDP à moteur ») recouvre surtout les **trottinettes électriques**,
  mais aussi gyroroues et hoverboards : la nomenclature ne les distingue pas.
- « Vulnérable » = usager sans carrosserie : piétons, vélos, EDP et 2RM.
