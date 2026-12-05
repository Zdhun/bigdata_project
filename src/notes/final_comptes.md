# Dataset final et agrégats (BAAC 2025, Paris)

Généré par `src/spark_final.py` le 2026-12-05 22:22 UTC.

Spark 4.3.0, master local[1]  
Entrée : s3a://user-c-morin-ece/bigdata_project/processed/clean/  
Entrée : caract 3,681 | lieux 6,135 | usagers 8,053 | vehicules 6,302  
Véhicules en double sur (num_acc, id_vehicule) : 0  
Usagers sans véhicule retrouvé (ou catv null) : 0  
Usagers sans accident retrouvé dans caract : 0  
Codes catv absents de catv_mode.csv : 0  
Usagers en sortie : 8,053 (entrée 8,053)  
Écrit : 8,053 lignes, 41 colonnes -> s3a://user-j-hogommat-ece/bigdata_project/processed/final/usagers_enrichis/  
Total : 8,053 usagers, 3,681 accidents, 32 tués, 357 hospitalisés, 389 KSI  
Écrit : agregats/par_mode (10 lignes) -> s3a://user-j-hogommat-ece/bigdata_project/processed/final/agregats/par_mode/  

### par_mode  

| mode_libelle | Usagers | Accidents | Tués | Hosp. | KSI | Part usagers | Part KSI | Indice | Taux KSI |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Deux-roues motorisé (2RM/3RM) | 1691 | 1451 | 13 | 120 | 133 | 21.0 % | 34.2 % | 1.63 | 7.9 % |
| Piéton | 970 | 920 | 13 | 104 | 117 | 12.0 % | 30.1 % | 2.50 | 12.1 % |
| Vélo (dont VAE) | 1227 | 1107 | 5 | 83 | 88 | 15.2 % | 22.6 % | 1.48 | 7.2 % |
| Voiture (VL) | 2938 | 2090 | 0 | 31 | 31 | 36.5 % | 8.0 % | 0.22 | 1.1 % |
| Trottinette / EDP motorisé | 332 | 321 | 1 | 19 | 20 | 4.1 % | 5.1 % | 1.25 | 6.0 % |
| Autre / indéterminé | 21 | 19 | 0 | 0 | 0 | 0.3 % | 0.0 % | 0.00 | 0.0 % |
| Bus / car | 144 | 110 | 0 | 0 | 0 | 1.8 % | 0.0 % | 0.00 | 0.0 % |
| EDP sans moteur | 4 | 4 | 0 | 0 | 0 | 0.0 % | 0.0 % | 0.00 | 0.0 % |
| Tramway / train | 5 | 5 | 0 | 0 | 0 | 0.1 % | 0.0 % | 0.00 | 0.0 % |
| Utilitaire / poids lourd | 721 | 617 | 0 | 0 | 0 | 9.0 % | 0.0 % | 0.00 | 0.0 % |
Écrit : agregats/par_vulnerable (2 lignes) -> s3a://user-j-hogommat-ece/bigdata_project/processed/final/agregats/par_vulnerable/  

### par_vulnerable  

| vulnerable | Usagers | Accidents | Tués | Hosp. | KSI | Part usagers | Part KSI | Indice | Taux KSI |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Vulnérables (piétons, vélos, EDP, 2RM) | 4224 | 3187 | 32 | 326 | 358 | 52.5 % | 92.0 % | 1.75 | 8.5 % |
| Non vulnérables | 3829 | 2681 | 0 | 31 | 31 | 47.5 % | 8.0 % | 0.17 | 0.8 % |
Écrit : agregats/par_heure (24 lignes) -> s3a://user-j-hogommat-ece/bigdata_project/processed/final/agregats/par_heure/  

### par_heure  

| heure | Usagers | Accidents | Tués | Hosp. | KSI | Part usagers | Part KSI | Indice | Taux KSI |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 218 | 92 | 0 | 8 | 8 | 2.7 % | 2.1 % | 0.76 | 3.7 % |
| 1 | 191 | 91 | 3 | 16 | 19 | 2.4 % | 4.9 % | 2.06 | 9.9 % |
| 2 | 187 | 79 | 2 | 6 | 8 | 2.3 % | 2.1 % | 0.89 | 4.3 % |
| 3 | 105 | 47 | 2 | 4 | 6 | 1.3 % | 1.5 % | 1.18 | 5.7 % |
| 4 | 73 | 35 | 0 | 4 | 4 | 0.9 % | 1.0 % | 1.13 | 5.5 % |
| 5 | 99 | 40 | 1 | 6 | 7 | 1.2 % | 1.8 % | 1.46 | 7.1 % |
| 6 | 114 | 61 | 0 | 5 | 5 | 1.4 % | 1.3 % | 0.91 | 4.4 % |
| 7 | 253 | 117 | 1 | 12 | 13 | 3.1 % | 3.3 % | 1.06 | 5.1 % |
| 8 | 440 | 209 | 0 | 16 | 16 | 5.5 % | 4.1 % | 0.75 | 3.6 % |
| 9 | 597 | 280 | 1 | 24 | 25 | 7.4 % | 6.4 % | 0.87 | 4.2 % |
| 10 | 417 | 186 | 6 | 17 | 23 | 5.2 % | 5.9 % | 1.14 | 5.5 % |
| 11 | 375 | 173 | 1 | 10 | 11 | 4.7 % | 2.8 % | 0.61 | 2.9 % |
| 12 | 476 | 219 | 2 | 23 | 25 | 5.9 % | 6.4 % | 1.09 | 5.3 % |
| 13 | 471 | 212 | 1 | 26 | 27 | 5.8 % | 6.9 % | 1.19 | 5.7 % |
| 14 | 418 | 196 | 1 | 22 | 23 | 5.2 % | 5.9 % | 1.14 | 5.5 % |
| 15 | 439 | 201 | 0 | 22 | 22 | 5.5 % | 5.7 % | 1.04 | 5.0 % |
| 16 | 500 | 223 | 1 | 23 | 24 | 6.2 % | 6.2 % | 0.99 | 4.8 % |
| 17 | 538 | 243 | 3 | 19 | 22 | 6.7 % | 5.7 % | 0.85 | 4.1 % |
| 18 | 567 | 252 | 2 | 27 | 29 | 7.0 % | 7.5 % | 1.06 | 5.1 % |
| 19 | 512 | 235 | 2 | 16 | 18 | 6.4 % | 4.6 % | 0.73 | 3.5 % |
| 20 | 323 | 152 | 1 | 17 | 18 | 4.0 % | 4.6 % | 1.15 | 5.6 % |
| 21 | 250 | 117 | 0 | 13 | 13 | 3.1 % | 3.3 % | 1.08 | 5.2 % |
| 22 | 275 | 125 | 1 | 14 | 15 | 3.4 % | 3.9 % | 1.13 | 5.5 % |
| 23 | 215 | 96 | 1 | 7 | 8 | 2.7 % | 2.1 % | 0.77 | 3.7 % |
Écrit : agregats/par_lum (5 lignes) -> s3a://user-j-hogommat-ece/bigdata_project/processed/final/agregats/par_lum/  

### par_lum  

| lum_libelle | Usagers | Accidents | Tués | Hosp. | KSI | Part usagers | Part KSI | Indice | Taux KSI |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Plein jour | 5341 | 2450 | 18 | 234 | 252 | 66.3 % | 64.8 % | 0.98 | 4.7 % |
| Crépuscule ou aube | 373 | 167 | 1 | 19 | 20 | 4.6 % | 5.1 % | 1.11 | 5.4 % |
| Nuit sans éclairage public | 96 | 43 | 0 | 2 | 2 | 1.2 % | 0.5 % | 0.43 | 2.1 % |
| Nuit avec éclairage public non allumé | 35 | 18 | 0 | 1 | 1 | 0.4 % | 0.3 % | 0.59 | 2.9 % |
| Nuit avec éclairage public allumé | 2208 | 1003 | 13 | 101 | 114 | 27.4 % | 29.3 % | 1.07 | 5.2 % |
Écrit : agregats/par_int (8 lignes) -> s3a://user-j-hogommat-ece/bigdata_project/processed/final/agregats/par_int/  

### par_int  

| int_libelle | Usagers | Accidents | Tués | Hosp. | KSI | Part usagers | Part KSI | Indice | Taux KSI |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Hors intersection | 2619 | 1179 | 5 | 104 | 109 | 32.5 % | 28.0 % | 0.86 | 4.2 % |
| Intersection en X | 2084 | 952 | 9 | 95 | 104 | 25.9 % | 26.7 % | 1.03 | 5.0 % |
| Intersection en T | 2247 | 1049 | 10 | 102 | 112 | 27.9 % | 28.8 % | 1.03 | 5.0 % |
| Intersection en Y | 465 | 216 | 5 | 23 | 28 | 5.8 % | 7.2 % | 1.25 | 6.0 % |
| Intersection à plus de 4 branches | 163 | 64 | 2 | 7 | 9 | 2.0 % | 2.3 % | 1.14 | 5.5 % |
| Giratoire | 72 | 34 | 0 | 3 | 3 | 0.9 % | 0.8 % | 0.86 | 4.2 % |
| Place | 378 | 177 | 1 | 19 | 20 | 4.7 % | 5.1 % | 1.10 | 5.3 % |
| Autre intersection | 25 | 10 | 0 | 4 | 4 | 0.3 % | 1.0 % | 3.31 | 16.0 % |

Durée totale : 109.3 s  
