# Dataset final `usagers_enrichis` (BAAC 2025, Paris)

Généré par `src/spark_final.py` le 2026-11-30 09:32 UTC.

Spark 4.3.0, master local[2]  
Entrée : s3a://user-j-hogommat-ece/bigdata_project/processed/clean/  
Entrée : caract 3,681 | lieux 6,135 | usagers 8,053 | vehicules 6,302  
Véhicules en double sur (num_acc, id_vehicule) : 0  
Usagers sans véhicule retrouvé (ou catv null) : 0  
Usagers sans accident retrouvé dans caract : 0  
Codes catv absents de catv_mode.csv : 0  
Usagers en sortie : 8,053 (entrée 8,053)  
Écrit : 8,053 lignes, 41 colonnes -> s3a://user-j-hogommat-ece/bigdata_project/processed/final/usagers_enrichis/  

| Mode | Usagers | Tués | Hospitalisés | KSI |
|---|---:|---:|---:|---:|
| Voiture (VL) | 2 938 | 0 | 31 | 31 |
| Deux-roues motorisé (2RM/3RM) | 1 691 | 13 | 120 | 133 |
| Vélo (dont VAE) | 1 227 | 5 | 83 | 88 |
| Piéton | 970 | 13 | 104 | 117 |
| Utilitaire / poids lourd | 721 | 0 | 0 | 0 |
| Trottinette / EDP motorisé | 332 | 1 | 19 | 20 |
| Bus / car | 144 | 0 | 0 | 0 |
| Autre / indéterminé | 21 | 0 | 0 | 0 |
| Tramway / train | 5 | 0 | 0 | 0 |
| EDP sans moteur | 4 | 0 | 0 | 0 |
| **Total** | 8 053 | 32 | 357 | 389 |

Durée totale : 74.1 s  
