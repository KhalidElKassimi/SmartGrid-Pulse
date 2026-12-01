# Étape 4 · Entraîner et versionner le modèle de prix

Le modèle estime le prix de l’électricité **pour la même heure H que la mesure IoT**. Par exemple, les mesures de 14 h servent à estimer le prix de 14 h. Le prix réel `electricity_price_eur_mwh` sert de cible pendant l’entraînement. Le service Cloud Run utilise la version approuvée pour calculer cette même valeur avant d’écrire dans Silver.

## Ce que Terraform prépare

La configuration [terraform/ml/main.tf](../../terraform/ml/main.tf) utilise un état propre à l’étape 4. Elle lit les sorties des [étapes 2](./2-creer-les-datasets-et-tables-bigquery.md) et [3](./3-preparer-le-batch-bronze-vers-silver.md) pour retrouver les datasets et Cloud Composer `smartgrid-airflow`.

| Ressource | Rôle dans l’étape |
| --- | --- |
| API Vertex AI | Active le registre des modèles. L’étape utilise l’API Cloud Run déjà activée par l’étape 3. |
| IAM | Le compte `smartgrid-ml-trainer` peut lire la table Silver, lancer des requêtes BigQuery et écrire dans le bucket ML. Composer peut lancer ce job et enregistrer le modèle. Le compte Cloud Build lit les sources. Terraform attribue le rôle `roles/aiplatform.serviceAgent` à l’agent Vertex AI du projet, qui accède aux artefacts et à l’image. |
| Bucket privé `smartgrid-pulse-v2-aya-ml` | Stocke les scripts versionnés, les données préparées, les rapports et les modèles. La gestion des versions GCS garde les versions précédentes du manifeste d’approbation. |
| Cloud Build et Artifact Registry | Le [script de construction partagé](../../terraform/scripts/build_image.ps1) lance Cloud Build. Il construit deux images et les publie dans le dépôt `smartgrid-batch`. L’image d’entraînement embarque Spark, LightGBM et la requête Silver. L’image de prédiction fournit le serveur associé au registre Vertex AI. |
| Cloud Run Job `smartgrid-train-price` | Exécute une tâche de **2 vCPU et 4 Gio**, avec une limite de **60 minutes**. Le [Dockerfile d’entraînement](../../ml/Dockerfile.train) installe Java, PySpark, LightGBM et les clients Google Cloud. |
| Cloud Composer | Terraform publie `train_model.py` une fois le job, ses droits et l’image de prédiction prêts. |

Spark tourne en mode local sur deux threads dans le conteneur. Le calcul utilise le quota régional Cloud Run. Les sorties Terraform donnent le chemin du bucket ML et celui du manifeste approuvé. [Quotas Cloud Run](https://docs.cloud.google.com/run/quotas)

## Ordre des exécutions

**BigQuery Silver → Composer `train_model` → Cloud Run Job avec Spark et LightGBM → sauvegarde GCS → Vertex AI Model Registry → manifeste approuvé dans GCS.**

| Ordre | Outil et fichier | Entrée et sortie |
| --- | --- | --- |
| 1. Vérifier Silver | Composer exécute [`silver_snapshot.sql`](../../ml/silver_snapshot.sql) depuis [`train_model.py`](../../ml/train_model.py). | La requête identifie le dernier `MERGE` batch qui a écrit des versions dans Silver et dont la sauvegarde GCS est confirmée dans `ops_smartgrid.pipeline_runs`. Composer transmet l’heure de référence au Cloud Run Job. |
| 2. Lire et préparer les données | Le Cloud Run Job exécute [`train_price.py`](../../ml/train_price.py) et [`training_rows.sql`](../../ml/training_rows.sql). | BigQuery lit directement `silver_smartgrid.energy_weather_clean`. La requête sélectionne les observations `BATCH` visibles au point de reprise et dont les deux prix sont renseignés. Spark reçoit les colonnes utiles et prépare les variables avec [`price_predictor.py`](../../ml/price_predictor.py). |
| 3. Entraîner et évaluer | LightGBM et Spark dans le même Cloud Run Job. | LightGBM entraîne deux modèles. Le job fait la moyenne de leurs prix et vérifie que le JSON utilisé par le service IoT reproduit le calcul. Spark mesure les erreurs sur 2017 et prépare les fichiers et le rapport pour GCS. |
| 4. Versionner le candidat | Composer et Vertex AI Model Registry. | Composer enregistre le dossier du modèle GCS et l’image publiée à partir du [Dockerfile de prédiction](../../ml/Dockerfile) et de [`serving.py`](../../ml/serving.py). Le registre conserve une version de `smartgrid-price-h` avec le résultat de la validation. [Import de modèles Vertex AI](https://docs.cloud.google.com/gemini-enterprise-agent-platform/machine-learning/model-registry/import-model) |
| 5. Publier la décision | Composer et Cloud Storage. | Quand le candidat est approuvé, Composer écrit `ml_release/current.json` avec le chemin de `price_model.json` et l’identifiant exact de la version Vertex AI. Ce manifeste est la référence que l’étape IoT utilisera. |

## Entraînement du modèle de prix

### Quel modèle est utilisé

C’est un **apprentissage supervisé de type régression**. Chaque ligne historique contient un prix réel connu, et le modèle apprend à produire une valeur numérique en €/MWh.

- **Première version déployée** · Une régression linéaire régularisée (`LinearRegression` de Spark MLlib, avec `regParam=0.01`). Elle estime une correction à partir d’une somme pondérée des variables.
- **Candidat précédent testé en local** · La moyenne de deux variantes qui combinent chacune une régression linéaire et des arbres de Spark MLlib.
- **Version 2 approuvée sur GCP** · La moyenne à 50/50 de **deux modèles LightGBM**. Chaque modèle combine des arbres de décision. Le premier estime une correction au prix annoncé. Le second estime directement le prix de H. [Paramètres de LightGBM](https://lightgbm.readthedocs.io/en/v4.6.0/Parameters.html)

### Variable dépendante à prédire

La cible métier est **`electricity_price_eur_mwh`**, le prix réel de l’électricité en Espagne pour l’heure H. Le premier modèle apprend le **résidu**, qui est l’écart entre ce prix réel et le prix annoncé la veille pour H. Le second apprend directement le prix réel de H.

```text
Correction à apprendre = prix réel de H − prix annoncé la veille pour H
Prix estimé de H       = prix annoncé la veille pour H + correction estimée
```

Si le prix annoncé pour 14 h est de 60 €/MWh et que la correction estimée est de −4 €/MWh, le premier modèle donne 56 €/MWh. Si le second donne 58 €/MWh, le candidat renvoie la moyenne, soit 57 €/MWh. Le prix réel sert à entraîner les modèles puis à mesurer leur erreur sur 2017.

### Variables indépendantes utilisées

Le modèle qui corrige le prix annoncé utilise les **13 variables** du premier tableau. Le modèle direct utilise aussi les **11 variables supplémentaires** du second tableau. Toutes viennent des champs du même message IoT de H ou de calculs à partir de ces champs. [`price_predictor.py`](../../ml/price_predictor.py)

| Variable | Ce qu’elle apporte pour l’heure H |
| --- | --- |
| `electricity_price_day_ahead_eur_mwh` | Prix annoncé la veille pour H, en €/MWh. C’est la référence et une entrée obligatoire. |
| `generation_mw` | Production électrique totale observée, en MW. |
| `pumping_consumption_mw` | Puissance consommée pour le pompage hydraulique, en MW. |
| `total_load_mw` | Charge électrique totale observée, en MW. |
| `total_load_forecast_mw` | Prévision de la charge totale, en MW. |
| `temperature_5_city_mean_c` | Température moyenne des cinq villes du jeu de données, en °C. |
| `humidity_5_city_mean_pct` | Humidité relative moyenne des cinq villes, en %. |
| `wind_speed_5_city_mean_m_s` | Vitesse moyenne du vent dans les cinq villes, en m/s. |
| `hour_sin` et `hour_cos` | Deux valeurs calculées à partir de l’heure UTC. Elles représentent le cycle de 24 heures, où 23 h et minuit sont proches. |
| `weekday_sin` et `weekday_cos` | Deux valeurs calculées à partir du jour de la semaine en UTC. Elles représentent le cycle de sept jours. |
| `temperature_squared` | Température moyenne au carré. Elle permet de représenter une relation courbe entre la température et le prix. |

`timestamp_utc` sert à calculer les variables de calendrier et à découper les périodes. Avec `country_code`, il permet de vérifier qu’il existe une seule observation par pays et par heure.

| Variables supplémentaires du modèle direct | Ce qu’elles apportent |
| --- | --- |
| `pressure_5_city_mean_hpa` et `cloud_cover_5_city_mean_pct` | Pression moyenne et couverture nuageuse moyenne. |
| `temperature_range_c` | Différence entre les températures maximale et minimale à partir des moyennes des cinq villes. |
| `wind_direction_sin` et `wind_direction_cos` | Deux valeurs calculées à partir de la direction moyenne du vent. |
| `rain_1h_5_city_mean_mm` et `snow_3h_5_city_mean_mm` | Quantité moyenne de pluie sur une heure et de neige sur trois heures. |
| `load_forecast_error_mw` | Charge observée moins charge prévue. |
| `net_production_minus_load_mw` | Production moins pompage et moins charge observée. |
| `day_of_year_sin` et `day_of_year_cos` | Position du jour dans le cycle annuel. |

### Étapes de l’entraînement

1. **Sélectionner les observations.** [`training_rows.sql`](../../ml/training_rows.sql) lit dans BigQuery Silver les versions `BATCH` valides au dernier point de reprise confirmé. La requête garde les heures de 2015 à 2017 où les deux prix sont renseignés. Spark vérifie l’unicité par pays et par heure.
2. **Préparer les variables.** [`train_price.py`](../../ml/train_price.py) calcule et assemble les 24 variables avec Spark. LightGBM apprend quelle branche suivre quand une valeur facultative est vide. Le JSON conserve ce choix pour la prédiction.
3. **Choisir les réglages sur 2016.** Les essais locaux ont validé chacun des trois derniers trimestres de 2016 en entraînant les modèles sur les heures antérieures au trimestre. Le choix a pris en compte la MAE et la RMSE. Il a retenu une paire de modèles dont les estimations sont moyennées à 50/50. Le job réutilise ces réglages pour chaque entraînement.
4. **Réentraîner sur 2015–2016.** LightGBM entraîne les deux modèles sur les **17 544 heures** et optimise l’erreur absolue. Le modèle de correction utilise 180 arbres et une observation vieille de **180 jours** compte moitié moins que la plus récente. Le modèle direct utilise 120 arbres et applique la même règle avec **365 jours**.
5. **Comparer sur 2017.** Spark compare le prix prédit au prix réel sur les **8 760 heures de 2017**. Il calcule les erreurs globales et par mois. La **MAE** est l’erreur absolue moyenne en €/MWh. La **RMSE** donne plus de poids aux gros écarts. Le candidat doit avoir une MAE plus faible et une RMSE au plus égale à celles du prix de référence et du modèle approuvé s’il existe.
6. **Vérifier le JSON et préparer la publication.** Le job compare le résultat du JSON aux prédictions natives de LightGBM pour les mêmes heures. Il sauvegarde les modèles, les variables et les scores dans GCS. Composer enregistre le candidat dans Vertex AI et met à jour `ml_release/current.json` si le candidat passe les critères.

Le JSON du nouveau candidat contient les arbres des deux modèles au format 4. L’image IoT embarque le code partagé qui lit ce format et applique le calcul vérifié pendant la validation. Si un service IoT est déjà déployé, son image doit prendre en charge le format 4 avant la publication du candidat.

## Premier entraînement et contrôle mensuel

Le DAG est programmé à **05 h UTC**. Jusqu’à la première évaluation, il regarde chaque jour si une sauvegarde Silver est confirmée. Ensuite, le premier jour de chaque mois, il compare le point de reprise et la version du code au dernier contrôle. Il lance le Cloud Run Job quand les données confirmées ou le code ont changé. Chaque exécution sauvegarde ses fichiers dans son propre dossier. Après un échec, Composer réutilise le rapport s’il est déjà publié et retrouve la version du modèle par l’identifiant du candidat.

## Sauvegardes GCS et monitoring BigQuery

| Sortie | Chemin dans le bucket ML |
| --- | --- |
| Variables préparées en Parquet | `ml_features/date=YYYY-MM-DD/attempt=…/date=YYYY-MM-DD/`. La première date correspond à l’exécution et la seconde à la date de mesure. |
| Modèles LightGBM et JSON portable | Le dossier `ml_training/date=YYYY-MM-DD/run=…/attempt=…/` contient `lightgbm_model/residual.txt`, `lightgbm_model/direct.txt` et `predictor/price_model.json`. |
| Algorithme, paramètres, volumes et scores globaux et mensuels | `ml_training/date=YYYY-MM-DD/run=…/report.json`. |
| Version approuvée et dernière décision | `ml_release/current.json` et `ml_release/last_evaluation.json`. |

[`training_monitoring.sql`](../../ml/training_monitoring.sql) écrit dans `ops_smartgrid.pipeline_runs` à chaque sous-étape `check_silver`, `spark_train`, `register_model` et `release_model`. Son `MERGE` met à jour le statut de la sous-étape si Airflow la relance. On y retrouve le point de reprise Silver, les périodes, les volumes, les scores, l’exécution Cloud Run, les URI GCS, la version Vertex AI et la décision.

## État du déploiement

Le flux ML a été déployé le 30 novembre 2026 dans `europe-west1`. Les deux images sont publiées, le Cloud Run Job `smartgrid-train-price` est prêt et Composer a importé le DAG `train_model`. Le plan Terraform après déploiement confirme que l’infrastructure correspond à la configuration. Le script de construction vérifie l’état de Cloud Build toutes les dix secondes pour rester sous le quota des lectures. [Fréquence de vérification Cloud Build](https://docs.cloud.google.com/sdk/gcloud/reference/builds/submit#--polling-interval)

Composer a lancé l’entraînement des deux modèles LightGBM sur les **17 544 heures de 2015–2016** lues dans BigQuery Silver. Le job a évalué le résultat sur les **8 760 heures de 2017**, puis Composer a publié la version approuvée `smartgrid-price-h@2` dans Vertex AI. Le manifeste GCS `ml_release/current.json` indique au service IoT quelle version et quel fichier de prédiction utiliser.

| Évaluation sur GCP en 2017 | MAE en €/MWh | RMSE en €/MWh |
| --- | ---: | ---: |
| Prix annoncé la veille | 9,46 | 12,05 |
| Régression linéaire v1 | 5,95 | 8,71 |
| LightGBM v2 | **4,90** | **8,10** |

Sur la même période, LightGBM réduit la MAE de **17,6 %** et la RMSE de **7,0 %** par rapport à la v1. Le rapport d’entraînement est disponible à l’adresse `gs://smartgrid-pulse-v2-aya-ml/ml_training/date=2026-11-30/run=fea4756ea1c7c722a1690576/report.json`.

Les tests locaux avec Spark 4.0.4 ont aussi comparé les variantes sur les **8 760 heures de 2017**.

| Modèle | MAE en €/MWh | RMSE en €/MWh |
| --- | ---: | ---: |
| Régression linéaire v1 | 5,95 | 8,71 |
| Régression et arbres, avec le même poids pour chaque heure | 5,36 | 8,67 |
| Régression et arbres, avec plus de poids aux heures récentes | 5,48 | 8,47 |
| Variante avec plus de mesures météo | 5,38 | 8,91 |
| Candidat précédent combinant les deux variantes Spark | 5,25 | 8,45 |
| Nouveau candidat combinant les deux modèles LightGBM | **4,94** | **8,13** |

En local, le candidat LightGBM réduit la MAE de **5,9 %** et la RMSE de **3,8 %** par rapport au candidat Spark précédent. Ces scores utilisent les champs disponibles dans le message de H. Avec ces champs, la MAE reste au-dessus de l’objectif de **1 à 2 €/MWh**.

## Essai historique avec un prix réel précédent

Cet essai mesure ce qu’apporterait une donnée supplémentaire. Le **prix réel de H−1** est disponible dans le CSV historique et absent du message IoT de H. Le scénario sert à mesurer ce gain sur 2017. Le déploiement du candidat IoT s’appuie sur les scores obtenus avec les champs du flux.

L’estimation part du prix réel de H−1. Elle ajoute 80 % de la variation du prix annoncé la veille entre H−1 et H. Le coefficient de **0,80** a été choisi sur les **17 543 heures de 2015–2016** disposant d’une observation précédente, en tenant compte de la MAE et de la RMSE. Le prix réel de H sert ensuite à mesurer l’erreur.

```text
Prix estimé à H = prix réel de H−1
                  + 0,80 × (prix annoncé pour H − prix annoncé pour H−1)
```

| Informations disponibles à l’heure H | MAE 2017 en €/MWh | RMSE 2017 en €/MWh |
| --- | ---: | ---: |
| Candidat LightGBM avec les entrées actuelles | 4,94 | 8,13 |
| Dernier prix réel disponible à H−1 | **1,44** | **2,67** |
| Dernier prix réel disponible à H−2, avec le même coefficient | 2,46 | 4,21 |

La validation utilise les **8 760 heures de 2017**. [`previous_hour_price.py`](../../ml/previous_hour_price.py) lit le [CSV historique du projet](../../data/raw_batch_data/energy_temperature_2015_2017.csv) et retrouve le prix de l’heure précédente pour le même pays à partir de l’heure UTC.

Le résultat de **1,44 €/MWh** correspond à ce scénario historique avec le prix réel de H−1 disponible.

Le benchmark local utilise le CSV présent dans le projet. L’option `--comparison-model` accepte le fichier `price_model.json` du candidat combiné pour reproduire aussi sa ligne dans le tableau.

```powershell
python ml/previous_hour_price.py
```
