# Architecture GCP de SmartGrid Pulse

![Schéma compact SmartGrid Pulse avec les icônes des outils et trois cadres pour Silver, la publication Gold et la restitution](./SmartGrid-Pulse-schema-GCP-compact.png)

[Consulter le PDF d’architecture](./SmartGrid-Pulse-architecture-GCP.pdf)

[Suivre le code des pipelines Composer et Cloud Run](./tech/README.md)

La section 5 détaille le modèle Gold.

SmartGrid Pulse combine un **batch historique planifié** pour les données de 2015 à 2017 et un **flux IoT simulé**, traité message par message à partir des données de 2018. Les deux parcours rejoignent le même Silver dans BigQuery. Un seul Gold alimente un seul rapport Looker Studio. Ce document décrit l’architecture cible.

- **Batch** → Cloud Storage Raw Bronze → Cloud Composer `load_history` → Cloud Run Job avec PySpark et Great Expectations → BigQuery Silver.
- **IoT** → Cloud Run Job de simulation → Pub/Sub → service Cloud Run → nettoyage, qualité et prédiction → BigQuery Silver.
- **ML** → BigQuery Silver → Cloud Composer `train_model` → Cloud Run Job avec Spark et LightGBM → fichiers GCS et Model Registry → modèle approuvé utilisé par le service Cloud Run IoT.
- **Publication** → BigQuery Silver → Cloud Composer `publish_gold` → BigQuery Gold → Looker Studio. Le chargement Gold démarre après confirmation de la sauvegarde Silver dans Cloud Storage.

## 1. Charger le batch historique dans Silver

Le dépôt des fichiers se fait directement dans le bucket **Cloud Storage Raw Bronze**. Le DAG `load_history` vérifie chaque jour si un nouveau lot complet est prêt. Cloud Composer pilote un Cloud Run Job de **2 vCPU et 4 Gio** qui exécute PySpark en mode local. Le job publie ses sorties dans GCS. Composer lance ensuite le chargement et l’export SQL dans BigQuery.

| Étape | Entrée, traitement et sortie | Sauvegarde et suivi |
| --- | --- | --- |
| 1. Détecter le lot | Composer liste les CSV sous `raw/batch/` dans le bucket Bronze. Le traitement est incrémental par chemin et génération du fichier. | Composer conserve une copie de la génération traitée et enregistre son chemin et sa taille dans `pipeline_runs`. |
| 2. Nettoyer et normaliser | Le Cloud Run Job lit la copie du CSV et les règles YAML. PySpark applique les types, vérifie les dates UTC et traite les champs vides. Les températures sont déjà en °C. | Sorties dans `batch/<lot>/attempts/<exécution>/normalized/`, par date de mesure UTC. Composer lit le manifeste et écrit les volumes et le statut dans `pipeline_runs`. |
| 3. Dédupliquer et contrôler | Dans le même job, PySpark retire les doublons exacts et isole les mesures en conflit. Great Expectations contrôle les champs obligatoires et les bornes. Les lignes valides servent au chargement Silver. | Sorties `accepted/` et `rejects/`, partitionnées par date de mesure dans GCS. Composer inscrit les compteurs dans `pipeline_runs`. BigQuery écrit le détail dans `data_quality_rejects`. |
| 4. Charger Silver | BigQuery charge les Parquet dans Staging avec un schéma compatible, puis applique le `MERGE` SCD 2 dans `silver_smartgrid.energy_weather_clean`. Silver garde les champs requis et l’historique des corrections. | Composer écrit les partitions, le nombre de lignes et le statut du chargement dans `pipeline_runs`. |
| 5. Sauvegarder Silver | Composer lance `EXPORT DATA` avec le client BigQuery. Chaque date touchée reçoit les nouvelles versions et les versions clôturées du lot en Parquet. Le manifeste identifie les changements exportés. | `silver/batch/`, par date de mesure UTC et `run_id`. Composer écrit l’URI, l’heure de lecture et le statut dans `pipeline_runs`. |

Une fois la copie confirmée, le premier `train_model` peut partir au prochain passage de Composer. Le DAG `publish_gold` utilisera aussi cette confirmation pour la fenêtre chargée. [Fiche de l’étape 3](./etapes/3-preparer-le-batch-bronze-vers-silver.md)

## 2. Traiter le flux IoT en temps réel jusqu’à Silver

Le **Cloud Run Job de simulation** lit [les 8 757 événements IoT de 2018](../data/raw_event_data/events_2018.ndjson) et les publie à la cadence choisie. Chaque événement reprend 22 champs du CSV horaire, avec `timestamp_utc` pour l’heure de mesure et `event_id` pour l’identifiant de l’événement. Le prix réel `electricity_price_eur_mwh` sert de cible pour le modèle et se lit dans l’historique. Les températures et les autres mesures météo sont déjà agrégées selon les mêmes règles que pour le CSV batch. L’heure de publication Pub/Sub permet de mesurer le délai réel du traitement.

| Étape | Entrée, traitement et sortie | Sauvegarde et suivi |
| --- | --- | --- |
| 1. Publier | Le simulateur envoie chaque événement au topic Pub/Sub `grid-telemetry-topic`. Son point de reprise avance après confirmation de la publication. | Manifeste et point de reprise dans `iot_published/`, par date de mesure UTC. Le Cloud Run Job écrit les événements publiés et les erreurs dans `pipeline_runs`. |
| 2. Archiver et livrer | Deux abonnements archivent le brut dans BigQuery Bronze et Cloud Storage. En parallèle, un abonnement push authentifié transmet le même événement au service Cloud Run. Les échecs répétés de livraison vont dans la DLQ. | Archive brute Avro dans `raw/iot/`, datée en UTC, avec les métadonnées Pub/Sub. Pub/Sub indique l’état de livraison de chaque abonnement. |
| 3. Nettoyer et contrôler | Cloud Run nettoie, déduplique et applique Great Expectations avec le même contrat qualité que le batch. Il écrit les mesures valides dans la table de préparation BigQuery, avec `event_id` comme identifiant de reprise. | Copies dans `iot_normalized/` et `iot_prepared/`, par date de mesure UTC. Cloud Run écrit les compteurs dans `pipeline_runs` et le détail dans `data_quality_rejects` avant d’acquitter un message rejeté. |
| 4. Prédire | Cloud Run reprend la mesure préparée de l’heure H, charge le modèle approuvé depuis Cloud Storage et estime le prix de cette même heure. La sortie contient l’heure mesurée, le prix estimé, l’heure d’émission et la version du modèle. | Prévisions dans `iot_predictions/`, par date de mesure UTC. Cloud Run inscrit la version et le statut dans `pipeline_runs`. Si la prédiction échoue, la reprise utilise la préparation sauvegardée. |
| 5. Écrire dans Silver | **Après la prédiction**, BigQuery ajoute la ligne IoT dans `silver_smartgrid.energy_weather_clean`. `timestamp_utc` reste l’heure H et le prix estimé de H renseigne `electricity_price_eur_mwh`. `source = SIMULATED_IOT` indique la provenance de la valeur. Les `MERGE` permettent de relancer l’écriture sans créer de doublons. | Le service Cloud Run écrit le nombre de lignes et le résultat de la transaction dans `pipeline_runs`. |
| 6. Sauvegarder Silver | Après confirmation de l’écriture, la fonction `backup_silver_event` du service Cloud Run relit les lignes Silver par `event_id` et crée un fichier NDJSON et un manifeste. | `silver/iot/date=<date de mesure UTC>/event=<event_id>/`. Cloud Run écrit l’URI, l’heure de lecture, le nombre de lignes et le statut de la copie dans `pipeline_runs`. |
| 7. Confirmer la sauvegarde pour Gold | Cloud Run écrit le statut `backup_silver` dans BigQuery après la copie. | Le DAG `publish_gold` lit ces confirmations toutes les cinq minutes. |

Le temps réel concerne le trajet **Pub/Sub → Cloud Run → BigQuery Silver**, traité à chaque événement. Gold dépend ensuite du démarrage du DAG `publish_gold` et le rapport de la fraîcheur configurée dans Looker Studio. [Fiche de l’étape 5](./etapes/5-preparer-le-flux-iot-vers-silver.md)

## 3. Appliquer les mêmes règles de qualité aux deux parcours

Le Cloud Run Job du batch et le service Cloud Run IoT partagent le [contrat YAML de qualité](../batch/quality_rules.yaml). Le service IoT applique aussi [ses règles 2018](../iot/quality_rules.yaml). Les traitements normalisent les données, gèrent les doublons et appliquent les contrôles Great Expectations. Le manifeste du batch indique la version des règles utilisée.

La charge et la météo agrégée ont une clé métier par pays et heure UTC. Dans les données météo brutes, la clé est la ville et l’heure UTC avant agrégation. Un doublon exact est compté et écarté. Des valeurs différentes sur la même clé sont isolées pour vérification. Pour une correction validée à historiser selon la règle **SCD 2**, la version précédente est clôturée et la version corrigée devient la version active dans Silver. Le flux utilise aussi `event_id` pour reconnaître les nouvelles livraisons du même événement.

`silver_smartgrid.energy_weather_clean` est l’unique table Silver. Elle reprend les 23 colonnes du CSV batch et ajoute `event_id`, `source`, `valid_from`, `valid_to` et `is_current`. Ses partitions correspondent aux dates UTC de `timestamp_utc`. Le `MERGE` garde chaque version directement dans cette table.

Par exemple, une humidité hors de l’intervalle 0–100 produit un rejet avec la règle, le motif et l’identifiant disponible dans `ops_smartgrid.data_quality_rejects`. `ops_smartgrid.pipeline_runs` garde les compteurs et les statuts de chaque étape, avec le `run_id` ou l’`event_id` pour retrouver les lignes et leurs copies.

## 4. Entraîner et mettre à jour le modèle

**Le DAG `train_model` entraîne le modèle à partir de BigQuery Silver.** Composer confirme le dernier chargement batch sauvegardé et lance le Cloud Run Job `smartgrid-train-price`. Le job lit directement `silver_smartgrid.energy_weather_clean` avec une requête BigQuery qui sélectionne les versions `BATCH` valides à ce point de reprise. Dans le conteneur, Spark prépare les variables, LightGBM entraîne deux modèles sur **2015–2016** et Spark calcule les métriques sur **2017**. Pour une ligne de l’heure H, les entrées sont les champs disponibles à H et la cible est `electricity_price_eur_mwh` de la même heure.

1. Le Cloud Run Job sauvegarde d’abord les variables dans `ml_features/` et le modèle dans `ml_training/`. Il publie ensuite le rapport des scores. Les sorties sont datées dans Cloud Storage.
2. Le DAG enregistre le candidat dans **Model Registry**, dans **Gemini Enterprise Agent Platform**. Google appelait ce registre **Vertex AI Model Registry**. Après validation, le manifeste `ml_release/current.json` indique la version approuvée et l’emplacement du modèle dans Cloud Storage. Le service Cloud Run lit le fichier `price_model.json` dans GCS et calcule le prix pour l’heure H. [Noms des services dans la console Google Cloud](https://docs.cloud.google.com/gemini-enterprise-agent-platform/vertex-ai-name-changes)
3. Ensuite, `train_model` vérifie chaque mois si les données confirmées de Silver ou les scripts ont changé. Une estimation LightGBM corrige le prix annoncé pour H et l’autre prédit directement le prix de H. Le candidat prend leur moyenne. Le rapport compare les scores globaux et mensuels au prix annoncé la veille et au modèle actif sur les mêmes heures. Une MAE plus faible et une RMSE au plus égale aux références permettent l’approbation.

Le DAG écrit dans `ops_smartgrid.pipeline_runs` les tables sources, la période, les volumes, les scores, les versions et la décision de mise en service. [Fiche de l’étape 4](./etapes/4-entrainer-et-versionner-le-modele-de-prix.md)

## 5. Construire Gold et alimenter Looker Studio

**BigQuery Silver → Cloud Composer `publish_gold` → BigQuery Gold → Looker Studio**

1. Toutes les cinq minutes, le DAG repère dans `pipeline_runs` les lots batch et les événements IoT sauvegardés qui attendent leur publication.
2. Composer lance le SQL de publication. **BigQuery lit les versions confirmées dans la table Silver**, à partir de la fenêtre du batch ou de l’identifiant de l’événement IoT. Cloud Storage sert à restaurer Silver en cas de besoin.
3. BigQuery alimente les dimensions et l’unique table de faits `Fact_Energy_KPI` dans `gold_smartgrid`. Le Silver fournit les observations et les prévisions nettoyées.
4. Le DAG écrit le statut, la durée, les volumes et l’heure de publication dans `ops_smartgrid.pipeline_runs`. **Un seul rapport Looker Studio** lit Gold pour afficher les mesures d’énergie, le lien entre météo et demande, et les résultats des prévisions. Le monitoring se consulte dans les tables BigQuery `ops_smartgrid`.

### Table de faits unique

`Fact_Energy_KPI` contient une ligne par **pays et heure UTC**. `generation_mw` donne la production totale, `pumping_consumption_mw` la puissance de pompage et `total_load_mw` la charge réelle. La prévision de charge et le prix annoncé la veille pour H ont leurs propres colonnes.

Le [CSV énergie et météo](../data/raw_batch_data/energy_temperature_2015_2017.csv) fournit les KPI agrégés et la météo sur une ligne par heure.

Gold publie les deux prix dans `price_actual_eur_mwh` : le prix réel pour le batch et le prix prédit pour l’IoT. Malgré le nom de la colonne, le prix IoT reste une estimation. La colonne `source` permet de les distinguer et `model_version` indique le modèle utilisé. Les prix concernent l’heure H de la ligne Silver.

Chaque ligne référence les dimensions par leurs identifiants. Le SQL de publication associe les mesures énergétiques, les estimations et la météo agrégée des cinq villes par pays et heure UTC.

### Dimensions d’analyse

| Table | Ce que représente une ligne |
| --- | --- |
| `Dim_Date_Time` | Une heure UTC, avec la date, le jour de la semaine, le mois, le trimestre et l’année. |

### Dimensions météo

Chaque dimension numérique garde un **identifiant par valeur exacte**, la valeur dans son unité et un libellé pour les filtres. Deux températures différentes peuvent donc avoir le même libellé. Les libellés et leurs seuils servent à l’analyse dans le rapport. Pour la température, les seuils proposés sont **Froid** sous 10 °C, **Doux** de 10 °C à moins de 25 °C et **Chaud** à partir de 25 °C.

Par exemple, `Dim_Temperature` contient `temperature_id`, `temperature_c` et `temperature_label`. `Dim_Pressure` contient `pressure_id`, `pressure_hpa` et `pressure_label`.

| Dimension | Valeur et exemple de libellé | Référence dans `Fact_Energy_KPI` |
| --- | --- | --- |
| `Dim_Temperature` | Valeur en °C. Par exemple, `27,4` et « Chaud ». | `temperature_mean_id`, `temperature_min_id`, `temperature_max_id` |
| `Dim_Pressure` | Valeur en hPa. Libellés « Basse », « Normale », « Élevée ». | `pressure_id` |
| `Dim_Humidity` | Valeur en %. Libellés « Faible », « Modérée », « Élevée ». | `humidity_id` |
| `Dim_Wind_Speed` | Valeur en m/s. Libellés « Calme », « Faible », « Modéré », « Fort ». | `wind_speed_id` |
| `Dim_Wind_Direction` | Angle en degrés et libellé de direction, par exemple « Nord-Est ». | `wind_direction_id` |
| `Dim_Precipitation` | Type de précipitation, durée en heures et valeur en mm. Libellés « Aucune », « Faible », « Modérée », « Forte ». | `rain_1h_id`, `rain_3h_id`, `snow_3h_id` |
| `Dim_Cloud_Cover` | Valeur en % et libellé de couverture nuageuse, par exemple « Faible ». | `cloud_cover_id` |
| `Dim_Weather` | Code et libellé de la condition dominante, par exemple `800` pour « Ciel dégagé ». | `weather_code` |

`Dim_Weather` utilise les codes de `weather_id_mode`. Le batch historique contient 26 codes et le flux IoT en contient 22. Pour une valeur météo indisponible, la dimension concernée utilise une entrée « Inconnue », avec une valeur vide pour les mesures numériques. C’est le cas pour la direction du vent sur six événements IoT.

### Analyse dans Looker Studio

La vue `vw_demand_weather` expose `total_load_mw` et la température exacte pour calculer la corrélation. Le libellé sert à filtrer par groupe. Le rapport peut afficher un point par heure où la charge réelle est renseignée. Les colonnes de prix permettent d’afficher séparément le prix réel, le prix annoncé la veille et le prix prédit pour H. [Fiche de l’étape 6](./etapes/6-publier-silver-dans-bigquery-gold.md)

## 6. Documenter les tables dans Dataplex

BigQuery fournit les entrées techniques à Dataplex, appelé Knowledge Catalog dans la console. Terraform y publie la **Fiche de gouvernance SmartGrid Pulse** pour Bronze, Silver, Gold et Ops. Dans Gold, elle couvre le dataset, la table de faits, les neuf dimensions et la vue d’analyse. [Fiche de l’étape 7](./etapes/7-deployer-dataplex-et-documenter-gold.md)

Pour `gold_smartgrid.Fact_Energy_KPI`, la fiche précise la clé pays et heure UTC, la version du modèle pour les lignes IoT, les unités des colonnes de mesure et la provenance des observations dans `silver_smartgrid.energy_weather_clean` via le DAG `publish_gold`. L’API Data Lineage permet de suivre les liens entre ces tables.

## 7. Préparer les ressources GCP avec Terraform

Terraform crée les ressources GCP utilisées par cette architecture. Chaque bloc conserve son état local. Terraform s’authentifie avec les identifiants ADC configurés. Le script de construction des images utilise aussi la session `gcloud`.

L’ordre de mise en place est le suivant.

1. Créer le bucket Raw et y déposer le CSV historique et les événements IoT dans leurs dossiers `raw/`.
2. Créer les datasets et tables BigQuery pour Bronze, Staging, Silver et le monitoring.
3. Préparer les comptes de service, le bucket de travail, Artifact Registry et le Cloud Run Job du batch. Créer l’environnement Cloud Composer partagé et y publier `load_history`.
4. Préparer le Cloud Run Job d’entraînement, le stockage des modèles et Model Registry. Construire les images avec Cloud Build avant de publier `train_model` dans Composer.
5. Préparer le Cloud Run Job de simulation, le service Cloud Run IoT, le topic et les abonnements Pub/Sub.
6. Déployer les tables Gold et le DAG `publish_gold` avec [Terraform Gold](../terraform/gold/main.tf).
7. Déployer les fiches de gouvernance et la traçabilité avec [Terraform Dataplex](../terraform/dataplex/main.tf).
