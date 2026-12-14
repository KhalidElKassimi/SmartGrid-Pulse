# SmartGrid Pulse

SmartGrid Pulse est un projet de traitement et d’analyse de données d’électricité et de météo sur Google Cloud. Il combine :

- un **traitement batch** des données historiques de 2015 à 2017 ;
- un **modèle de machine learning** qui estime le prix de l’électricité pour une heure donnée ;
- un **flux IoT simulé** qui envoie les données de 2018 une ligne à la fois ;
- une couche **Gold** destinée à l’analyse et aux rapports Looker Studio.

Une ligne représente une heure en UTC pour un pays. Elle peut contenir, par exemple, la charge électrique, la production, la température et le prix de l’électricité.

## Architecture

### Vue 1 — Services et outils utilisés

Ce schéma présente les services Google Cloud et les outils utilisés par chaque partie du projet.

![Architecture GCP de SmartGrid Pulse avec les flux batch et IoT, le modèle Spark ML GBTRegressor et les couches Silver et Gold](./docs/SmartGrid-Pulse-GCP-cadres-GBTRegressor.png)

| Service ou outil | Définition | Utilisation dans le projet |
| --- | --- | --- |
| **Cloud Storage (GCS)** | Service de stockage de fichiers, organisés dans des espaces appelés *buckets*. | Conserve les fichiers d’entrée, les résultats des traitements, les modèles et les sauvegardes Silver. |
| **Cloud Composer / Airflow** | Service qui héberge Airflow, un outil d’orchestration : il lance et suit des tâches selon un ordre et un calendrier. | Les DAG `load_history`, `train_model` et `publish_gold` organisent respectivement le batch, l’entraînement et la publication Gold. Un **DAG** décrit les tâches à exécuter et leurs dépendances. |
| **Cloud Run Job** | Programme lancé pour effectuer un travail, puis s’arrêter. | Exécute le nettoyage batch, l’entraînement du modèle et le simulateur IoT. |
| **Cloud Run Service** | Programme disponible pour recevoir et traiter des requêtes. | `smartgrid-iot-processor` reçoit les messages transmis par Pub/Sub et traite chaque ligne IoT. |
| **Pub/Sub** | Service de messagerie qui reçoit les messages dans un *topic* et les distribue à des abonnements. | Transmet les messages du simulateur au service IoT et aux destinations d’archivage Bronze. Les échecs répétés peuvent être envoyés vers la **DLQ**, une destination pour les messages non livrés. |
| **BigQuery** | Service qui stocke et interroge des données dans des tables. | Contient les tables Bronze, Staging, Silver, Gold et les tables de suivi. |
| **SQL** | Langage utilisé pour lire ou modifier des données dans les tables. | BigQuery exécute les requêtes de préparation, de fusion dans Silver et de publication dans Gold. |
| **PySpark / Spark** | Outils de traitement de données permettant de lire et transformer des ensembles de lignes. | Le job batch utilise PySpark pour nettoyer le CSV ; le job ML utilise Spark pour préparer les données et calculer des métriques. |
| **Great Expectations** | Outil qui vérifie que les données respectent des règles de qualité. | Contrôle notamment les champs obligatoires et les limites des valeurs dans les parcours batch et IoT. |
| **Spark ML** | Bibliothèque de machine learning de Spark. | Entraîne un modèle à arbres pour estimer la correction au prix annoncé. |
| **Vertex AI Model Registry** | Registre Google Cloud qui conserve les références et les versions des modèles. | Enregistre chaque candidat entraîné. Le service IoT lit ensuite le fichier du modèle approuvé dans Cloud Storage. |
| **Looker Studio** | Outil de création de rapports et de graphiques. | Peut lire la vue BigQuery Gold pour visualiser les données d’énergie, de météo et de prix. Le rapport est à configurer séparément. |
| **Dataplex / Knowledge Catalog** | Service de catalogue et de gouvernance des données. | Documente les tables et leur provenance ; la partie Dataplex du projet est facultative. |
| **Terraform** | Outil qui décrit et déploie des ressources d’infrastructure à partir de fichiers de configuration. | Crée les ressources GCP et configure leurs accès. |
| **Cloud Build / Artifact Registry** | Cloud Build construit des images de conteneurs ; Artifact Registry les stocke. | Construisent et conservent les images utilisées par les jobs et le service Cloud Run. |
| **IAM** | Système Google Cloud de gestion des identités et des permissions. | Définit quels comptes de service peuvent lire, écrire ou appeler les ressources du projet. |

### Vue 2 — Enchaînement des traitements

Ce schéma met l’accent sur le trajet des données : des fichiers d’entrée jusqu’à Silver, puis Gold et le rapport.

```mermaid
flowchart LR
    subgraph BATCH["Batch : historique 2015 à 2017"]
        direction LR
        CSV["Fichier CSV historique<br/>déposé par Terraform"] --> B["Cloud Storage<br/>zone Bronze"]
        B -->|"nouvelle génération détectée"| C["Composer<br/>DAG load_history<br/>copie le fichier, appelle les API"]
        C -->|"lance le job, attend manifest.json"| BC["Job Cloud Run<br/>smartgrid-batch-clean-history<br/>lancé par Composer, nettoie le CSV"]
        BC -->|"fichiers acceptés"| ST["BigQuery Staging<br/>chargé par Composer (job de chargement)"]
        ST -->|"MERGE SCD 2"| S["BigQuery Silver<br/>fusionné par Composer (requête MERGE)"]
    end

    subgraph ML["Machine learning : modèle de prix"]
        direction LR
        T["Composer lance le job Cloud Run<br/>smartgrid-train-price<br/>qui lit Silver et entraîne Spark ML"] --> M["Cloud Storage<br/>modèle approuvé<br/>current.json"]
    end

    subgraph IOT["Flux IoT : 2018, une ligne à la fois"]
        direction LR
        I["Fichier NDJSON 2018"] --> SIM["Job Cloud Run<br/>smartgrid-iot-simulator<br/>publie chaque ligne"]
        SIM --> P["Pub/Sub<br/>grid-telemetry-topic"]
        P --> PROC["Service Cloud Run<br/>smartgrid-iot-processor<br/>traite chaque message"]
    end

    S -->|"lignes Silver lues au snapshot"| T
    M -->|"lu par le processeur"| PROC
    PROC -->|"requête MERGE dans Silver"| S

    S -->|"EXPORT DATA en Parquet"| SAVE["Cloud Storage<br/>sauvegardes Silver"]
    SAVE -->|"manifest de sauvegarde"| CHECK["BigQuery Ops<br/>confirmations de sauvegarde"]
    CHECK -->|"reçus publish_backup absents"| G["Composer<br/>DAG publish_gold<br/>lance la requête de publication"]
    S --> G
    G -->|"MERGE dans faits et dimensions"| GOLD["BigQuery Gold<br/>faits, dimensions, vue"]
    GOLD --> L["Looker Studio<br/>lit la vue Gold"]
```

Le schéma décrit le fonctionnement prévu par le code. Terraform crée les ressources ; les traitements doivent ensuite être exécutés. Le rapport Looker Studio est à configurer séparément.

### 1. Batch : charger l’historique

1. Terraform dépose le [CSV historique](./data/raw_batch_data/energy_temperature_2015_2017.csv) dans Cloud Storage, dans le dossier Bronze.
2. Le DAG Airflow `load_history`, hébergé par Cloud Composer, détecte les CSV et conserve une copie de la version choisie.
3. Le job Cloud Run `smartgrid-batch-clean-history` exécute [clean_history.py](./batch/clean_history.py). Il applique les [règles de qualité](./batch/quality_rules.yaml), puis écrit les lignes acceptées, les rejets et un manifeste de résultats dans Cloud Storage.
4. Composer charge ces résultats dans les tables BigQuery **Staging**, puis lance [merge_silver.sql](./batch/merge_silver.sql). Cette requête écrit les lignes dans Silver. Si une ligne batch est corrigée, elle conserve l’ancienne version et crée la nouvelle : c’est la gestion **SCD2**.
5. Composer sauvegarde les changements Silver dans Cloud Storage et enregistre la confirmation dans la table de suivi.

### 2. ML : entraîner le modèle de prix

Le DAG `train_model` choisit un état de Silver issu d’un lot batch sauvegardé, puis lance le job Cloud Run `smartgrid-train-price`. Le job lit les lignes historiques dans BigQuery Silver : il apprend sur 2015–2016 et évalue ses résultats sur 2017.

Le candidat utilise un **GBTRegressor Spark ML** pour estimer une correction au prix annoncé la veille. Le candidat est comparé aux références avec les métriques **MAE** et **RMSE**. S’il est approuvé, Composer met à jour `ml_release/current.json` dans le bucket ML. Ce fichier indique au service IoT quelle version utiliser. Le modèle LightGBM précédemment approuvé reste actif jusqu'à l'approbation d'un nouveau candidat.

Le modèle estime le prix de **la même heure** que la ligne reçue : les données de 08 h servent à estimer le prix de 08 h.

### 3. IoT : traiter une ligne à la fois

1. Le job `smartgrid-iot-simulator` lit le [fichier NDJSON de 2018](./data/raw_event_data/events_2018.ndjson) et publie ses lignes dans le topic Pub/Sub `grid-telemetry-topic`.
2. Pub/Sub transmet chaque message au service Cloud Run `smartgrid-iot-processor`. D’autres abonnements conservent des copies brutes dans BigQuery et Cloud Storage.
3. Le service vérifie l’identifiant et le contenu du message, applique les règles de qualité, prépare la ligne dans Staging et utilise le modèle approuvé pour estimer son prix.
4. Il ajoute la ligne et son prix estimé dans Silver, puis sauvegarde la ligne et son manifeste dans Cloud Storage.

Le flux IoT utilise les colonnes d’historique de Silver, mais **ne crée pas de nouvelle version SCD2 pour une correction** : si une autre ligne occupe déjà le même pays et la même heure, l’événement est rejeté. Une nouvelle livraison du même événement déjà traité est reconnue.

### 4. Gold : préparer les données pour l’analyse

Le DAG `publish_gold` lit les confirmations de sauvegarde Silver dans `ops_smartgrid.pipeline_runs`. Pour chaque sauvegarde prête et non encore publiée, BigQuery lit les valeurs correspondantes **dans la table Silver**, puis met à jour les dimensions et la table de faits Gold. La copie Cloud Storage sert de sauvegarde ; elle n’est pas la source des valeurs publiées.

La vue `gold_smartgrid.vw_demand_weather` rassemble les informations nécessaires aux analyses. Un rapport Looker Studio peut la lire.

Dans Gold, `price_actual_eur_mwh` contient :

| `source` | Contenu de `price_actual_eur_mwh` |
| --- | --- |
| `BATCH` | Prix réel présent dans les données historiques. |
| `SIMULATED_IOT` | Prix estimé par le modèle pour l’heure de la ligne. |

Malgré le nom de la colonne, le prix IoT reste une **estimation**. `model_version` identifie le modèle utilisé ; `price_day_ahead_eur_mwh` contient séparément le prix annoncé la veille.

#### Schéma en étoile de Gold

Gold est organisé autour d’une **table de faits**, `Fact_Energy_KPI`, reliée à neuf **tables de dimensions**. La table de faits contient les indicateurs d’énergie et de prix pour un pays et une heure UTC. Les dimensions apportent des informations pour décrire et filtrer cette ligne, comme la date, la température ou la météo.

Le schéma montre les colonnes de chaque table : la table de faits est au centre et les dimensions sont disposées autour. Leurs types sont définis dans [schemas.tf](./terraform/gold/schemas.tf).

![Schéma en étoile de Gold : Fact_Energy_KPI au centre, entourée de ses neuf dimensions](./docs/schema-etoile-gold.svg)

[Agrandir le schéma](./docs/schema-etoile-gold.svg)

Les traits représentent les liens entre les tables. Dans la table de faits, les colonnes suivantes permettent de retrouver les informations des dimensions :

| Dimension | Colonne dans la dimension | Colonne ou colonnes dans `Fact_Energy_KPI` |
| --- | --- | --- |
| `Dim_Date_Time` | `date_time_id` | `date_time_id` |
| `Dim_Temperature` | `temperature_id` | `temperature_mean_id`<br>`temperature_min_id`<br>`temperature_max_id` |
| `Dim_Pressure` | `pressure_id` | `pressure_id` |
| `Dim_Humidity` | `humidity_id` | `humidity_id` |
| `Dim_Wind_Speed` | `wind_speed_id` | `wind_speed_id` |
| `Dim_Wind_Direction` | `wind_direction_id` | `wind_direction_id` |
| `Dim_Precipitation` | `precipitation_id` | `rain_1h_id`<br>`rain_3h_id`<br>`snow_3h_id` |
| `Dim_Cloud_Cover` | `cloud_cover_id` | `cloud_cover_id` |
| `Dim_Weather` | `weather_code` | `weather_code` |

Par exemple, la ligne de faits pour l’Espagne à 08 h contient la charge et le prix de cette heure. Son `temperature_mean_id` permet de retrouver dans `Dim_Temperature` la température moyenne et son libellé, comme « Doux ». Plusieurs lignes de faits peuvent pointer vers la même ligne de dimension.

Les trois colonnes `temperature_mean_id`, `temperature_min_id` et `temperature_max_id` pointent vers la **même table** `Dim_Temperature`, pour trois rôles différents. De même, `rain_1h_id`, `rain_3h_id` et `snow_3h_id` pointent vers `Dim_Precipitation`. Ces liens décrivent les jointures utilisées par la [vue Gold](./gold/demand_weather.sql) ; le schéma ne déclare pas de contraintes de clés étrangères dans BigQuery.

### 5. Suivi et gouvernance

La table BigQuery `ops_smartgrid.pipeline_runs` conserve les statuts, compteurs, identifiants et chemins utiles des traitements. La table `ops_smartgrid.data_quality_rejects` conserve le détail des lignes rejetées.

Le module Terraform Dataplex, facultatif, publie des fiches de gouvernance et des liens de traçabilité entre Silver et Gold.

## Organisation du dépôt

| Dossier | Contenu |
| --- | --- |
| [data](./data/) | Fichiers d’entrée historiques et IoT. |
| [batch](./batch/) | DAG batch, script de nettoyage, règles et requêtes Silver. |
| [ml](./ml/) | Entraînement, préparation des variables et calcul de prédiction. |
| [iot](./iot/) | Simulateur, service de traitement, règles et requêtes IoT. |
| [gold](./gold/) | DAG et SQL de publication Gold, définition de la vue. |
| [terraform](./terraform/) | Infrastructure GCP, organisée en plusieurs configurations. |
| [docs](./docs/) | Architecture, dictionnaire de données et explications détaillées. |

## Déployer sur Google Cloud

### Avant de commencer

Les commandes suivantes s’exécutent dans **PowerShell depuis la racine du dépôt**. Elles décrivent un déploiement dans un projet GCP existant ; elles ne sont pas exécutées automatiquement par ce README.

Il faut :

- un projet Google Cloud avec la facturation activée et des quotas suffisants, notamment pour Cloud Composer et Cloud Run ;
- des permissions pour activer les API, créer les ressources, gérer les comptes de service et leurs accès IAM, et lancer Cloud Build ;
- [Terraform](https://developer.hashicorp.com/terraform/install) **1.5 ou supérieur**, Google Cloud CLI avec `gcloud` et `bq`, et Windows PowerShell. Les scripts de construction d’images sont exécutés par Terraform avec PowerShell et `gcloud` ;
- les deux fichiers présents dans `data/raw_batch_data/` et `data/raw_event_data/` : Terraform les téléverse lors de la première étape.

**Coût :** Cloud Composer, Cloud Run, Cloud Build, BigQuery, le stockage et les autres services peuvent générer des frais. Vérifie le budget et les quotas avant de lancer les commandes.

**État Terraform :** chaque configuration utilise un état **local** distinct sous `terraform/`. Les modules suivants lisent les états des modules précédents. Conserve-les dans un emplacement sécurisé pour les prochains déploiements, mais ne les publie pas dans Git : ils peuvent contenir des informations sensibles. Le [`.gitignore` Terraform](./terraform/.gitignore) exclut ces états et les plans. Pour travailler à plusieurs, prévois une gestion sécurisée et partagée de l’état avant de modifier cette configuration.

Si les ressources existent déjà, ne pars pas d’un clone sans les états correspondants comme s’il s’agissait d’un nouveau projet : Terraform pourrait proposer de recréer des ressources ou entrer en conflit avec elles. Récupère les états de façon sécurisée, puis examine le plan avant toute modification. Si un état est perdu, il faut d’abord organiser la reprise ou l’import des ressources existantes.

> Les modules `batch`, `ml`, `iot`, `gold` et `dataplex` utilisent `europe-west1` dans leur configuration. Les instructions ci-dessous gardent donc cette région pour tous les modules.

### 1. Authentifier et choisir le projet

Remplace la valeur de `$ProjectId` par ton identifiant de projet GCP :

```powershell
$ProjectId = "MON_PROJET_GCP"
$Region = "europe-west1"

gcloud auth login
gcloud auth application-default login
gcloud config set project $ProjectId
gcloud auth application-default set-quota-project $ProjectId
```

`gcloud auth login` authentifie les commandes `gcloud`, notamment celles lancées par les scripts de construction. Les **Application Default Credentials** (ADC) sont utilisés par Terraform et les clients Google Cloud. Les deux authentifications peuvent demander une connexion dans le navigateur.

Active les API nécessaires aux ressources de base si elles ne sont pas déjà actives :

```powershell
gcloud services enable serviceusage.googleapis.com bigquery.googleapis.com storage.googleapis.com cloudresourcemanager.googleapis.com --project=$ProjectId
```

Les autres API déclarées par les modules sont activées par Terraform. Si une commande échoue, corrige l’erreur avant de passer à la suite.

### 2. Créer le stockage Bronze et les tables BigQuery de base

La configuration racine crée le bucket Bronze, y dépose les deux fichiers d’entrée et crée les datasets et tables BigQuery de base.

```powershell
terraform '-chdir=terraform' init
terraform '-chdir=terraform' validate
terraform '-chdir=terraform' plan "-var=project_id=$ProjectId" '-out=foundation.tfplan'
```

Lis le plan : il indique les créations et les modifications prévues. Après vérification, applique ce plan :

```powershell
terraform '-chdir=terraform' apply 'foundation.tfplan'
terraform '-chdir=terraform' output
```

Le bucket d’entrée est nommé à partir de l’identifiant du projet : `gs://<PROJECT_ID>-raw-bronze`. Les noms de buckets Cloud Storage doivent être disponibles globalement.

### 3. Déployer le batch et Composer

Ce module crée notamment le bucket de travail batch, le job de nettoyage, les tables Staging et l’environnement Composer `smartgrid-airflow`. Il construit aussi l’image du job avec Cloud Build et publie le DAG `load_history`.

```powershell
terraform '-chdir=terraform\batch' init
terraform '-chdir=terraform\batch' validate
terraform '-chdir=terraform\batch' plan '-out=batch.tfplan'
```

Après vérification du plan :

```powershell
terraform '-chdir=terraform\batch' apply 'batch.tfplan'
```

La création de Composer peut prendre du temps. Attends que l’environnement soit prêt et que le DAG soit visible dans Airflow avant de poursuivre.

### 4. Charger l’historique dans Silver

Le DAG `load_history` est programmé à 02 h UTC. Pour le lancer sans attendre cet horaire :

```powershell
gcloud composer environments run smartgrid-airflow --location=$Region --project=$ProjectId dags trigger -- load_history
```

Cette commande **déclenche** le DAG ; elle ne garantit pas que son traitement est terminé. Dans l’interface Airflow, attends la fin de l’exécution. Dans BigQuery, vérifie aussi `pipeline_name = 'load_history'`, `step = 'backup_silver'` et `status = 'SUCCEEDED'` dans `ops_smartgrid.pipeline_runs`. Le modèle attend une sauvegarde réussie d’un lot ayant modifié Silver.

### 5. Déployer et entraîner le modèle

Le module ML construit les images, crée le job d’entraînement et publie le DAG `train_model` dans Composer :

```powershell
terraform '-chdir=terraform\ml' init
terraform '-chdir=terraform\ml' validate
terraform '-chdir=terraform\ml' plan '-out=ml.tfplan'
```

Après vérification du plan :

```powershell
terraform '-chdir=terraform\ml' apply 'ml.tfplan'
```

Une fois le DAG importé dans Airflow et le batch sauvegardé, déclenche l’entraînement :

```powershell
gcloud composer environments run smartgrid-airflow --location=$Region --project=$ProjectId dags trigger -- train_model
```

Attends la fin du DAG et vérifie `train_model / release_model` dans la table de suivi. Un candidat refusé n’est pas automatiquement activé. Pour vérifier que le fichier du modèle actif est disponible :

```powershell
gcloud storage cat "gs://${ProjectId}-ml/ml_release/current.json"
```

Le fichier doit contenir notamment `model_version` et `predictor_uri`. S’il n’existe pas, consulte le rapport d’entraînement et la décision `release_model` avant de lancer le simulateur IoT.

### 6. Déployer Gold et publier le batch

Ce module crée la table de faits, les dimensions, la vue et le DAG `publish_gold` :

```powershell
terraform '-chdir=terraform\gold' init
terraform '-chdir=terraform\gold' validate
terraform '-chdir=terraform\gold' plan '-out=gold.tfplan'
```

Après vérification du plan :

```powershell
terraform '-chdir=terraform\gold' apply 'gold.tfplan'
```

Le DAG est prévu toutes les cinq minutes. Pour lancer un passage manuellement une fois qu’il est visible dans Airflow :

```powershell
gcloud composer environments run smartgrid-airflow --location=$Region --project=$ProjectId dags trigger -- publish_gold
```

Vérifie que la publication du lot a réussi dans `ops_smartgrid.pipeline_runs` et que `gold_smartgrid.vw_demand_weather` retourne des lignes. Un passage `SKIPPED` signifie qu’aucune sauvegarde n’attendait à ce moment.

### 7. Déployer et lancer le flux IoT

Le module IoT crée le simulateur, le service de traitement, le topic Pub/Sub et ses abonnements. Il construit l’image utilisée par les deux composants.

```powershell
terraform '-chdir=terraform\iot' init
terraform '-chdir=terraform\iot' validate
terraform '-chdir=terraform\iot' plan '-out=iot.tfplan'
```

Après vérification du plan :

```powershell
terraform '-chdir=terraform\iot' apply 'iot.tfplan'
```

Vérifie d’abord que `current.json` existe et désigne un modèle approuvé. Pour un essai limité à **20 nouvelles publications** :

```powershell
gcloud run jobs execute smartgrid-iot-simulator --project=$ProjectId --region=$Region --update-env-vars="IOT_MAX_EVENTS=20" --wait
```

Le simulateur reprend à son dernier point de reprise pour la version du fichier source : l’essai ne redémarre donc pas nécessairement à la première ligne. La fin du job confirme les publications à Pub/Sub ; vérifie séparément le traitement du service dans `iot_process`, puis la publication Gold dans `publish_gold`.

Par défaut, le simulateur attend cinq secondes entre les lignes et `enable_gold_handoff` vaut `false`. Dans ce cas, le service ne déclenche pas directement Gold ; le DAG `publish_gold` doit être disponible pour traiter les confirmations à son prochain passage.

### 8. Déployer Dataplex — facultatif

Le module de gouvernance crée les fiches du catalogue et publie les liens de traçabilité. **Prérequis :** un passage `publish_gold` doit avoir réussi avec au moins une ligne écrite ; le script de traçabilité s’appuie sur cette exécution.

```powershell
terraform '-chdir=terraform\dataplex' init
terraform '-chdir=terraform\dataplex' validate
terraform '-chdir=terraform\dataplex' plan '-out=dataplex.tfplan'
```

Après vérification du plan :

```powershell
terraform '-chdir=terraform\dataplex' apply 'dataplex.tfplan'
```

L’équipe responsable des fiches peut être personnalisée avec la variable Terraform `owner_team`. Le dossier `terraform/quotas` correspond à une demande de quota distincte pour un ancien scénario Dataproc : il ne fait pas partie des étapes nécessaires au parcours Cloud Run décrit ici.

## Vérifier les résultats

Dans la console BigQuery, remplace `<PROJECT_ID>` par l’identifiant du projet avant d’exécuter cette requête :

```sql
SELECT pipeline_name, run_id, event_id, step, status, rows_read, rows_written,
       rows_rejected, gcs_uri, error_message, finished_at
FROM `<PROJECT_ID>.ops_smartgrid.pipeline_runs`
ORDER BY finished_at DESC
LIMIT 100;
```

Quelques étapes utiles :

| Parcours | `step` à rechercher | Ce qu’il confirme |
| --- | --- | --- |
| Batch | `backup_silver` | La sauvegarde du lot Silver est terminée. |
| Entraînement | `spark_train`, puis `release_model` | Le rapport est disponible, puis une décision d’activation a été prise. |
| IoT | `quality`, `predict_price`, `merge_silver`, `backup_silver` | Les étapes du service pour un `event_id`. |
| Gold | `publish_backup` | Une sauvegarde précise a été prise en compte dans Gold. |

Consulte aussi les journaux du DAG dans Airflow et ceux des jobs ou du service dans Cloud Run si une étape échoue.

Pour lire les données Gold dans BigQuery :

```sql
SELECT timestamp_utc, country_code, total_load_mw, temperature_c,
       price_actual_eur_mwh, price_day_ahead_eur_mwh, source, model_version
FROM `<PROJECT_ID>.gold_smartgrid.vw_demand_weather`
ORDER BY timestamp_utc DESC
LIMIT 100;
```

## Documentation

- [Architecture détaillée et schéma](./docs/architecture.md)
- [Explications techniques, étape par étape](./docs/tech/README.md)
- [Dictionnaire de données](./docs/dictionnaire-donnees.md)
- [Fiches des étapes de déploiement](./docs/etapes/)

## Avant de publier le dépôt

Vérifie les fichiers que Git va ajouter avec `git status --short --untracked-files=all`. Ne publie pas les états ou plans Terraform, identifiants ADC, clés de comptes de service ou autres secrets. Le `.gitignore` existant couvre les fichiers Terraform indiqués plus haut, mais il n’y a pas de `.gitignore` général à la racine : vérifie également les autres dossiers et les droits de partage des données avant tout push.
