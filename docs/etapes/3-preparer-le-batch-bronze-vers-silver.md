# Étape 3 · Préparer le batch Bronze vers Silver

Le [DAG `load_history`](../../batch/load_history.py) charge les données énergie et météo 2015–2017 dans l’unique table Silver, `silver_smartgrid.energy_weather_clean`. Cloud Composer planifie le chargement incrémental chaque jour à **02 h UTC**. Le nettoyage et le contrôle qualité tournent dans le Cloud Run Job `smartgrid-batch-clean-history`.

## Ce que Terraform déploie

[terraform/batch/main.tf](../../terraform/batch/main.tf) lit les sorties des [étapes 1](./1-deployer-gcs-et-deposer-les-donnees.md) et [2](./2-creer-les-datasets-et-tables-bigquery.md) dans `terraform/terraform.tfstate`. Il récupère le projet, le chemin du CSV et les noms des datasets. L’étape 3 enregistre ses ressources dans `terraform/batch/terraform.tfstate`.

| Ressource | Ce que Terraform fait |
| --- | --- |
| API et droits IAM | Active Cloud Run. Donne à Composer le droit d’exécuter ce job et de consulter son statut. Le compte d’exécution Spark lit la copie du CSV et écrit les résultats dans le bucket de travail. Composer conserve les droits d’écriture BigQuery. |
| Cloud Storage `smartgrid-pulse-v2-aya-batch-work` | Publie le code, le YAML et les scripts SQL sous `assets/<version>/`. Le bucket conserve les copies des CSV, les sorties de traitement et les sauvegardes Silver. |
| Cloud Build et Artifact Registry | Le [script partagé de construction](../../terraform/scripts/build_image.ps1), appelé par Terraform, soumet la [configuration Cloud Build](../../terraform/scripts/cloudbuild.yaml). Cloud Build installe Java 17, PySpark et Great Expectations via le [Dockerfile](../../batch/Dockerfile) et publie l’image versionnée dans `smartgrid-batch`. |
| Cloud Run Job `smartgrid-batch-clean-history` | Crée un job avec une tâche, **2 vCPU**, **4 Gio de mémoire** et une limite de **60 minutes** par exécution. Le job exécute PySpark en mode local sur deux threads. |
| BigQuery Staging | Gère `batch_observations_clean` et `batch_quality_rejects` dans `staging_smartgrid`. Le schéma des observations est dérivé du YAML. |
| Cloud Composer `smartgrid-airflow` | Configure le nom du job, les chemins GCS et les tables. Terraform publie le DAG après la préparation de l’image, du job et de ses droits d’exécution. |

Le compte ADC doit pouvoir créer le job et gérer les ressources Terraform. PowerShell utilise aussi `gcloud` pour soumettre la construction de l’image avec le compte de service de build. Le déploiement prépare le job. Le DAG lance le calcul lorsqu’il détecte un lot à traiter. [Droits pour exécuter un job Cloud Run](https://docs.cloud.google.com/run/docs/execute/jobs)

## Ordre des exécutions

**Cloud Storage Bronze → Cloud Composer → Cloud Run Job avec PySpark et Great Expectations → sorties GCS → BigQuery Staging → MERGE SCD 2 dans Silver → copie Silver dans GCS.**

| Ordre | Script ou fonction | Entrée et sortie |
| --- | --- | --- |
| 1. Détecter | `detect_batches` dans `load_history.py` | Composer liste les CSV dans `raw/batch/` et lit les points de reprise dans `ops_smartgrid.pipeline_runs`. Le chemin et la génération GCS identifient un lot. |
| 2. Copier le brut | `snapshot_input` dans `load_history.py` | Composer copie la génération détectée vers `batch/<lot>/bronze/date=YYYY-MM-DD/input.csv` dans le bucket de travail. |
| 3. Nettoyer et contrôler | `run_clean_history` dans `load_history.py`, [`clean_history.py`](../../batch/clean_history.py) et [`quality_rules.yaml`](../../batch/quality_rules.yaml) | Composer appelle l’API Cloud Run avec les chemins du CSV, du YAML et des sorties. Le job télécharge la copie du CSV, lance Spark local, retire les doublons et vérifie les lignes valides avec Great Expectations. Il envoie les résultats dans GCS, puis publie `manifest.json` avec les chemins et les compteurs. Composer attend la fin du job. [API d’exécution des jobs](https://docs.cloud.google.com/run/docs/reference/rest/v2/projects.locations.jobs/run) |
| 4. Charger Staging | `load_staging` dans `load_history.py` | BigQuery charge depuis GCS les lignes acceptées en Parquet et les rejets en NDJSON. Les deux tables Staging reçoivent le contenu du lot en cours. |
| 5. Mettre à jour Silver | [`merge_silver.sql`](../../batch/merge_silver.sql) | BigQuery écrit les rejets dans Ops et applique le SCD 2 dans la table Silver. Le point de reprise du `MERGE` est enregistré dans la même transaction. |
| 6. Sauvegarder Silver | [`backup_silver.sql`](../../batch/backup_silver.sql) | BigQuery exporte en Parquet les versions ajoutées ou clôturées. Composer enregistre le chemin de la copie et marque le lot sauvegardé. |

Le premier passage charge l’historique 2015–2017. Les suivants traitent les nouveaux CSV et les versions actuelles des CSV remplacés. Composer traite un fichier à la fois, car les deux tables Staging sont partagées. Au prochain passage, un lot interrompu reprend depuis sa dernière sortie confirmée. Par exemple, après un échec de sauvegarde, Composer réutilise le manifeste du Cloud Run Job et le point de reprise du `MERGE`.

## Nettoyage et contrôle qualité

Le YAML reprend les **23 colonnes** du CSV, leurs types et leurs règles. Le batch accepte les heures de 2015 à 2017. La clé métier est `country_code` avec `timestamp_utc`. Par exemple, une humidité renseignée doit être comprise entre 0 et 100.

Le job lit le fichier dans son espace temporaire, retire les espaces et applique les types. Il retire les doublons exacts et isole les lignes portant la même clé avec des valeurs différentes. Great Expectations vérifie ensuite les lignes acceptées. Le CSV contient **26 304 heures distinctes sur 1 096 dates**. Le type BigQuery `NUMERIC` conserve neuf décimales. La charge fait partie des champs facultatifs et compte 34 valeurs manquantes.

## MERGE SCD 2 dans Silver

La table est partitionnée par jour UTC sur `timestamp_utc`. BigQuery compare les lignes entrantes aux versions courantes sur les dates du fichier. Une observation nouvelle est insérée. Si une valeur a changé, la requête clôture l’ancienne ligne avec `valid_to` et `is_current = FALSE`, puis insère la nouvelle version. Une ligne identique garde sa version actuelle. Les observations batch portent `source = BATCH` et conservent le prix réel de leur heure. [Transactions BigQuery](https://docs.cloud.google.com/bigquery/docs/transactions)

## Sauvegardes et monitoring

- **Bronze** · La copie du CSV porte la date UTC de création de sa génération.
- **Traitement** · Le Cloud Run Job écrit sous `batch/<lot>/attempts/<exécution>/`. Les sorties normalisées et acceptées sont en Parquet. Les rejets sont en NDJSON. Les fichiers sont partitionnés par date de mesure quand elle est disponible.
- **Silver** · BigQuery lance un `EXPORT DATA` par date touchée vers `silver/batch/run=…/attempt=…/date=YYYY-MM-DD/`. La copie contient les versions ajoutées et clôturées. Un lot sans changement produit un manifeste avec zéro ligne exportée.
- **BigQuery Ops** · `pipeline_runs` reçoit les fichiers, les lignes lues, les doublons, les rejets, le statut du Cloud Run Job et le chemin des sauvegardes. `data_quality_rejects` reçoit la règle, le motif et les valeurs de chaque rejet.

## Reprendre après une erreur de schéma Staging

Spark peut indiquer qu’une colonne du Parquet accepte des valeurs vides, même après avoir écarté ces valeurs. Terraform configure donc les colonnes de `staging_smartgrid.batch_observations_clean` en `NULLABLE` pour que BigQuery puisse charger le Parquet. Les règles YAML vérifient les champs obligatoires avant l’écriture et Silver impose les champs requis dans son propre schéma. [Modification du mode d’une colonne BigQuery](https://docs.cloud.google.com/bigquery/docs/managing-table-schemas#change_a_columns_mode)

Après application du correctif Terraform, relancer `load_pending` ou attendre sa prochaine tentative. Si le nettoyage a déjà publié `manifest.json`, Composer reprend le chargement avec les mêmes fichiers Parquet.

## Pourquoi le calcul passe sur Cloud Run

Dataproc avait accepté le lot en Spark Serverless 4.0, puis Compute Engine avait refusé la création de sa VM sur `CPUS_ALL_REGIONS`. Le quota global du projet est resté à **12 vCPU** après une demande à 24. Cloud Run utilise un quota régional distinct, vérifié à **20 vCPU** dans `europe-west1`. Le premier passage réel confirmera les ressources nécessaires au traitement. [Quotas Cloud Run](https://docs.cloud.google.com/run/quotas) · [Mode local de Spark](https://spark.apache.org/docs/latest/submitting-applications.html#master-urls)

## Vérification Terraform

Depuis la racine de `SmartGrid-Pulse`, les commandes de vérification sont les suivantes.

```powershell
terraform -chdir=terraform/batch fmt -check
terraform -chdir=terraform/batch validate
terraform -chdir=terraform/batch plan
```

Le premier traitement Cloud Run a produit le manifeste avec **26 304 lignes acceptées**. Le plan du correctif Staging a été vérifié avec GCP et prévoit `0 to add, 1 to change, 0 to destroy`. Le chargement Silver et sa sauvegarde seront vérifiés à la reprise dans Composer.

