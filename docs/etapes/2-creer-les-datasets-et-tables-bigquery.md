# Étape 2 · Créer les datasets et les tables BigQuery

Cette étape prépare les espaces BigQuery et les tables qui recevront les données. Elle reprend l’état Terraform de l’[étape 1](./1-deployer-gcs-et-deposer-les-donnees.md). Les ressources sont dans le projet `smartgrid-pulse-v2-aya`, en région `europe-west1`, comme le bucket Cloud Storage.

## Ressources créées

| Dataset | Table | Rôle |
| --- | --- | --- |
| `bronze_smartgrid` | `streaming_raw_events` | Recevoir le corps JSON des messages Pub/Sub, avec l’identifiant et l’heure de publication du message. |
| `staging_smartgrid` | `iot_observations_clean` | Conserver les données IoT nettoyées pendant le traitement qui précède l’estimation du prix. |
| `silver_smartgrid` | `energy_weather_clean` | Contenir l’énergie et la météo nettoyées du batch et de l’IoT avec les colonnes d’historique SCD 2. |
| `ops_smartgrid` | `pipeline_runs` | Enregistrer les étapes des traitements, leurs statuts, leurs compteurs et les chemins des sauvegardes GCS. |
| `ops_smartgrid` | `data_quality_rejects` | Enregistrer les données rejetées, la règle et le motif du rejet. |
| `gold_smartgrid` | Dataset vide | Préparer l’espace de publication pour l’étape Gold. |

Le résultat final est **cinq datasets et cinq tables**, dont une seule table dans Silver. Les pipelines alimenteront les tables lors des étapes suivantes. Les deux fichiers d’entrée sont dans le bucket de l’étape 1. [Ouvrir BigQuery](https://console.cloud.google.com/bigquery?project=smartgrid-pulse-v2-aya)

## Une seule table Silver, basée sur le CSV batch

`silver_smartgrid.energy_weather_clean` reprend les **23 colonnes** de [energy_temperature_2015_2017.csv](../../data/raw_batch_data/energy_temperature_2015_2017.csv) dans le même ordre. Les cinq colonnes techniques viennent à la fin. Une observation courante représente un pays et une heure UTC.

| Groupe | Champs et types BigQuery |
| --- | --- |
| Clé de l’observation | `timestamp_utc` en `TIMESTAMP` et `country_code` en `STRING`. |
| Énergie | Les six mesures et prix du CSV, dont `total_load_mw` et `electricity_price_eur_mwh`, en `NUMERIC`. |
| Météo | Onze mesures en `NUMERIC`, `weather_id_mode` en `INTEGER` et les trois libellés de condition en `STRING`. |
| Suivi et historique | `event_id` et `source` identifient la provenance. `valid_from`, `valid_to` et `is_current` servent à garder les versions des lignes corrigées. |

`electricity_price_eur_mwh` porte le prix de l’heure de la ligne. Avec `source = BATCH`, c’est le prix réel fourni dans le CSV. Avec `source = SIMULATED_IOT`, c’est le prix estimé par le modèle. Le service ajoute l’observation IoT à Silver après le calcul du prix de **cette même heure H**. Le suivi du modèle et de l’exécution se fait dans `ops_smartgrid.pipeline_runs` avec `event_id`.

Par exemple, le message de **14 h UTC** contient la charge, la production et la météo de 14 h. Le prix estimé est celui de 14 h et la ligne Silver garde `timestamp_utc` à 14 h. Pour l’entraînement, le modèle prend ses cibles dans les lignes historiques `BATCH` avec un prix réel renseigné.

Le futur chargement associe les colonnes du CSV par leur nom, applique les types et renseigne les champs techniques. [Dictionnaire des données](../dictionnaire-donnees.md)

La table métier est **partitionnée par date UTC** à partir de `timestamp_utc`. BigQuery range toutes les heures du 1ᵉʳ janvier 2015 dans la partition quotidienne `20150101`. [Partitionnement BigQuery](https://docs.cloud.google.com/bigquery/docs/partitioned-tables)

## Historique SCD 2 de Bronze vers Silver

SCD 2 permet de garder les versions successives d’une observation. La clé métier est `country_code` et `timestamp_utc`. `timestamp_utc` indique l’heure mesurée. `valid_from` et `valid_to` indiquent quand chaque version de cette ligne est en vigueur dans Silver.

1. Le traitement prépare les données Bronze et garde une ligne valide par clé métier pour le chargement. Dans le flux IoT, la ligne est prête après l’estimation du prix de l’heure H.
2. Le traitement compare chaque ligne nettoyée à sa version courante. Une nouvelle clé crée une première version. Une ligne identique ne crée pas de version supplémentaire.
3. Si une mesure change, le traitement ferme l’ancienne version avec `valid_to` et `is_current = FALSE`. Il insère la version corrigée avec le même instant dans `valid_from`, `valid_to = NULL` et `is_current = TRUE`.
4. La transaction BigQuery enregistre la clôture et la nouvelle version ensemble. L’historique se lit dans la même table avec la clé métier et les dates de validité. [Transactions BigQuery](https://docs.cloud.google.com/bigquery/docs/transactions)

## Comment fonctionne le code Terraform

[bigquery.tf](../../terraform/bigquery.tf) définit les datasets et les tables. [bigquery_schemas.tf](../../terraform/bigquery_schemas.tf) définit les colonnes, leurs types et les champs obligatoires.

```hcl
resource "google_bigquery_dataset" "smartgrid" {
  for_each = local.bq_datasets

  project                    = var.project_id
  dataset_id                 = each.value.id
  description                = each.value.description
  location                   = var.region
  delete_contents_on_destroy = false
}
```

`for_each` crée un dataset pour chaque entrée de `bq_datasets`. `location` reprend la région du projet Terraform. `delete_contents_on_destroy = false` empêche Terraform de vider automatiquement un dataset lors de sa suppression.

```hcl
resource "google_bigquery_table" "smartgrid" {
  for_each = local.bq_tables

  project             = var.project_id
  dataset_id          = google_bigquery_dataset.smartgrid[split(".", each.key)[0]].dataset_id
  table_id            = split(".", each.key)[1]
  description         = each.value.description
  schema              = local.bq_schemas[each.key]
  deletion_protection = true
  clustering          = try(each.value.clustering, null)

  dynamic "time_partitioning" {
    for_each = try([each.value.partition_field], [])
    content {
      type  = "DAY"
      field = time_partitioning.value
    }
  }
}
```

Une clé comme `silver.energy_weather_clean` relie la table au dataset Silver et à son schéma. `time_partitioning` découpe la table par jour. Pour Silver, le jour est calculé à partir de `timestamp_utc`. `clustering` organise les données de chaque partition selon les colonnes les plus utilisées dans les filtres. `deletion_protection` protège les tables gérées dans Terraform. Le schéma Bronze reprend les colonnes prévues pour les messages et les métadonnées Pub/Sub. [Documentation Google Cloud sur les abonnements BigQuery](https://docs.cloud.google.com/pubsub/docs/create-bigquery-subscription)

## Outils et ordre d’exécution

1. **Terraform** lit les deux fichiers `.tf` du dossier `terraform/`. Il associe chaque table déclarée dans `bigquery.tf` à la liste de colonnes de `bigquery_schemas.tf` en utilisant la même clé, par exemple `silver.energy_weather_clean`.
2. **Le fournisseur Google** appelle l’API BigQuery quand Terraform lance `apply`. Il crée d’abord les datasets, puis les tables de chaque dataset avec leurs schémas et leurs partitions. L’API BigQuery crée les structures vides à partir de cette configuration Terraform.
3. **Terraform** écrit la sortie `bigquery_datasets` dans l’état partagé avec l’étape 1, sous la forme `projet.dataset`. L’[étape 3](./3-preparer-le-batch-bronze-vers-silver.md) utilise cette sortie pour résoudre les noms de Staging, Silver et Ops.
4. **Le CLI `bq`** liste les tables et affiche la définition de Silver avec `bq ls` et `bq show`. Ce contrôle confirme que BigQuery a créé les structures attendues. Les scripts SQL de chargement commencent à l’étape 3.

## Commandes PowerShell

Les commandes se lancent depuis la racine de `SmartGrid-Pulse`. L’API BigQuery était active dans le projet.

```powershell
terraform -chdir=terraform fmt -check
terraform -chdir=terraform validate
terraform -chdir=terraform plan -input=false '-var=project_id=smartgrid-pulse-v2-aya' '-out=step-2-bigquery.tfplan'
terraform -chdir=terraform apply -input=false step-2-bigquery.tfplan
terraform -chdir=terraform output bigquery_datasets
```

`validate` contrôle la configuration. `plan` affiche les opérations prévues et enregistre le plan. `apply` exécute ce plan. `output` affiche le projet et les identifiants des cinq datasets.

Le premier `apply` avait créé les tables et les vues Gold avant la précision sur le périmètre. Terraform les a retirées après avoir vérifié que les tables étaient vides. Le dataset `gold_smartgrid` est prêt pour sa propre étape. Pour Silver, Terraform a vérifié les trois tables vides avant de recréer `energy_weather_clean` avec les colonnes d’historique et de retirer les deux tables techniques initiales.

## Vérification du résultat

```powershell
terraform -chdir=terraform plan -input=false -detailed-exitcode '-var=project_id=smartgrid-pulse-v2-aya'
bq --project_id=smartgrid-pulse-v2-aya ls 'smartgrid-pulse-v2-aya:silver_smartgrid'
bq --project_id=smartgrid-pulse-v2-aya ls 'smartgrid-pulse-v2-aya:gold_smartgrid'
bq --project_id=smartgrid-pulse-v2-aya --format=prettyjson show 'smartgrid-pulse-v2-aya:silver_smartgrid.energy_weather_clean'
```

Le plan final affiche **`No changes`**. Le contrôle compare l’ordre des 23 en-têtes du CSV au schéma Silver déployé et vérifie les cinq colonnes techniques. `bq show` confirme `timePartitioning.type = DAY` et `timePartitioning.field = timestamp_utc`. Silver contient uniquement `energy_weather_clean`. Gold a zéro table et zéro vue.
