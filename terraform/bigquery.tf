locals {
  bq_datasets = {
    bronze  = { id = "bronze_smartgrid", description = "Messages IoT bruts reçus via Pub/Sub." }
    staging = { id = "staging_smartgrid", description = "Préparation temporaire du flux IoT." }
    silver  = { id = "silver_smartgrid", description = "Observations validées et prévisions du modèle." }
    gold    = { id = "gold_smartgrid", description = "Faits, dimensions et vues d'analyse métier." }
    ops     = { id = "ops_smartgrid", description = "Exécutions des traitements et rejets de qualité." }
  }

  bq_tables = {
    "bronze.streaming_raw_events" = {
      description     = "Corps des messages Pub/Sub et métadonnées de livraison."
      partition_field = "publish_time"
      clustering      = ["subscription_name"]
    }
    "staging.iot_observations_clean" = {
      description     = "Mesures IoT préparées avant l'inférence et l'écriture Silver."
      partition_field = "timestamp_utc"
      clustering      = ["country_code", "event_id"]
    }
    "silver.energy_weather_clean" = {
      description     = "Énergie et météo horaires nettoyées avec historique SCD 2."
      partition_field = "timestamp_utc"
      clustering      = ["country_code", "source", "is_current"]
    }
    "ops.pipeline_runs" = {
      description     = "Statuts, compteurs, durées et sauvegardes des traitements."
      partition_field = "started_at"
      clustering      = ["pipeline_name", "status"]
    }
    "ops.data_quality_rejects" = {
      description     = "Règles, motifs et données rejetées."
      partition_field = "rejected_at"
      clustering      = ["pipeline_name", "rule_id"]
    }
  }
}

resource "google_bigquery_dataset" "smartgrid" {
  for_each = local.bq_datasets

  project                    = var.project_id
  dataset_id                 = each.value.id
  description                = each.value.description
  location                   = var.region
  delete_contents_on_destroy = false
}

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

output "bigquery_datasets" {
  description = "Identifiants des datasets SmartGrid Pulse."
  value = {
    for key, dataset in google_bigquery_dataset.smartgrid :
    key => "${dataset.project}.${dataset.dataset_id}"
  }
}
