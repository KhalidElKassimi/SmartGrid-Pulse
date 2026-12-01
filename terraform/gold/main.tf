terraform {
  required_version = ">= 1.5.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 7.0"
    }
  }
}

data "terraform_remote_state" "foundation" {
  backend = "local"
  config = {
    path = abspath("${path.module}/../terraform.tfstate")
  }
}

data "terraform_remote_state" "batch" {
  backend = "local"
  config = {
    path = abspath("${path.module}/../batch/terraform.tfstate")
  }
}

locals {
  datasets         = data.terraform_remote_state.foundation.outputs.bigquery_datasets
  project          = split(".", local.datasets.gold)[0]
  gold_dataset     = split(".", local.datasets.gold)[1]
  region           = "europe-west1"
  source_dir       = "${path.module}/../../gold"
  dag_path         = split("/", trimprefix(data.google_composer_environment.batch.config[0].dag_gcs_prefix, "gs://"))
  composer_account = data.google_composer_environment.batch.config[0].node_config[0].service_account
  fact_table_id    = "Fact_Energy_KPI"
  template_values = {
    gold_dataset = local.datasets.gold
    silver_table = "${local.datasets.silver}.energy_weather_clean"
    runs_table   = "${local.datasets.ops}.pipeline_runs"
  }
}

provider "google" {
  project = local.project
  region  = local.region
}

data "google_composer_environment" "batch" {
  name   = data.terraform_remote_state.batch.outputs.composer_environment
  region = local.region
}

resource "google_bigquery_dataset_iam_member" "composer" {
  dataset_id = local.gold_dataset
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${local.composer_account}"
}

resource "google_bigquery_table" "gold" {
  for_each = local.schemas

  dataset_id          = local.gold_dataset
  table_id            = each.key
  description         = local.descriptions[each.key]
  deletion_protection = true
  schema = jsonencode([
    for field in each.value : {
      name = field.name
      type = field.type
      mode = field.nullable ? "NULLABLE" : "REQUIRED"
    }
  ])

  clustering = each.key == local.fact_table_id ? ["country_code", "source"] : null

  dynamic "time_partitioning" {
    for_each = each.key == local.fact_table_id ? ["timestamp_utc"] : []
    content {
      type  = "DAY"
      field = time_partitioning.value
    }
  }
}

resource "google_bigquery_table" "analysis" {
  dataset_id          = local.gold_dataset
  table_id            = "vw_demand_weather"
  description         = "Indicateurs horaires d'énergie, prix et météo, prêts pour Looker Studio."
  deletion_protection = true

  view {
    query          = templatefile("${local.source_dir}/demand_weather.sql", local.template_values)
    use_legacy_sql = false
  }

  depends_on = [google_bigquery_table.gold]
}

resource "google_storage_bucket_object" "sql" {
  bucket       = local.dag_path[0]
  name         = "data/smartgrid_gold/publish_gold.sql"
  content      = templatefile("${local.source_dir}/publish_gold.sql", local.template_values)
  content_type = "text/plain; charset=utf-8"
}

resource "google_storage_bucket_object" "dag" {
  bucket = local.dag_path[0]
  name   = "${join("/", slice(local.dag_path, 1, length(local.dag_path)))}/publish_gold.py"
  content = replace(file("${local.source_dir}/publish_gold.py"), "__SMARTGRID_GOLD_CONFIG__", jsonencode({
    project    = local.project
    region     = local.region
    sql_bucket = google_storage_bucket_object.sql.bucket
    sql_object = google_storage_bucket_object.sql.name
    runs_table = local.template_values.runs_table
  }))
  content_type = "text/x-python"

  depends_on = [google_bigquery_dataset_iam_member.composer, google_bigquery_table.analysis]
}

output "gold_fact_table" {
  description = "Table de faits horaire dans BigQuery Gold."
  value       = "${local.datasets.gold}.${google_bigquery_table.gold[local.fact_table_id].table_id}"
}
