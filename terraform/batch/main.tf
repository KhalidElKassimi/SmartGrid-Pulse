terraform {
  required_version = ">= 1.5.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 7.0"
    }
    google-beta = {
      source  = "hashicorp/google-beta"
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

locals {
  project_id = split(".", data.terraform_remote_state.foundation.outputs.bigquery_datasets.silver)[0]
  region     = "europe-west1"

  raw_uri    = data.terraform_remote_state.foundation.outputs.raw_object_uris.batch
  raw_bucket = trimprefix(data.terraform_remote_state.foundation.outputs.raw_bucket_uri, "gs://")
  datasets   = data.terraform_remote_state.foundation.outputs.bigquery_datasets

  batch_source = "${path.module}/../../batch"
  assets = {
    "clean_history.py"   = "text/x-python"
    "quality_rules.yaml" = "application/yaml"
    "Dockerfile"         = "text/plain"
    "merge_silver.sql"   = "text/plain"
    "backup_silver.sql"  = "text/plain"
  }
  revision = substr(sha256(join(",", [
    for name in keys(local.assets) : filesha256("${local.batch_source}/${name}")
  ])), 0, 20)

  image_revision = substr(sha256(join(",", [
    filesha256("${local.batch_source}/Dockerfile"),
    filesha256("${local.batch_source}/clean_history.py"),
    filesha256("${path.module}/../scripts/cloudbuild.yaml"),
  ])), 0, 20)
  runtime_image = "${local.region}-docker.pkg.dev/${local.project_id}/${google_artifact_registry_repository.batch.repository_id}/history:${local.image_revision}"
}

provider "google" {
  project = local.project_id
  region  = local.region
}

provider "google-beta" {
  project = local.project_id
  region  = local.region
}

resource "google_project_service" "batch" {
  for_each = toset([
    "artifactregistry.googleapis.com",
    "biglake.googleapis.com",
    "cloudbuild.googleapis.com",
    "composer.googleapis.com",
    "compute.googleapis.com",
    "container.googleapis.com",
    "dataproc.googleapis.com",
    "dataprocrm.googleapis.com",
    "iam.googleapis.com",
    "logging.googleapis.com",
    "pubsub.googleapis.com",
    "run.googleapis.com",
    "sqladmin.googleapis.com",
  ])

  service            = each.key
  disable_on_destroy = false
}

resource "google_project_service_identity" "composer" {
  provider = google-beta
  service  = google_project_service.batch["composer.googleapis.com"].service
}

resource "google_project_service_identity" "spark_resource_manager" {
  provider = google-beta
  service  = google_project_service.batch["dataprocrm.googleapis.com"].service
}

resource "google_service_account" "batch" {
  for_each = {
    composer = "smartgrid-composer"
    spark    = "smartgrid-batch-spark"
    builder  = "smartgrid-batch-build"
  }

  account_id   = each.value
  display_name = "SmartGrid Pulse - ${each.key}"
  depends_on   = [google_project_service.batch["iam.googleapis.com"]]
}

locals {
  project_roles = {
    composer_worker            = { account = "composer", role = "roles/composer.worker" }
    composer_run_viewer        = { account = "composer", role = "roles/run.viewer" }
    bigquery_job_user          = { account = "composer", role = "roles/bigquery.jobUser" }
    dataproc_submit            = { account = "composer", role = "roles/dataproc.editor" }
    dataproc_submit_serverless = { account = "composer", role = "roles/dataproc.serverlessEditor" }
    cloudbuild_submit          = { account = "composer", role = "roles/cloudbuild.builds.editor" }
    spark_worker               = { account = "spark", role = "roles/dataproc.worker" }
    spark_node                 = { account = "spark", role = "roles/dataproc.serverlessNode" }
    builder_logs               = { account = "builder", role = "roles/logging.logWriter" }
  }
}

resource "google_project_iam_member" "batch" {
  for_each = local.project_roles

  project = local.project_id
  role    = each.value.role
  member  = google_service_account.batch[each.value.account].member
}

resource "google_project_iam_member" "spark_resource_manager" {
  project = local.project_id
  role    = "roles/dataprocrm.nodeServiceAgent"
  member  = google_project_service_identity.spark_resource_manager.member
}

resource "google_service_account_iam_member" "composer_extension" {
  service_account_id = google_service_account.batch["composer"].name
  role               = "roles/composer.ServiceAgentV2Ext"
  member             = google_project_service_identity.composer.member
}

resource "google_service_account_iam_member" "composer_act_as" {
  for_each = toset(["spark", "builder"])

  service_account_id = google_service_account.batch[each.key].name
  role               = "roles/iam.serviceAccountUser"
  member             = google_service_account.batch["composer"].member
}

resource "google_bigquery_dataset_iam_member" "composer_writer" {
  for_each = {
    staging = split(".", local.datasets.staging)[1]
    silver  = split(".", local.datasets.silver)[1]
    ops     = split(".", local.datasets.ops)[1]
  }

  dataset_id = each.value
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.batch["composer"].member
}

resource "google_compute_network" "batch" {
  name                    = "smartgrid-batch"
  auto_create_subnetworks = false
  depends_on              = [google_project_service.batch["compute.googleapis.com"]]
}

resource "google_compute_subnetwork" "composer" {
  name                     = "smartgrid-composer"
  region                   = local.region
  network                  = google_compute_network.batch.id
  ip_cidr_range            = "10.46.0.0/24"
  private_ip_google_access = true

  secondary_ip_range {
    range_name    = "composer-pods"
    ip_cidr_range = "10.47.0.0/20"
  }

  secondary_ip_range {
    range_name    = "composer-services"
    ip_cidr_range = "10.47.16.0/24"
  }
}

resource "google_compute_subnetwork" "spark" {
  name                     = "smartgrid-spark"
  region                   = local.region
  network                  = google_compute_network.batch.id
  ip_cidr_range            = "10.46.1.0/24"
  private_ip_google_access = true
}

resource "google_compute_firewall" "spark_internal" {
  name          = "smartgrid-spark-internal"
  network       = google_compute_network.batch.id
  source_ranges = [google_compute_subnetwork.spark.ip_cidr_range]
  target_tags   = ["smartgrid-spark"]

  allow {
    protocol = "all"
  }
}

resource "google_storage_bucket" "work" {
  name                        = "${local.project_id}-batch-work"
  location                    = local.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false
}

resource "google_storage_bucket_iam_member" "raw_reader" {
  bucket = local.raw_bucket
  role   = "roles/storage.objectViewer"
  member = google_service_account.batch["composer"].member
}

resource "google_storage_bucket_iam_member" "work_writer" {
  for_each = toset(["composer", "spark"])
  bucket   = google_storage_bucket.work.name
  role     = "roles/storage.objectUser"
  member   = google_service_account.batch[each.key].member
}

resource "google_storage_bucket_iam_member" "builder_reader" {
  bucket = google_storage_bucket.work.name
  role   = "roles/storage.objectViewer"
  member = google_service_account.batch["builder"].member
}

resource "google_storage_bucket_object" "asset" {
  for_each = local.assets

  bucket       = google_storage_bucket.work.name
  name         = "assets/${local.revision}/${each.key}"
  source       = "${local.batch_source}/${each.key}"
  content_type = each.value

  lifecycle {
    create_before_destroy = true
  }
}

resource "google_artifact_registry_repository" "batch" {
  location      = local.region
  repository_id = "smartgrid-batch"
  format        = "DOCKER"

  docker_config {
    immutable_tags = true
  }

  depends_on = [google_project_service.batch["artifactregistry.googleapis.com"]]
}

resource "google_artifact_registry_repository_iam_member" "image_reader" {
  for_each = toset(["composer", "spark"])

  location   = google_artifact_registry_repository.batch.location
  repository = google_artifact_registry_repository.batch.name
  role       = "roles/artifactregistry.reader"
  member     = google_service_account.batch[each.key].member
}

resource "google_artifact_registry_repository_iam_member" "image_builder" {
  location   = google_artifact_registry_repository.batch.location
  repository = google_artifact_registry_repository.batch.name
  role       = "roles/artifactregistry.writer"
  member     = google_service_account.batch["builder"].member
}

resource "terraform_data" "history_image" {
  triggers_replace = local.runtime_image

  provisioner "local-exec" {
    interpreter = ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command"]
    command     = "& $env:SMARTGRID_BUILD_SCRIPT"
    environment = {
      SMARTGRID_BUILD_SCRIPT  = abspath("${path.module}/../scripts/build_image.ps1")
      SMARTGRID_BUILD_PROJECT = local.project_id
      SMARTGRID_BUILD_REGION  = local.region
      SMARTGRID_BUILD_IMAGE   = local.runtime_image
      SMARTGRID_BUILD_SOURCE  = "gs://${google_storage_bucket.work.name}/assets/${local.revision}"
      SMARTGRID_BUILD_ACCOUNT = google_service_account.batch["builder"].id
    }
  }

  depends_on = [
    google_project_service.batch["cloudbuild.googleapis.com"],
    google_storage_bucket_object.asset,
    google_storage_bucket_iam_member.builder_reader,
    google_artifact_registry_repository_iam_member.image_builder,
    google_project_iam_member.batch["builder_logs"],
  ]
}

resource "google_cloud_run_v2_job" "clean_history" {
  name                = "smartgrid-batch-clean-history"
  location            = local.region
  deletion_protection = true

  template {
    task_count  = 1
    parallelism = 1

    template {
      service_account = google_service_account.batch["spark"].email
      timeout         = "3600s"
      max_retries     = 0

      containers {
        name  = "clean-history"
        image = local.runtime_image

        resources {
          limits = { cpu = "2", memory = "4Gi" }
        }
      }
    }
  }

  depends_on = [
    google_project_service.batch["run.googleapis.com"],
    google_storage_bucket_iam_member.work_writer["spark"],
    terraform_data.history_image,
  ]
}

resource "google_cloud_run_v2_job_iam_member" "composer_run_history" {
  location = local.region
  name     = google_cloud_run_v2_job.clean_history.name
  role     = "roles/run.jobsExecutorWithOverrides"
  member   = google_service_account.batch["composer"].member
}

resource "google_bigquery_table" "batch_observations" {
  dataset_id          = split(".", local.datasets.staging)[1]
  table_id            = "batch_observations_clean"
  description         = "Observations validées du lot en cours, avant le MERGE dans Silver."
  deletion_protection = true
  schema = jsonencode([
    for column in yamldecode(file("${local.batch_source}/quality_rules.yaml")).columns : {
      name = column.name
      type = column.type
      # Spark conserve le mode nullable dans le Parquet après filtrage des valeurs vides.
      mode = "NULLABLE"
    }
  ])
}

resource "google_bigquery_table" "batch_rejects" {
  dataset_id          = split(".", local.datasets.staging)[1]
  table_id            = "batch_quality_rejects"
  description         = "Rejets du lot en cours, avant leur écriture dans le dataset ops."
  deletion_protection = true
  schema = jsonencode([
    { name = "reject_id", type = "STRING", mode = "REQUIRED" },
    { name = "timestamp_utc", type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "country_code", type = "STRING", mode = "NULLABLE" },
    { name = "rule_id", type = "STRING", mode = "REQUIRED" },
    { name = "payload_text", type = "STRING", mode = "REQUIRED" },
    { name = "field_name", type = "STRING", mode = "NULLABLE" },
    { name = "reason", type = "STRING", mode = "REQUIRED" },
  ])
}

resource "google_composer_environment" "batch" {
  name   = "smartgrid-airflow"
  region = local.region

  config {
    environment_size = "ENVIRONMENT_SIZE_SMALL"

    node_config {
      network         = google_compute_network.batch.id
      subnetwork      = google_compute_subnetwork.composer.id
      service_account = google_service_account.batch["composer"].email

      ip_allocation_policy {
        cluster_secondary_range_name  = "composer-pods"
        services_secondary_range_name = "composer-services"
      }
    }

    software_config {
      image_version = "composer-2.18.2-airflow-2.11.1"
      env_variables = {
        SMARTGRID_PROJECT      = local.project_id
        SMARTGRID_REGION       = local.region
        SMARTGRID_BATCH_INPUT  = local.raw_uri
        SMARTGRID_BATCH_BUCKET = google_storage_bucket.work.name
        SMARTGRID_BATCH_ASSETS = "gs://${google_storage_bucket.work.name}/assets/${local.revision}"
        SMARTGRID_BATCH_JOB    = google_cloud_run_v2_job.clean_history.name
        SMARTGRID_SILVER_TABLE = "${local.datasets.silver}.energy_weather_clean"
        SMARTGRID_OPS_DATASET  = local.datasets.ops
        SMARTGRID_BATCH_STAGE  = "${local.datasets.staging}.${google_bigquery_table.batch_observations.table_id}"
        SMARTGRID_REJECT_STAGE = "${local.datasets.staging}.${google_bigquery_table.batch_rejects.table_id}"
      }
    }
  }

  depends_on = [
    google_project_service.batch,
    google_project_iam_member.batch,
    google_service_account_iam_member.composer_extension,
    google_service_account_iam_member.composer_act_as,
    google_bigquery_dataset_iam_member.composer_writer,
    google_storage_bucket_iam_member.raw_reader,
    google_storage_bucket_iam_member.work_writer,
    google_storage_bucket_iam_member.builder_reader,
    google_artifact_registry_repository_iam_member.image_reader,
    google_artifact_registry_repository_iam_member.image_builder,
    google_compute_firewall.spark_internal,
    google_storage_bucket_object.asset,
  ]
}

resource "google_storage_bucket_object" "load_history" {
  bucket       = split("/", trimprefix(google_composer_environment.batch.config[0].dag_gcs_prefix, "gs://"))[0]
  name         = "dags/load_history.py"
  source       = "${local.batch_source}/load_history.py"
  content_type = "text/x-python"

  depends_on = [
    google_cloud_run_v2_job_iam_member.composer_run_history,
    google_project_iam_member.batch["composer_run_viewer"],
  ]
}

output "composer_environment" {
  value = google_composer_environment.batch.name
}

output "batch_work_bucket" {
  value = "gs://${google_storage_bucket.work.name}"
}
