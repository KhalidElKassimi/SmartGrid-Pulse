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

variable "simulation_interval_seconds" {
  description = "Attente entre deux messages de la simulation."
  type        = number
  default     = 5

  validation {
    condition     = var.simulation_interval_seconds >= 0
    error_message = "La durée doit être positive ou nulle."
  }
}

variable "simulation_max_events" {
  description = "Nombre de nouveaux messages par exécution. Zéro continue jusqu’à la fin du NDJSON."
  type        = number
  default     = 0

  validation {
    condition     = var.simulation_max_events >= 0 && floor(var.simulation_max_events) == var.simulation_max_events
    error_message = "La limite doit être un nombre entier positif ou nul."
  }
}

variable "enable_gold_handoff" {
  description = "Autorise le déclenchement du DAG publish_gold après son déploiement."
  type        = bool
  default     = false
}

locals {
  foundation      = data.terraform_remote_state.foundation.outputs
  datasets        = local.foundation.bigquery_datasets
  project_id      = split(".", local.datasets.silver)[0]
  region          = "europe-west1"
  builder         = "smartgrid-batch-build@${local.project_id}.iam.gserviceaccount.com"
  model_bucket    = "${local.project_id}-ml"
  raw_bucket      = trimprefix(local.foundation.raw_bucket_uri, "gs://")
  source          = "${path.module}/../../iot"
  archive_bucket  = google_storage_bucket.iot.name
  bronze_table_id = "streaming_raw_events"

  build_files = merge(
    { for name in fileset(local.source, "*.{py,sql,yaml,txt}") : name => "${local.source}/${name}" },
    {
      Dockerfile                 = "${local.source}/Dockerfile"
      "price_predictor.py"       = "${path.module}/../../ml/price_predictor.py"
      "batch_quality_rules.yaml" = "${path.module}/../../batch/quality_rules.yaml"
    },
  )
  revision = substr(sha256(join(",", concat(
    [for name in keys(local.build_files) : "${name}:${filesha256(local.build_files[name])}"],
    [filesha256("${path.module}/../scripts/cloudbuild.yaml")],
  ))), 0, 20)
  image = "${local.region}-docker.pkg.dev/${local.project_id}/smartgrid-batch/iot:${local.revision}"

  runtime_environment = {
    PROJECT_ID         = local.project_id
    REGION             = local.region
    IOT_BUCKET         = local.archive_bucket
    OPS_DATASET        = local.datasets.ops
    MODEL_MANIFEST_URI = "gs://${local.model_bucket}/ml_release/current.json"
  }
}

provider "google" {
  project = local.project_id
  region  = local.region
}

provider "google-beta" {
  project = local.project_id
  region  = local.region
}

resource "google_project_service_identity" "pubsub" {
  provider = google-beta
  service  = "pubsub.googleapis.com"
}

resource "google_service_account" "iot" {
  for_each = {
    simulator = "smartgrid-iot-simulator"
    processor = "smartgrid-iot-processor"
    push      = "smartgrid-iot-push"
  }

  account_id   = each.value
  display_name = "SmartGrid Pulse IoT - ${each.key}"
}

resource "google_storage_bucket" "iot" {
  name                        = "${local.project_id}-iot"
  location                    = local.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false
}

resource "google_storage_bucket_iam_member" "iot" {
  for_each = {
    builder       = { member = "serviceAccount:${local.builder}", role = "roles/storage.objectViewer" }
    simulator     = { member = google_service_account.iot["simulator"].member, role = "roles/storage.objectUser" }
    processor     = { member = google_service_account.iot["processor"].member, role = "roles/storage.objectUser" }
    bronze_writer = { member = google_project_service_identity.pubsub.member, role = "roles/storage.objectCreator" }
    bronze_reader = { member = google_project_service_identity.pubsub.member, role = "roles/storage.legacyBucketReader" }
  }

  bucket = local.archive_bucket
  role   = each.value.role
  member = each.value.member
}

resource "google_storage_bucket_iam_member" "simulator_source" {
  bucket = local.raw_bucket
  role   = "roles/storage.objectViewer"
  member = google_service_account.iot["simulator"].member
}

resource "google_storage_bucket_iam_member" "approved_model" {
  for_each = toset(["simulator", "processor"])

  bucket = local.model_bucket
  role   = "roles/storage.objectViewer"
  member = google_service_account.iot[each.key].member
}

resource "google_project_iam_member" "bigquery_jobs" {
  for_each = toset(["simulator", "processor"])

  project = local.project_id
  role    = "roles/bigquery.jobUser"
  member  = google_service_account.iot[each.key].member
}

resource "google_bigquery_table_iam_member" "iot" {
  for_each = {
    bronze      = { dataset = local.datasets.bronze, table = local.bronze_table_id, member = google_project_service_identity.pubsub.member }
    staging     = { dataset = local.datasets.staging, table = "iot_observations_clean", member = google_service_account.iot["processor"].member }
    silver      = { dataset = local.datasets.silver, table = "energy_weather_clean", member = google_service_account.iot["processor"].member }
    process_ops = { dataset = local.datasets.ops, table = "pipeline_runs", member = google_service_account.iot["processor"].member }
    publish_ops = { dataset = local.datasets.ops, table = "pipeline_runs", member = google_service_account.iot["simulator"].member }
    rejects     = { dataset = local.datasets.ops, table = "data_quality_rejects", member = google_service_account.iot["processor"].member }
  }

  dataset_id = split(".", each.value.dataset)[1]
  table_id   = each.value.table
  role       = "roles/bigquery.dataEditor"
  member     = each.value.member
}

resource "google_storage_bucket_object" "build_source" {
  for_each = local.build_files

  bucket = local.archive_bucket
  name   = "images/${local.revision}/${each.key}"
  source = each.value

  lifecycle {
    create_before_destroy = true
  }
}

resource "terraform_data" "iot_image" {
  triggers_replace = local.image

  provisioner "local-exec" {
    interpreter = ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command"]
    command     = "& $env:SMARTGRID_BUILD_SCRIPT"
    environment = {
      SMARTGRID_BUILD_SCRIPT  = abspath("${path.module}/../scripts/build_image.ps1")
      SMARTGRID_BUILD_PROJECT = local.project_id
      SMARTGRID_BUILD_REGION  = local.region
      SMARTGRID_BUILD_IMAGE   = local.image
      SMARTGRID_BUILD_SOURCE  = "gs://${local.archive_bucket}/images/${local.revision}"
      SMARTGRID_BUILD_ACCOUNT = "projects/${local.project_id}/serviceAccounts/${local.builder}"
    }
  }

  depends_on = [google_storage_bucket_object.build_source, google_storage_bucket_iam_member.iot]
}

data "google_composer_environment" "gold" {
  count = var.enable_gold_handoff ? 1 : 0

  name   = "smartgrid-airflow"
  region = local.region
}

resource "google_project_iam_member" "gold_trigger" {
  count = var.enable_gold_handoff ? 1 : 0

  project = local.project_id
  role    = "roles/composer.user"
  member  = google_service_account.iot["processor"].member
}

resource "google_cloud_run_v2_service" "processor" {
  name                = "smartgrid-iot-processor"
  location            = local.region
  ingress             = "INGRESS_TRAFFIC_INTERNAL_ONLY"
  deletion_protection = true

  template {
    service_account                  = google_service_account.iot["processor"].email
    timeout                          = "300s"
    max_instance_request_concurrency = 1

    scaling {
      max_instance_count = 3
    }

    containers {
      image = local.image

      resources {
        limits = { cpu = "1", memory = "1Gi" }
      }

      dynamic "env" {
        for_each = merge(local.runtime_environment, {
          SILVER_TABLE      = "${local.datasets.silver}.energy_weather_clean"
          IOT_STAGING_TABLE = "${local.datasets.staging}.iot_observations_clean"
          GOLD_AIRFLOW_URI  = var.enable_gold_handoff ? data.google_composer_environment.gold[0].config[0].airflow_uri : ""
        })

        content {
          name  = env.key
          value = env.value
        }
      }
    }
  }

  depends_on = [terraform_data.iot_image, google_project_iam_member.bigquery_jobs,
  google_bigquery_table_iam_member.iot, google_storage_bucket_iam_member.approved_model, google_project_iam_member.gold_trigger]
}

resource "google_cloud_run_v2_job" "simulator" {
  name                = "smartgrid-iot-simulator"
  location            = local.region
  deletion_protection = true

  template {
    task_count  = 1
    parallelism = 1

    template {
      service_account = google_service_account.iot["simulator"].email
      timeout         = "86400s"
      max_retries     = 1

      containers {
        image   = local.image
        command = ["python"]
        args    = ["simulate.py"]

        resources {
          limits = { cpu = "1", memory = "512Mi" }
        }

        dynamic "env" {
          for_each = merge(local.runtime_environment, {
            IOT_SOURCE_URI       = local.foundation.raw_object_uris.iot
            IOT_TOPIC            = google_pubsub_topic.telemetry.id
            IOT_INTERVAL_SECONDS = tostring(var.simulation_interval_seconds)
            IOT_MAX_EVENTS       = tostring(var.simulation_max_events)
          })

          content {
            name  = env.key
            value = env.value
          }
        }
      }
    }
  }

  depends_on = [terraform_data.iot_image, google_storage_bucket_iam_member.simulator_source,
    google_storage_bucket_iam_member.approved_model, google_project_iam_member.bigquery_jobs,
  google_bigquery_table_iam_member.iot, google_pubsub_topic_iam_member.simulator, google_pubsub_subscription_iam_member.forward_dlq]
}

output "simulator_job" {
  value = google_cloud_run_v2_job.simulator.name
}

output "telemetry_topic" {
  value = google_pubsub_topic.telemetry.id
}

output "iot_archive_bucket" {
  value = "gs://${local.archive_bucket}"
}
