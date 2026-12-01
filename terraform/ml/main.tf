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

data "terraform_remote_state" "batch" {
  backend = "local"
  config = {
    path = abspath("${path.module}/../batch/terraform.tfstate")
  }
}

locals {
  datasets   = data.terraform_remote_state.foundation.outputs.bigquery_datasets
  project_id = split(".", local.datasets.silver)[0]
  region     = "europe-west1"
  silver_id  = "energy_weather_clean"
  repository = "smartgrid-batch"

  composer_account = "smartgrid-composer@${local.project_id}.iam.gserviceaccount.com"
  build_account    = "smartgrid-batch-build@${local.project_id}.iam.gserviceaccount.com"
  source_dir       = "${path.module}/../../ml"

  assets = {
    "silver_snapshot.sql"     = "text/plain"
    "training_monitoring.sql" = "text/plain"
  }

  images = {
    training = {
      package = "price-training"
      files = {
        "Dockerfile"         = "Dockerfile.train"
        "train_price.py"     = "train_price.py"
        "price_predictor.py" = "price_predictor.py"
        "training_rows.sql"  = "training_rows.sql"
      }
    }
    serving = {
      package = "price-predictor"
      files = {
        "Dockerfile"         = "Dockerfile"
        "price_predictor.py" = "price_predictor.py"
        "serving.py"         = "serving.py"
      }
    }
  }

  image_revisions = {
    for kind, image in local.images : kind => substr(sha256(join(",", concat([
      filesha256("${path.module}/../scripts/cloudbuild.yaml"),
    ], [for file in values(image.files) : filesha256("${local.source_dir}/${file}")]))), 0, 20)
  }
  image_uris = {
    for kind, image in local.images : kind => "${local.region}-docker.pkg.dev/${local.project_id}/${local.repository}/${image.package}:${local.image_revisions[kind]}"
  }
  build_sources = merge([
    for kind, image in local.images : {
      for name, file in image.files : "${kind}/${name}" => {
        name   = "build/${kind}/${local.image_revisions[kind]}/${name}"
        source = "${local.source_dir}/${file}"
      }
    }
  ]...)

  revision = substr(sha256(join(",", concat(values(local.image_revisions), [
    for name in concat(keys(local.assets), ["train_model.py"]) : filesha256("${local.source_dir}/${name}")
  ]))), 0, 20)

  dag_destination = split("/", trimprefix(data.google_composer_environment.batch.config[0].dag_gcs_prefix, "gs://"))
  dag_config = {
    project       = local.project_id
    region        = local.region
    bucket        = google_storage_bucket.ml.name
    revision      = local.revision
    training_job  = google_cloud_run_v2_job.training.name
    serving_image = local.image_uris.serving
    silver_table  = "${local.datasets.silver}.${local.silver_id}"
    runs_table    = "${local.datasets.ops}.pipeline_runs"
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

data "google_composer_environment" "batch" {
  name   = data.terraform_remote_state.batch.outputs.composer_environment
  region = local.region
}

resource "google_project_service" "ml" {
  service            = "aiplatform.googleapis.com"
  disable_on_destroy = false
}

resource "google_project_service_identity" "vertex" {
  provider = google-beta
  service  = google_project_service.ml.service
}

resource "google_project_iam_member" "vertex_publisher" {
  project = local.project_id
  role    = "roles/aiplatform.user"
  member  = "serviceAccount:${local.composer_account}"
}

resource "google_service_account" "trainer" {
  account_id   = "smartgrid-ml-trainer"
  display_name = "SmartGrid Pulse - entraînement ML"
}

resource "google_project_iam_member" "trainer_jobs" {
  project = local.project_id
  role    = "roles/bigquery.jobUser"
  member  = google_service_account.trainer.member
}

resource "google_bigquery_table_iam_member" "trainer_silver" {
  dataset_id = split(".", local.datasets.silver)[1]
  table_id   = local.silver_id
  role       = "roles/bigquery.dataViewer"
  member     = google_service_account.trainer.member
}

resource "google_project_iam_member" "vertex_agent" {
  project = local.project_id
  role    = "roles/aiplatform.serviceAgent"
  member  = google_project_service_identity.vertex.member
}

resource "google_storage_bucket" "ml" {
  name                        = "${local.project_id}-ml"
  location                    = local.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false

  versioning {
    enabled = true
  }
}

resource "google_storage_bucket_iam_member" "ml" {
  for_each = {
    composer = { member = "serviceAccount:${local.composer_account}", role = "roles/storage.objectUser" }
    trainer  = { member = google_service_account.trainer.member, role = "roles/storage.objectUser" }
    builder  = { member = "serviceAccount:${local.build_account}", role = "roles/storage.objectViewer" }
    vertex   = { member = google_project_service_identity.vertex.member, role = "roles/storage.objectViewer" }
  }

  bucket = google_storage_bucket.ml.name
  role   = each.value.role
  member = each.value.member
}

resource "google_storage_bucket_object" "asset" {
  for_each = local.assets

  bucket       = google_storage_bucket.ml.name
  name         = "assets/${local.revision}/${each.key}"
  source       = "${local.source_dir}/${each.key}"
  content_type = each.value

  lifecycle {
    create_before_destroy = true
  }
}

resource "google_storage_bucket_object" "image_source" {
  for_each = local.build_sources

  bucket = google_storage_bucket.ml.name
  name   = each.value.name
  source = each.value.source

  lifecycle {
    create_before_destroy = true
  }
}

resource "terraform_data" "image" {
  for_each         = local.image_uris
  triggers_replace = each.value

  provisioner "local-exec" {
    interpreter = ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command"]
    command     = "& $env:SMARTGRID_BUILD_SCRIPT"
    environment = {
      SMARTGRID_BUILD_SCRIPT  = abspath("${path.module}/../scripts/build_image.ps1")
      SMARTGRID_BUILD_PROJECT = local.project_id
      SMARTGRID_BUILD_REGION  = local.region
      SMARTGRID_BUILD_IMAGE   = each.value
      SMARTGRID_BUILD_SOURCE  = "gs://${google_storage_bucket.ml.name}/build/${each.key}/${local.image_revisions[each.key]}"
      SMARTGRID_BUILD_ACCOUNT = "projects/${local.project_id}/serviceAccounts/${local.build_account}"
    }
  }

  depends_on = [
    google_storage_bucket_object.image_source,
    google_storage_bucket_iam_member.ml["builder"],
  ]
}

resource "google_cloud_run_v2_job" "training" {
  name                = "smartgrid-train-price"
  location            = local.region
  deletion_protection = true

  template {
    task_count  = 1
    parallelism = 1

    template {
      service_account = google_service_account.trainer.email
      timeout         = "3600s"
      max_retries     = 0

      containers {
        name  = "train-price"
        image = local.image_uris.training

        resources {
          limits = { cpu = "2", memory = "4Gi" }
        }
      }
    }
  }

  depends_on = [
    terraform_data.image["training"],
    google_project_iam_member.trainer_jobs,
    google_bigquery_table_iam_member.trainer_silver,
    google_storage_bucket_iam_member.ml["trainer"],
  ]
}

resource "google_cloud_run_v2_job_iam_member" "composer_training" {
  location = local.region
  name     = google_cloud_run_v2_job.training.name
  role     = "roles/run.jobsExecutorWithOverrides"
  member   = "serviceAccount:${local.composer_account}"
}

resource "google_storage_bucket_object" "train_model" {
  bucket       = local.dag_destination[0]
  name         = "${join("/", slice(local.dag_destination, 1, length(local.dag_destination)))}/train_model.py"
  content      = replace(file("${local.source_dir}/train_model.py"), "__SMARTGRID_TRAIN_CONFIG__", jsonencode(local.dag_config))
  content_type = "text/x-python"

  depends_on = [
    google_project_service.ml,
    google_project_iam_member.vertex_publisher,
    google_cloud_run_v2_job_iam_member.composer_training,
    google_project_iam_member.vertex_agent,
    google_storage_bucket_iam_member.ml,
    google_storage_bucket_object.asset,
    terraform_data.image["serving"],
  ]
}

output "ml_artifact_bucket" {
  value = "gs://${google_storage_bucket.ml.name}"
}

output "approved_model_manifest_uri" {
  description = "Chemin que le futur service IoT utilisera après approbation d’un modèle."
  value       = "gs://${google_storage_bucket.ml.name}/ml_release/current.json"
}
