terraform {
  required_version = ">= 1.5.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 7.0"
    }
  }
}

variable "project_id" {
  description = "Identifiant du projet GCP qui héberge le bucket Bronze."
  type        = string
}

variable "region" {
  description = "Région du bucket Cloud Storage."
  type        = string
  default     = "europe-west1"
}

provider "google" {
  project = var.project_id
  region  = var.region
}

locals {
  raw_objects = {
    batch = {
      name         = "raw/batch/energy_temperature_2015_2017.csv"
      source       = "${path.module}/../data/raw_batch_data/energy_temperature_2015_2017.csv"
      content_type = "text/csv"
    }
    iot = {
      name         = "raw/iot/events_2018.ndjson"
      source       = "${path.module}/../data/raw_event_data/events_2018.ndjson"
      content_type = "application/x-ndjson"
    }
  }
}

resource "google_storage_bucket" "raw_bronze" {
  project                     = var.project_id
  name                        = "${var.project_id}-raw-bronze"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false
}

resource "google_storage_bucket_object" "raw" {
  for_each = local.raw_objects

  bucket       = google_storage_bucket.raw_bronze.name
  name         = each.value.name
  source       = each.value.source
  content_type = each.value.content_type
}

output "raw_bucket_uri" {
  description = "URI du bucket Cloud Storage Bronze."
  value       = "gs://${google_storage_bucket.raw_bronze.name}"
}

output "raw_object_uris" {
  description = "URI des entrées batch et IoT."
  value = {
    for key, object in google_storage_bucket_object.raw : key => "gs://${object.bucket}/${object.name}"
  }
}
