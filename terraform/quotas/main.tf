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

locals {
  project_id = split(".", data.terraform_remote_state.foundation.outputs.bigquery_datasets.silver)[0]
}

variable "quota_contact_email" {
  description = "Adresse du compte Google autorisé à demander une augmentation de quota pour ce projet."
  type        = string
}

provider "google" {
  project               = local.project_id
  billing_project       = local.project_id
  user_project_override = true
}

resource "google_project_service" "cloud_quotas" {
  project            = local.project_id
  service            = "cloudquotas.googleapis.com"
  disable_on_destroy = false
}

resource "google_cloud_quotas_quota_preference" "spark_cpu" {
  parent        = "projects/${local.project_id}"
  name          = "smartgrid-cpus-all-regions"
  service       = "compute.googleapis.com"
  quota_id      = "CPUS-ALL-REGIONS-per-project"
  contact_email = var.quota_contact_email
  justification = "Run one SmartGrid Dataproc Serverless Spark batch requiring 12 vCPUs alongside up to 10 vCPUs already in use."

  quota_config {
    preferred_value = 24
  }

  depends_on = [google_project_service.cloud_quotas]
}
