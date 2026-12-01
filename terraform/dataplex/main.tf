terraform {
  required_version = ">= 1.5.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 7.0"
    }
  }
}

variable "owner_team" {
  description = "Équipe responsable des données du projet."
  type        = string
  default     = "Équipe SmartGrid Pulse"

  validation {
    condition     = length(trimspace(var.owner_team)) > 0
    error_message = "Renseigne le nom de l’équipe responsable."
  }
}

data "terraform_remote_state" "foundation" {
  backend = "local"
  config = {
    path = abspath("${path.module}/../terraform.tfstate")
  }
}

data "terraform_remote_state" "gold" {
  backend = "local"
  config = {
    path = abspath("${path.module}/../gold/terraform.tfstate")
  }
}

locals {
  datasets     = data.terraform_remote_state.foundation.outputs.bigquery_datasets
  raw_objects  = data.terraform_remote_state.foundation.outputs.raw_object_uris
  gold_fact    = data.terraform_remote_state.gold.outputs.gold_fact_table
  project      = split(".", local.datasets.gold)[0]
  region       = "europe-west1"
  aspect_id    = "smartgrid-governance"
  gold_dataset = split(".", local.datasets.gold)[1]
  silver_table = "${local.datasets.silver}.energy_weather_clean"
  ops_runs     = "${local.datasets.ops}.pipeline_runs"
  ops_rejects  = "${local.datasets.ops}.data_quality_rejects"
  gold_view    = "${local.datasets.gold}.vw_demand_weather"

  catalog_fields = {
    layer         = { label = "Couche", position = 1 }
    owner_team    = { label = "Équipe responsable", position = 2 }
    description   = { label = "Description métier", position = 3 }
    source        = { label = "Provenance", position = 4 }
    destination   = { label = "Utilisation", position = 5 }
    grain_and_key = { label = "Granularité et clé", position = 6 }
    units         = { label = "Unités", position = 7 }
    refresh       = { label = "Fréquence de mise à jour", position = 8 }
    access        = { label = "Accès", position = 9 }
    quality       = { label = "Qualité et suivi", position = 10 }
  }

  catalog_config = {
    project        = local.project
    project_number = data.google_project.smartgrid.number
    location       = local.region
    aspect_type    = local.aspect_id
    entries = {
      for asset, fields in local.catalog_entries :
      asset => merge(fields, { owner_team = trimspace(var.owner_team) })
    }
  }
}

provider "google" {
  project = local.project
  region  = local.region
}

data "google_project" "smartgrid" {
  project_id = local.project
}

resource "google_project_service" "governance" {
  for_each = toset(["dataplex.googleapis.com", "datalineage.googleapis.com"])

  service            = each.value
  disable_on_destroy = false
}

resource "google_dataplex_aspect_type" "smartgrid" {
  aspect_type_id = local.aspect_id
  location       = local.region
  display_name   = "Fiche de gouvernance SmartGrid Pulse"
  description    = "Provenance, granularité, unités, droits et contrôles des données SmartGrid Pulse."

  metadata_template = jsonencode({
    name = "governance"
    type = "record"
    recordFields = [
      for name, field in local.catalog_fields : {
        name        = name
        type        = "string"
        index       = field.position
        constraints = { required = true }
        annotations = { displayName = field.label }
      }
    ]
  })

  depends_on = [google_project_service.governance]
}

resource "terraform_data" "catalog_aspects" {
  triggers_replace = {
    config = local.catalog_config
    script = filesha256("${path.module}/publish_aspects.ps1")
  }

  provisioner "local-exec" {
    interpreter = ["powershell", "-NoProfile", "-NonInteractive", "-Command"]
    working_dir = path.module
    command     = "& './publish_aspects.ps1'"

    environment = {
      SMARTGRID_DATAPLEX_CONFIG = base64encode(jsonencode(local.catalog_config))
    }
  }

  depends_on = [google_dataplex_aspect_type.smartgrid]
}

output "catalog_aspect_type" {
  description = "Type de fiche SmartGrid Pulse dans Dataplex."
  value       = google_dataplex_aspect_type.smartgrid.name
}

output "catalog_config" {
  description = "Références et contenu attendu, utilisés pour vérifier les fiches publiées."
  value       = local.catalog_config
}
