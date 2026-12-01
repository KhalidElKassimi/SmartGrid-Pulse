resource "terraform_data" "gold_lineage" {
  triggers_replace = {
    source  = local.silver_table
    targets = sort(concat([local.gold_fact], [for dimension in keys(local.gold_dimensions) : "${local.datasets.gold}.${dimension}"]))
    script  = filesha256("${path.module}/publish_gold_lineage.ps1")
  }

  provisioner "local-exec" {
    interpreter = ["powershell", "-NoProfile", "-NonInteractive", "-Command"]
    working_dir = path.module
    command     = "& './publish_gold_lineage.ps1'"

    environment = {
      SMARTGRID_GOLD_LINEAGE_CONFIG = base64encode(jsonencode({
        project  = local.project
        location = local.region
        journal  = local.ops_runs
        source   = self.triggers_replace.source
        targets  = self.triggers_replace.targets
      }))
    }
  }

  depends_on = [terraform_data.catalog_aspects, google_project_service.governance]
}
