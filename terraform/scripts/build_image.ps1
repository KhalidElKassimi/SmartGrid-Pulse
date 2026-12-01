$ErrorActionPreference = 'Stop'

$project = $env:SMARTGRID_BUILD_PROJECT
$region = $env:SMARTGRID_BUILD_REGION
$image = $env:SMARTGRID_BUILD_IMAGE
$source = $env:SMARTGRID_BUILD_SOURCE
$account = $env:SMARTGRID_BUILD_ACCOUNT
$config = Join-Path $PSScriptRoot 'cloudbuild.yaml'

# Une reprise Terraform peut retrouver une image immuable déjà publiée.
$ErrorActionPreference = 'Continue'
$lookup = & gcloud artifacts docker images describe $image "--project=$project" '--format=value(image_summary.digest)' 2>&1
$lookupExit = $LASTEXITCODE
$ErrorActionPreference = 'Stop'
if ($lookupExit -eq 0) { return }
if (($lookup | Out-String) -notmatch 'NOT_FOUND|NOT FOUND|not found|does not exist') {
    throw ($lookup | Out-String)
}

& gcloud builds submit --no-source "--config=$config" "--project=$project" "--region=$region" `
    "--service-account=$account" "--substitutions=_SOURCE=$source,_IMAGE=$image" --polling-interval=10 --suppress-logs --quiet
if ($LASTEXITCODE -ne 0) { throw "La construction Cloud Build a échoué (code $LASTEXITCODE)." }
