[CmdletBinding()]
param([switch]$VerifyOnly)

$ErrorActionPreference = 'Stop'

if ($env:SMARTGRID_DATAPLEX_CONFIG) {
    $bytes = [Convert]::FromBase64String($env:SMARTGRID_DATAPLEX_CONFIG)
    $config = [Text.Encoding]::UTF8.GetString($bytes) | ConvertFrom-Json
} elseif ($VerifyOnly) {
    $configJson = terraform "-chdir=$PSScriptRoot" output -json catalog_config
    if ($LASTEXITCODE -ne 0) { throw 'Sortie Terraform catalog_config indisponible.' }
    $config = $configJson | ConvertFrom-Json
} else {
    throw 'Le dossier terraform/dataplex fournit la configuration lors de terraform apply.'
}

$token = gcloud auth application-default print-access-token --quiet
if ($LASTEXITCODE -ne 0 -or !$token) { throw 'Authentification ADC indisponible.' }
$headers = @{ Authorization = "Bearer $token"; 'X-Goog-User-Project' = $config.project }

$parent = "projects/$($config.project)/locations/$($config.location)"
$catalogUrl = "https://dataplex.googleapis.com/v1/$parent"
$entryPrefix = "$catalogUrl/entryGroups/@bigquery/entries/bigquery.googleapis.com/projects/$($config.project)/datasets"
$aspectKey = "$($config.project_number).$($config.location).$($config.aspect_type)"
$aspectType = "projects/$($config.project_number)/locations/$($config.location)/aspectTypes/$($config.aspect_type)"
$view = '?view=CUSTOM&aspectTypes=' + [Uri]::EscapeDataString($aspectType)

function Test-Aspect {
    param($Entry, $Expected)

    if (!$Entry.aspects) { return $false }
    $property = $Entry.aspects.PSObject.Properties | Where-Object Name -CEQ $aspectKey
    if (!$property -or !$property.Value.data) { return $false }
    $data = $property.Value.data
    foreach ($field in $Expected.PSObject.Properties) {
        $actual = $data.PSObject.Properties | Where-Object Name -CEQ $field.Name
        if (!$actual -or [string]$actual.Value -cne [string]$field.Value) { return $false }
    }
    return $true
}

$count = 0
foreach ($asset in $config.entries.PSObject.Properties) {
    $entryUrl = "$entryPrefix/$($asset.Name)$view"
    $entry = Invoke-RestMethod -Uri $entryUrl -Headers $headers -TimeoutSec 30
    if (!(Test-Aspect $entry $asset.Value)) {
        if ($VerifyOnly) { throw "Fiche absente ou differente de Terraform pour $($asset.Name)." }

        Write-Output ("Publication - " + $asset.Name)
        $payload = @{
            entry = @{
                name = $entry.name
                aspects = @{
                    $aspectKey = @{ aspectType = $aspectType; data = $asset.Value }
                }
            }
            updateMask = 'aspects'
            aspectKeys = @($aspectKey)
            deleteMissingAspects = $false
        } | ConvertTo-Json -Depth 10 -Compress

        $null = Invoke-RestMethod -Method Post -Uri "${catalogUrl}:modifyEntry" -Headers $headers -TimeoutSec 30 -ContentType 'application/json; charset=utf-8' -Body ([Text.Encoding]::UTF8.GetBytes($payload))
        $entry = Invoke-RestMethod -Uri $entryUrl -Headers $headers -TimeoutSec 30
        if (!(Test-Aspect $entry $asset.Value)) { throw "Fiche non verifiee pour $($asset.Name)." }
    }

    Write-Output ("Fiche verifiee - " + $entry.fullyQualifiedName)
    $count++
}
Write-Output "$count fiches Dataplex verifiees."
