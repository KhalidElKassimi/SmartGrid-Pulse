[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'

$bytes = [Convert]::FromBase64String($env:SMARTGRID_GOLD_LINEAGE_CONFIG)
$config = [Text.Encoding]::UTF8.GetString($bytes) | ConvertFrom-Json
$token = gcloud auth application-default print-access-token --quiet
if ($LASTEXITCODE -ne 0 -or !$token) { throw 'Authentification ADC indisponible.' }
$headers = @{ Authorization = "Bearer $token"; 'X-Goog-User-Project' = $config.project }
$parent = "projects/$($config.project)/locations/$($config.location)"
$lineageUrl = "https://datalineage.googleapis.com/v1/$parent"

function Invoke-JsonPost {
    param([string]$Uri, [hashtable]$Body)

    $json = $Body | ConvertTo-Json -Depth 15 -Compress
    Invoke-RestMethod -Method Post -Uri $Uri -Headers $headers -TimeoutSec 30 -ContentType 'application/json' -Body $json
}

function Get-MissingGoldLinks {
    $found = (Invoke-JsonPost "${lineageUrl}:searchLinks" @{
        source = @{ fullyQualifiedName = "bigquery:$($config.source)" }
        pageSize = 100
    }).links
    $targets = @($found | ForEach-Object { $_.target.fullyQualifiedName })
    $config.targets | Where-Object { $targets -cnotcontains "bigquery:$_" }
}

$missing = @(Get-MissingGoldLinks)
if (!$missing.Count) {
    Write-Output 'Liens Silver vers Gold deja presents.'
    exit 0
}

# La reprise se base sur un chargement Gold effectif, horodate dans le journal.
$sql = @'
SELECT run_id, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', finished_at, 'UTC')
FROM __JOURNAL__
WHERE pipeline_name = 'publish_gold' AND step = 'publish'
  AND status = 'SUCCEEDED' AND rows_written > 0
ORDER BY finished_at DESC
LIMIT 1
'@
$quotedJournal = [string][char]96 + $config.journal + [char]96
$sql = $sql.Replace('__JOURNAL__', $quotedJournal)
$queryUrl = "https://bigquery.googleapis.com/bigquery/v2/projects/$($config.project)/queries"
$result = Invoke-JsonPost $queryUrl @{
    query = $sql
    useLegacySql = $false
    location = $config.location
    timeoutMs = 10000
}
for ($attempt = 0; !$result.jobComplete -and $attempt -lt 10; $attempt++) {
    Start-Sleep -Seconds 2
    $result = Invoke-RestMethod -Uri "$queryUrl/$($result.jobReference.jobId)?location=$($config.location)" -Headers $headers -TimeoutSec 20
}
if (!$result.jobComplete -or !$result.rows) { throw 'Aucun chargement Gold confirme dans le journal.' }
$runName = $result.rows[0].f[0].v
$finishedAt = $result.rows[0].f[1].v

$sha = [Security.Cryptography.SHA256]::Create()
try {
    $sourceBytes = [Text.Encoding]::UTF8.GetBytes("$($config.project)/publish_gold/$runName")
    $runId = [Guid]::new([byte[]]($sha.ComputeHash($sourceBytes)[0..15])).ToString()
    $requestBytes = [Text.Encoding]::UTF8.GetBytes($runId + '/' + ($missing -join ','))
    $requestId = [Guid]::new([byte[]]($sha.ComputeHash($requestBytes)[0..15])).ToString()
} finally {
    $sha.Dispose()
}

$event = @{
    eventType = 'COMPLETE'
    eventTime = $finishedAt
    producer = 'urn:smartgrid-pulse:terraform:dataplex'
    schemaURL = 'https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent'
    run = @{ runId = $runId }
    job = @{ namespace = "airflow://$($config.project)/smartgrid-airflow"; name = 'publish_gold.publish' }
    inputs = @(@{ namespace = 'bigquery'; name = $config.source })
    outputs = @($missing | ForEach-Object { @{ namespace = 'bigquery'; name = $_ } })
}
$published = Invoke-JsonPost "${lineageUrl}:processOpenLineageRunEvent?requestId=$requestId" $event
if (!$published.lineageEvents) { throw 'Aucun evenement de tracabilite retourne par Google Cloud.' }
Write-Output ("Tracabilite Gold acceptee pour " + $runName + " et " + $missing.Count + " tables.")
