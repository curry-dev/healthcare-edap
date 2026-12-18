# Download one completed reporting export without storage keys or SQL compute.
# Requires Azure CLI signed in with read/list permission on the Gold container.
[CmdletBinding()]
param(
    [Parameter(Mandatory=$true)]
    [ValidatePattern('^[0-9]{8}T[0-9]{6}Z-[a-f0-9]{8}$')]
    [string]$ExportId,
    [string]$Destination = (Join-Path $HOME "healthcare-powerbi-data"),
    [ValidatePattern('^[a-z0-9]{3,24}$')]
    [string]$StorageAccount = "adlsdevankshihdp"
)
$ErrorActionPreference = "Stop"
$root = Join-Path $Destination $ExportId
if (Test-Path $root) { throw "Destination already exists; choose a different folder." }
$raw = Join-Path $root "raw"
$data = Join-Path $root "data"
New-Item -ItemType Directory -Path $raw,$data | Out-Null

# Pull the completion manifest first; a partial export must not be used.
az storage blob download-batch --account-name $StorageAccount --source gold --destination "$raw" --pattern "_powerbi/$ExportId/_manifest/part-*.json" --auth-mode login --only-show-errors | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Manifest download failed." }
$export = Join-Path (Join-Path $raw "_powerbi") $ExportId
$manifestDir = Join-Path $export "_manifest"
if (!(Test-Path $manifestDir)) { throw "No completion manifest; export may be incomplete." }
$manifestFiles = @(Get-ChildItem $manifestDir -Filter "part-*.json" -File)
if ($manifestFiles.Count -ne 1) { throw "Expected exactly one completion manifest." }
$manifest = @(Get-Content $manifestFiles[0].FullName | ForEach-Object { $_ | ConvertFrom-Json })
$expected = @("dim_date","dim_patient","dim_provider","dim_organization","dim_payer","dim_fhir_patient","fact_encounter","fact_claim","fact_condition","fact_procedure","fact_medication","fact_observation","fact_fhir_resource","bridge_fhir_code")
if ($manifest.Count -ne $expected.Count -or @($manifest.table_name | Select-Object -Unique).Count -ne $expected.Count) { throw "Unexpected manifest row count or duplicate table." }
foreach ($entry in $manifest) {
    if ($entry.export_id -ne $ExportId -or $entry.table_name -notin $expected) { throw "Unexpected manifest entry." }
}
foreach ($entry in $manifest) {
    $table = $entry.table_name
    az storage blob download-batch --account-name $StorageAccount --source gold --destination "$raw" --pattern "_powerbi/$ExportId/$table/part-*.parquet" --auth-mode login --only-show-errors | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Download failed for $table." }
    $parts = @(Get-ChildItem (Join-Path $export $table) -Filter "part-*.parquet" -File)
    if ($parts.Count -ne 1) { throw "Expected one Parquet file for $table." }
    Copy-Item -LiteralPath $parts[0].FullName -Destination (Join-Path $data "$table.parquet")
    Write-Host "$table expected rows: $($entry.row_count)"
}
Copy-Item -LiteralPath $manifestFiles[0].FullName -Destination (Join-Path $root "manifest.jsonl")
Write-Host "Power BI snapshot ready: $data"
Write-Host "Keep this data private. Do not commit it or place it in a public GitHub repo."
