param(
    [switch]$DryRun
)

$ErrorActionPreference = "Stop"

$ProjectRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
$DataRoot = Join-Path $ProjectRoot "data"
$AmazonRaw = Join-Path $DataRoot "raw\amazon"

if (-not (Test-Path $DataRoot)) {
    throw "Data folder not found: $DataRoot"
}

$KeepAmazonFiles = @(
    "amazon_reviews_us_Wireless_v1_00.tsv",
    "amazon_reviews_us_Books_v1_02.tsv",
    "amazon_reviews_us_Music_v1_00.tsv",
    "amazon_reviews_us_PC_v1_00.tsv",
    "amazon_reviews_us_Electronics_v1_00.tsv",
    "amazon_reviews_us_Video_DVD_v1_00.tsv",
    "amazon_reviews_us_Software_v1_00.tsv",
    "amazon_reviews_us_Video_v1_00.tsv",
    "amazon_reviews_us_Gift_Card_v1_00.tsv"
)

$Targets = New-Object System.Collections.Generic.List[string]

$ZipPath = Join-Path $DataRoot "downloads\cynthiarempel_amazon-us-customer-reviews-dataset\amazon-us-customer-reviews-dataset.zip"
if (Test-Path $ZipPath) {
    $Targets.Add($ZipPath)
}

$BronzeAmazon = Join-Path $DataRoot "bronze\amazon_reviews"
if (Test-Path $BronzeAmazon) {
    $Targets.Add($BronzeAmazon)
}

if (Test-Path $AmazonRaw) {
    Get-ChildItem -LiteralPath $AmazonRaw -File -Filter "*.tsv" |
        Where-Object { $KeepAmazonFiles -notcontains $_.Name } |
        ForEach-Object { $Targets.Add($_.FullName) }
}

function Get-SizeBytes($Path) {
    if (Test-Path -LiteralPath $Path -PathType Container) {
        return (Get-ChildItem -LiteralPath $Path -Recurse -File | Measure-Object -Property Length -Sum).Sum
    }
    if (Test-Path -LiteralPath $Path -PathType Leaf) {
        return (Get-Item -LiteralPath $Path).Length
    }
    return 0
}

$BeforeBytes = Get-SizeBytes $DataRoot
$DeleteBytes = 0

Write-Host "Project: $ProjectRoot"
Write-Host "Data before cleanup: $([math]::Round($BeforeBytes / 1GB, 2)) GB"
Write-Host ""
Write-Host "Keeping Amazon subset:"
$KeepAmazonFiles | ForEach-Object { Write-Host "  KEEP $_" }
Write-Host ""
Write-Host "Cleanup targets:"

foreach ($Target in $Targets) {
    $SizeBytes = Get-SizeBytes $Target
    $DeleteBytes += $SizeBytes
    Write-Host "  REMOVE $Target ($([math]::Round($SizeBytes / 1GB, 2)) GB)"
}

Write-Host ""
Write-Host "Estimated after cleanup: $([math]::Round(($BeforeBytes - $DeleteBytes) / 1GB, 2)) GB"

if ($DryRun) {
    Write-Host ""
    Write-Host "Dry run only. Re-run without -DryRun to delete the files."
    exit 0
}

foreach ($Target in $Targets) {
    if (Test-Path -LiteralPath $Target) {
        Remove-Item -LiteralPath $Target -Recurse -Force
    }
}

$AfterBytes = Get-SizeBytes $DataRoot
Write-Host ""
Write-Host "Cleanup complete."
Write-Host "Data after cleanup: $([math]::Round($AfterBytes / 1GB, 2)) GB"

if ($AfterBytes -gt 30GB) {
    Write-Warning "Data is still above 30 GB. Consider reducing the Amazon keep list further."
}
