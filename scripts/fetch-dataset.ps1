<#
.SYNOPSIS
Download, optionally verify SHA-256, decompress (.rgraph.gz or raw .rgraph),
and structurally verify an RGRAPH01 snapshot with `rgraph inspect --verify`.

.EXAMPLE
.\scripts\fetch-dataset.ps1 -Url "https://data.unbatch.dev/rgraph/cc-2026-domain/latest/cc-2026-domain.rgraph.gz" -Sha256 "1c75f4556fcd6e46178326be32e6ecb64ae83c321b23230050b3293d626f6b51" -Out .\data\cc-2026-domain.rgraph
#>

[CmdletBinding()]
param(
    [Parameter(Mandatory = $false)]
    [string]$Url = $env:RGRAPH_SNAPSHOT_URL,

    [Parameter(Mandatory = $false)]
    [string]$Sha256 = $env:RGRAPH_SNAPSHOT_SHA256,

    [Parameter(Mandatory = $true)]
    [string]$Out,

    [Parameter(Mandatory = $false)]
    [string]$RgraphBin = $(if ($env:RGRAPH_BIN) { $env:RGRAPH_BIN } else { "rgraph" }),

    [switch]$NoVerify
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if ([string]::IsNullOrWhiteSpace($Url)) {
    throw "Parameter -Url (or environment variable RGRAPH_SNAPSHOT_URL) is required."
}

$explicitRgraph = $PSBoundParameters.ContainsKey("RgraphBin")
$outFull = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Out)
$outDir = Split-Path -Parent $outFull
if (-not [string]::IsNullOrEmpty($outDir)) {
    New-Item -ItemType Directory -Force -Path $outDir | Out-Null
}

$pidTag = $PID
$tmpDl = "$outFull.download.$pidTag"
$tmpOut = "$outFull.tmp.$pidTag"

$protoRedir = if ($Url.StartsWith("https://", [System.StringComparison]::OrdinalIgnoreCase)) { "=https" } else { "=https,http" }

try {
    Write-Host "[fetch] Downloading $Url ..."
    if (Get-Command curl.exe -ErrorAction SilentlyContinue) {
        & curl.exe -fsSL --connect-timeout 30 --proto '=https,http' --proto-redir $protoRedir --retry 3 --retry-delay 2 -o $tmpDl -- $Url
        if ($LASTEXITCODE -ne 0) {
            throw "curl.exe failed with exit code $LASTEXITCODE"
        }
    } else {
        $ProgressPreference = "SilentlyContinue"
        Invoke-WebRequest -Uri $Url -OutFile $tmpDl -UseBasicParsing
    }

    if (-not [string]::IsNullOrWhiteSpace($Sha256)) {
        $expected = ($Sha256.Trim().Split()[0]).ToLowerInvariant()
        $actual = (Get-FileHash -Path $tmpDl -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($actual -ne $expected) {
            throw "SHA-256 mismatch for downloaded artifact. Expected: $expected, Actual: $actual"
        }
        Write-Host "[fetch] SHA-256 verified ($actual)"
    } else {
        Write-Host "[fetch] Warning: -Sha256 / RGRAPH_SNAPSHOT_SHA256 not set; skipping archive SHA-256 check"
    }

    # Detect gzip by URL path or 2-byte gzip magic header (0x1f 0x8b).
    $urlNoQuery = ($Url -split '\?')[0]
    $isGzip = $urlNoQuery.EndsWith(".gz", [System.StringComparison]::OrdinalIgnoreCase)
    if (-not $isGzip) {
        $magic = New-Object byte[] 2
        $fs = [System.IO.File]::OpenRead($tmpDl)
        try {
            $read = $fs.Read($magic, 0, 2)
        } finally {
            $fs.Dispose()
        }
        if ($read -eq 2 -and $magic[0] -eq 0x1F -and $magic[1] -eq 0x8B) {
            $isGzip = $true
        }
    }

    if ($isGzip) {
        Write-Host "[fetch] Decompressing gzip archive -> $outFull"
        $inStream = [System.IO.File]::OpenRead($tmpDl)
        try {
            $gzStream = New-Object System.IO.Compression.GZipStream($inStream, [System.IO.Compression.CompressionMode]::Decompress)
            try {
                $outStream = [System.IO.File]::Create($tmpOut)
                try {
                    $gzStream.CopyTo($outStream, 1048576)
                } finally {
                    $outStream.Dispose()
                }
            } finally {
                $gzStream.Dispose()
            }
        } finally {
            $inStream.Dispose()
        }
        Remove-Item -Force $tmpDl -ErrorAction SilentlyContinue
    } else {
        Move-Item -Force $tmpDl $tmpOut
    }

    if (-not $NoVerify) {
        if (Get-Command $RgraphBin -ErrorAction SilentlyContinue) {
            Write-Host "[fetch] Verifying RGRAPH01 checksums & structure..."
            & $RgraphBin inspect $tmpOut --verify | Out-Null
            if ($LASTEXITCODE -ne 0) {
                throw "rgraph inspect --verify failed with exit code $LASTEXITCODE"
            }
        } elseif ($explicitRgraph) {
            throw "Explicit -RgraphBin '$RgraphBin' not found in PATH or filesystem."
        } else {
            Write-Host "[fetch] Warning: '$RgraphBin' not found; skipping RGRAPH01 verification"
        }
    }

    Move-Item -Force $tmpOut $outFull
    Write-Host "[fetch] Snapshot ready: $outFull"
} finally {
    if (Test-Path $tmpDl) { Remove-Item -Force $tmpDl -ErrorAction SilentlyContinue }
    if (Test-Path $tmpOut) { Remove-Item -Force $tmpOut -ErrorAction SilentlyContinue }
}
