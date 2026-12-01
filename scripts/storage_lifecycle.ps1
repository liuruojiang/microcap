[CmdletBinding()]
param(
    [ValidateSet('Plan','Apply')][string]$Mode = 'Plan',
    [string[]]$PlanFile = @()
)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path -LiteralPath (Split-Path -Parent $PSScriptRoot)).Path
$rootPrefix = $root.TrimEnd([IO.Path]::DirectorySeparatorChar) + [IO.Path]::DirectorySeparatorChar
$now = [DateTimeOffset]::UtcNow
$verifiedArchives = @{}

function Resolve-ManagedFile([string]$relative) {
    if ([string]::IsNullOrWhiteSpace($relative) -or [IO.Path]::IsPathRooted($relative) -or
        $relative -match '(^|[/\\])\.\.?([/\\]|$)' -or $relative -match '[:*?\x00-\x1f]') {
        throw "Invalid relative path: $relative"
    }
    $full = [IO.Path]::GetFullPath((Join-Path $root $relative))
    if (-not $full.StartsWith($rootPrefix, [StringComparison]::OrdinalIgnoreCase)) { throw "Outside workspace" }
    $cursor = $full
    while ($cursor -ne $root) {
        if (Test-Path -LiteralPath $cursor) {
            $item = Get-Item -LiteralPath $cursor -Force
            if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw "Reparse point: $cursor" }
        }
        $cursor = Split-Path -Parent $cursor
    }
    return $full
}

function Get-Sha([string]$path) { (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash.ToLowerInvariant() }
function Assert-Hash([string]$path, [string]$expected) {
    if ($expected -notmatch '^[a-fA-F0-9]{64}$' -or -not (Test-Path -LiteralPath $path -PathType Leaf) -or
        (Get-Sha $path) -ne $expected.ToLowerInvariant()) { throw "Missing or changed proof: $path" }
}

function Assert-ArchiveCopy($entry, [string]$targetHash) {
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    if (@($entry.proofs).Count -ne 1) { throw 'Archive copy requires exactly one archive proof' }
    $p = $entry.proofs[0]
    if ($p.path -eq $entry.path) { throw 'Proof cannot be the deletion target' }
    $archive = Resolve-ManagedFile $p.path
    $archiveInfo = Get-Item -LiteralPath $archive -Force
    $stamp = "$($archiveInfo.Length):$($archiveInfo.LastWriteTimeUtc.Ticks):$($p.sha256)"
    if ($verifiedArchives[$archive] -ne $stamp) {
        Assert-Hash $archive $p.sha256
        $verifiedArchives[$archive] = $stamp
    }
    $zip = [IO.Compression.ZipFile]::OpenRead($archive)
    try {
        $members = @($zip.Entries | Where-Object FullName -ceq $p.archive_entry)
        if ($members.Count -ne 1) { throw 'Archive entry missing or ambiguous' }
        $stream = $members[0].Open()
        try {
            $sha = [Security.Cryptography.SHA256]::Create()
            try { $actual = [BitConverter]::ToString($sha.ComputeHash($stream)).Replace('-','').ToLowerInvariant() }
            finally { $sha.Dispose() }
        } finally { $stream.Dispose() }
        if ($actual -ne $targetHash) { throw 'Archive member is not byte-identical' }
    } finally { $zip.Dispose() }
}

if ($PlanFile.Count -eq 0) {
    $PlanFile = @(Get-ChildItem -LiteralPath (Join-Path $root 'docs/storage_retention_plans') -File -Filter '*.json' -ErrorAction SilentlyContinue | ForEach-Object FullName)
    $PlanFile += @(Get-ChildItem -LiteralPath (Join-Path $root '.runtime_state/storage_retention') -File -Filter '*.json' -ErrorAction SilentlyContinue | ForEach-Object FullName)
}

# Queue files are explicit reviewed records, never an age-based recursive sweep.
$entries = @()
foreach ($file in $PlanFile) {
    $plan = Get-Content -LiteralPath $file -Raw -Encoding utf8 | ConvertFrom-Json
    if ($plan.schema -ne 1 -or -not $plan.entries) { throw "Invalid plan: $file" }
    $entries += @($plan.entries)
}
$duplicates = @($entries | Group-Object path | Where-Object Count -gt 1)
if ($duplicates.Count) { throw 'Duplicate deletion entries; review plans' }
$targetPaths = @($entries | ForEach-Object { (Resolve-ManagedFile $_.path) })
$trackedPaths = @(& git -C $root -c core.quotepath=false ls-files)
if ($LASTEXITCODE -ne 0) { throw 'Cannot read tracked paths' }
$trackedSet = [Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)
foreach ($p in $trackedPaths) { $null = $trackedSet.Add($p) }
$existingRelative = @($entries | Where-Object { Test-Path -LiteralPath (Resolve-ManagedFile $_.path) } | ForEach-Object { $_.path.Replace('\','/') })
$ignoredSet = [Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)
for ($i = 0; $i -lt $existingRelative.Count; $i += 25) {
    $batch = @($existingRelative[$i..([Math]::Min($i+24,$existingRelative.Count-1))])
    $ignoredPaths = @(& git -C $root -c core.quotepath=false check-ignore -- @batch)
    if ($LASTEXITCODE -gt 1) { throw 'Cannot verify ignore rules' }
    foreach ($p in $ignoredPaths) { $null = $ignoredSet.Add($p) }
}
$results = @()
foreach ($entry in $entries) {
    $relative = $entry.path.Replace('\','/')
    $target = Resolve-ManagedFile $relative
    if (-not (Test-Path -LiteralPath $target)) { continue }
    # Formal root-level outputs, all primary data/cache and Git are never eligible.
    if ($relative -notmatch '^(outputs|quant_param_scan_runs|research_reports|\.codex_backups|backups)/[^/]+/.+') { throw "Protected target: $relative" }
    if (-not (Test-Path -LiteralPath $target -PathType Leaf)) { throw 'Only individual files are eligible' }
    $notBefore = [DateTimeOffset]::Parse($entry.not_before, [Globalization.CultureInfo]::InvariantCulture)
    if ($now -lt $notBefore) { continue }
    $item = Get-Item -LiteralPath $target -Force
    if ($item.LastWriteTimeUtc -gt $now.UtcDateTime.AddDays(-7)) { throw "Recently modified artifact: $relative" }
    if ($trackedSet.Contains($relative)) { throw "Tracked target: $relative" }
    if (-not $ignoredSet.Contains($relative)) { throw "Target is not ignored: $relative" }
    Assert-Hash $target $entry.sha256
    foreach ($proof in @($entry.proofs)) {
        if ($targetPaths -contains (Resolve-ManagedFile $proof.path)) { throw 'A retained proof is also queued for deletion' }
    }
    switch ($entry.kind) {
        'archive-copy' { Assert-ArchiveCopy $entry $entry.sha256.ToLowerInvariant() }
        'regenerable' {
            if ($relative -notmatch '^(outputs/disposable/|quant_param_scan_runs/[^/]+/(daily_outputs|disposable)/|research_reports/[^/]+/disposable/)') { throw 'Not in a disposable research/output path' }
            if (@($entry.proofs).Count -lt 2 -or [string]::IsNullOrWhiteSpace($entry.reconstruction)) { throw 'Reconstruction and two retained proofs are required' }
            foreach ($p in @($entry.proofs)) { Assert-Hash (Resolve-ManagedFile $p.path) $p.sha256 }
        }
        default { throw "Unknown retention kind: $($entry.kind)" }
    }
    if ($Mode -eq 'Apply') {
        # This command is intentionally file-only and uses the verified absolute path.
        Assert-Hash $target $entry.sha256
        Remove-Item -LiteralPath $target -ErrorAction Stop
        if (Test-Path -LiteralPath $target) { throw "Deletion did not complete: $relative" }
    }
    $results += [pscustomobject]@{path=$relative; bytes=$item.Length; kind=$entry.kind; status=if($Mode -eq 'Apply'){'removed'}else{'eligible'}; reason=$entry.reason}
}
[pscustomobject]@{mode=$Mode; checked_plans=$PlanFile.Count; files=$results.Count; logical_bytes=[long](($results | Measure-Object bytes -Sum).Sum); results=$results} | ConvertTo-Json -Depth 6
