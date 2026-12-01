[CmdletBinding(DefaultParameterSetName = 'Manual')]
param(
    [Parameter(ParameterSetName = 'Manual')][switch]$PreviewOnly,
    [Parameter(ParameterSetName = 'Maintenance', Mandatory = $true)][switch]$AfterMaintenance,
    [Parameter(ParameterSetName = 'Maintenance', Mandatory = $true)][string]$SourceState
)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path -LiteralPath (Split-Path -Parent $PSScriptRoot)).Path

if ($AfterMaintenance) {
    $source = Get-Item -LiteralPath $SourceState
    if (-not $source.PSIsContainer) { throw 'The producer state path must be a directory' }
    $drives = @($root, $source.FullName) |
        ForEach-Object { [IO.Path]::GetPathRoot($_) } |
        Sort-Object -Unique
    $volumes = foreach ($path in $drives) {
        $free = [IO.DriveInfo]::new($path).AvailableFreeSpace
        [pscustomobject]@{path=$path; available_free_bytes=$free; below_10_gib=($free -lt 10GB)}
    }
    [pscustomobject]@{
        status='space_observed'
        observed_utc=[DateTimeOffset]::UtcNow.ToString('o')
        volumes=@($volumes)
    } | ConvertTo-Json -Depth 3 -Compress
    return
}

$state = Join-Path $root '.runtime_state'
$receipt = Join-Path $state 'storage_retention_weekly_last.json'
$before = [IO.DriveInfo]::new([IO.Path]::GetPathRoot($root)).AvailableFreeSpace
$result = [ordered]@{started_utc=[DateTimeOffset]::UtcNow.ToString('o'); before_free_bytes=$before; status='skipped'; reason=''}
$previous = $null
if (Test-Path -LiteralPath $receipt) {
    try { $previous = Get-Content -LiteralPath $receipt -Raw -Encoding utf8 | ConvertFrom-Json } catch { $previous = $null }
}
try {
    # Conservative idle-only maintenance: do not contend with any Python/Git writer.
    if (Get-Process python*,git*,ssh* -ErrorAction SilentlyContinue) {
        $result.reason = 'Python/Git/SSH process exists; retry next week or run manually after verified idle'
    } elseif (Get-ChildItem -LiteralPath (Join-Path $root '.git') -File -Force -Filter '*.lock') {
        $result.reason = 'Git lock present'
    } else {
        $mode = if ($PreviewOnly) {'Plan'} else {'Apply'}
        $out = & (Join-Path $PSScriptRoot 'storage_lifecycle.ps1') -Mode $mode | ConvertFrom-Json
        $result.status = 'ok'
        $result.mode = $mode
        $result.cleanup = $out
        # Inventory only after idle verification. Logical bytes are not NTFS allocated bytes.
        $inventory = @()
        foreach ($name in @('.git','.codex_backups','backups','outputs','quant_param_scan_runs','research_reports','.microcap_index_cache')) {
            $path = Join-Path $root $name
            if (-not (Test-Path -LiteralPath $path -PathType Container)) { continue }
            $scanErrors = @()
            $stats = Get-ChildItem -LiteralPath $path -Recurse -Force -File -ErrorAction SilentlyContinue -ErrorVariable +scanErrors | Measure-Object Length -Sum
            $old = @($previous.inventory | Where-Object name -eq $name | Select-Object -First 1)
            $growth = if ($old.Count -and $old[0].complete -and -not $scanErrors.Count) { [long]$stats.Sum - [long]$old[0].logical_bytes } else { $null }
            $inventory += [pscustomobject]@{name=$name;files=$stats.Count;logical_bytes=[long]$stats.Sum;complete=(-not $scanErrors.Count);growth_bytes=$growth}
        }
        $result.inventory = $inventory
    }
} catch {
    $result.status = 'blocked'
    $result.reason = $_.Exception.Message
} finally {
    $result.finished_utc = [DateTimeOffset]::UtcNow.ToString('o')
    $result.after_free_bytes = [IO.DriveInfo]::new([IO.Path]::GetPathRoot($root)).AvailableFreeSpace
    # Preserve the last complete inventory on a busy/blocked week, so growth can be compared later.
    if (-not $result.Contains('inventory') -and $previous.inventory) { $result.inventory = $previous.inventory }
    $warnings = @()
    if ($result.after_free_bytes -lt 10GB) { $warnings += 'Available space below 10 GiB: review retained artifacts; do not delete formal data.' }
    foreach ($group in @($result.inventory)) {
        if ($group -and $group.growth_bytes -gt 512MB) { $warnings += "$($group.name): grew by more than 512 MiB since last complete inventory" }
    }
    $result.warnings = $warnings
    New-Item -ItemType Directory -Path $state -Force | Out-Null
    $result | ConvertTo-Json -Depth 9 | Set-Content -LiteralPath $receipt -Encoding utf8
    $result | ConvertTo-Json -Depth 9
}
if ($result.status -eq 'blocked') { exit 1 }
