[CmdletBinding()]
param([Parameter(Mandatory)][string]$SnapshotName)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path -LiteralPath (Split-Path -Parent $PSScriptRoot)).Path
$backupRoot = (Resolve-Path -LiteralPath (Join-Path $root '.codex_backups')).Path
if ($SnapshotName -notmatch '^[A-Za-z0-9_-]+$') { throw 'Specify exactly one backup directory name' }
$source = Get-Item -LiteralPath (Join-Path $backupRoot $SnapshotName) -Force
if (-not $source.PSIsContainer -or $source.Parent.FullName -ne $backupRoot -or ($source.Attributes -band [IO.FileAttributes]::ReparsePoint)) { throw 'Invalid backup directory' }
$all = @(Get-ChildItem -LiteralPath $source.FullName -Recurse -Force -ErrorAction Stop)
if (@($all | Where-Object { $_.Attributes -band [IO.FileAttributes]::ReparsePoint }).Count) { throw 'Backup contains reparse points' }
$files = @($all | Where-Object { -not $_.PSIsContainer })
if (-not $files.Count -or @($files | Where-Object LastWriteTimeUtc -gt ([DateTime]::UtcNow.AddDays(-60))).Count) { throw 'Backup is empty or less than 60 days old' }
$relative = ".codex_backups/$SnapshotName"
if (@(& git -C $root ls-files -- $relative).Count -or $LASTEXITCODE -ne 0) { throw 'Backup contains tracked files' }
$bytes = ($files | Measure-Object Length -Sum).Sum
$archiveRel = ".codex_backups/$SnapshotName.verified.zip"
$archive = Join-Path $root $archiveRel
if (Test-Path -LiteralPath $archive) { throw 'Archive already exists; do not overwrite' }
if ([IO.DriveInfo]::new([IO.Path]::GetPathRoot($root)).AvailableFreeSpace -lt ($bytes + 100MB)) { throw 'Insufficient safe archive creation space' }
Add-Type -AssemblyName System.IO.Compression.FileSystem
[IO.Compression.ZipFile]::CreateFromDirectory($source.FullName, $archive, [IO.Compression.CompressionLevel]::Optimal, $false)
$archiveHash = (Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash.ToLowerInvariant()
$zip = [IO.Compression.ZipFile]::OpenRead($archive)
$entries = @()
try {
    $members = @{}
    foreach ($member in $zip.Entries) {
        if ($member.FullName.EndsWith('/')) { continue }
        $key = $member.FullName.Replace('\','/')
        if ($members.ContainsKey($key)) { throw 'Duplicate archive member' }
        $members[$key] = $member
    }
    if ($members.Count -ne $files.Count) { throw 'Archive file count mismatch' }
    foreach ($file in $files) {
        $name = $file.FullName.Substring($source.FullName.Length + 1).Replace('\','/')
        $hash = (Get-FileHash -LiteralPath $file.FullName -Algorithm SHA256).Hash.ToLowerInvariant()
        if (-not $members.ContainsKey($name)) { throw "Missing archive entry: $name" }
        $stream = $members[$name].Open()
        try {
            $sha = [Security.Cryptography.SHA256]::Create()
            try { $actual = [BitConverter]::ToString($sha.ComputeHash($stream)).Replace('-','').ToLowerInvariant() }
            finally { $sha.Dispose() }
        } finally { $stream.Dispose() }
        if ($hash -ne $actual) { throw "Archive byte verification failed: $name" }
        $entries += [pscustomobject]@{kind='archive-copy';path="$relative/$name";sha256=$hash;not_before=[DateTimeOffset]::UtcNow.ToString('o');reason='Verified cold backup archive';proofs=@([pscustomobject]@{path=$archiveRel;sha256=$archiveHash;archive_entry=$members[$name].FullName})}
    }
} finally { $zip.Dispose() }
$size = (Get-Item -LiteralPath $archive).Length
if ($size -ge $bytes) { throw 'Verified archive is not smaller; leave original intact and review both copies' }
$queue = Join-Path $root '.runtime_state/storage_retention'
New-Item -ItemType Directory -Path $queue -Force | Out-Null
$planFile = Join-Path $queue "$SnapshotName.json"
if (Test-Path -LiteralPath $planFile) { throw 'Existing plan; do not overwrite' }
[pscustomobject]@{schema=1;entries=$entries} | ConvertTo-Json -Depth 7 | Set-Content -LiteralPath $planFile -Encoding utf8
[pscustomobject]@{snapshot=$relative;archive=$archiveRel;sha256=$archiveHash;files=$entries.Count;original_bytes=$bytes;archive_bytes=$size;potential_logical_savings=$bytes-$size;plan=$planFile} | ConvertTo-Json
