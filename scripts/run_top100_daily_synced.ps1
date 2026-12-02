<# Run the receiver's formal refresh-all and check in separate processes.
   -StrategyRoot selects an isolated receiver. -ScopedConfig selects a verified
   same-session preparation. -CheckOnly resumes the independent check.
   AutomationRoot remains an optional backwards-compatible argument.
#>
[CmdletBinding()]
param(
    [string]$AutomationRoot,
    [string]$Python = 'python',
    [string]$StrategyRoot = (Split-Path -Parent $PSScriptRoot),
    [string]$ScopedConfig,
    [switch]$CheckOnly
)
$ErrorActionPreference = 'Stop'
$arguments = @('--root', (Resolve-Path -LiteralPath $StrategyRoot).Path)
if ($ScopedConfig) { $arguments += @('--scoped-config', (Resolve-Path -LiteralPath $ScopedConfig).Path) }
if ($CheckOnly) { $arguments += '--check-only' }
$priorTemp, $priorTmp = $env:TEMP, $env:TMP
try {
    if ([IO.Path]::GetPathRoot($PSScriptRoot) -ieq 'E:\') {
        $temp = $priorTemp
        if (!$temp -or $temp -notmatch '^[Ee]:[\\/]' -or !(Test-Path -LiteralPath $temp -PathType Container)) {
            $temp = 'E:\Codex\Outputs\microcap-top100\tmp'
            $null = New-Item -Path $temp -ItemType Directory -Force
        }
        $temp = [IO.DirectoryInfo]::new((Resolve-Path -LiteralPath $temp).Path)
        for ($part = $temp; $part; $part = $part.Parent) {
            if ($part.Attributes -band [IO.FileAttributes]::ReparsePoint) {
                throw 'Microcap temporary directory must stay on the physical E volume.'
            }
        }
        $env:TEMP = $temp.FullName
        $env:TMP = $temp.FullName
    }
    & $Python -B -X utf8 (Join-Path $PSScriptRoot 'top100_daily_launcher.py') @arguments
    if ($LASTEXITCODE -ne 0) { throw "Local daily delivery gates failed (exit $LASTEXITCODE)." }
} finally {
    $env:TEMP = $priorTemp
    $env:TMP = $priorTmp
}
