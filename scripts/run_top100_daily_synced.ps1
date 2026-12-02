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
& $Python -B -X utf8 (Join-Path $PSScriptRoot 'top100_daily_launcher.py') @arguments
if ($LASTEXITCODE -ne 0) { throw "Local daily delivery gates failed (exit $LASTEXITCODE)." }
