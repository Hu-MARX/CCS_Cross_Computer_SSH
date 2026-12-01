$ErrorActionPreference = 'Stop'
$CommandArgs = @($args)
if ($CommandArgs.Count -eq 0) {
    $CommandArgs = @('--help')
}
$projectRoot = Split-Path -Parent $PSScriptRoot
$sourceRoot = Join-Path $projectRoot 'src'
$localPython = Join-Path $projectRoot '.venv\Scripts\python.exe'
$pythonExe = if (Test-Path -LiteralPath $localPython) { $localPython } else { 'python' }
$previousPythonPath = $env:PYTHONPATH
try {
    $env:PYTHONPATH = $sourceRoot
    & $pythonExe -m controller.gateway_cli @CommandArgs
    exit $LASTEXITCODE
}
finally {
    $env:PYTHONPATH = $previousPythonPath
}
