$ErrorActionPreference = 'Stop'
$CommandArgs = @($args)
if ($CommandArgs.Count -eq 0) {
    $CommandArgs = @('--help')
}
$projectRoot = Split-Path -Parent $PSScriptRoot
$fleetPath = Join-Path $projectRoot 'config\worker-pool.json'
if (-not (Test-Path -LiteralPath $fleetPath)) {
    throw "未找到从机池配置文件：$fleetPath`n请先复制 config\worker-pool.example.json 为 config\worker-pool.json，并填写你的服务器 SSH 和路径配置。"
}
$dataRoot = Join-Path $projectRoot 'data'
New-Item -ItemType Directory -Force -Path $dataRoot | Out-Null
& (Join-Path $PSScriptRoot 'ccs.ps1') `
    --fleet $fleetPath `
    --db (Join-Path $dataRoot 'orchestrator.db') `
    --audit-db (Join-Path $dataRoot 'ccs-audit.db') `
    --replica-root (Join-Path $dataRoot 'checkpoint-replicas') `
    @CommandArgs
exit $LASTEXITCODE
