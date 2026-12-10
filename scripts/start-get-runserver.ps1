[CmdletBinding()]
param(
    [string]$ManagerHost = "127.0.0.1",
    [ValidateRange(1, 65535)]
    [int]$ManagerPort = 50051
)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent $PSScriptRoot
$projectDir = $repoRoot
if ([Environment]::OSVersion.Platform -eq "Win32NT") {
    $gradlew = Join-Path $projectDir "gradlew.bat"
} else {
    $gradlew = Join-Path $projectDir "gradlew"
}

if (-not (Test-Path $gradlew -PathType Leaf)) {
    throw "Não foi encontrado o Gradle Wrapper: $gradlew"
}

# Assumindo que a tua classe Java usa "get-server" (ou semelhante) para pedir o Run Server
$gradleArgs = '"get-server" "' + $ManagerHost + '" "' + $ManagerPort + '"'

Push-Location $projectDir
try {
    Write-Host "A pedir Run Server ao Manager (${ManagerHost}:$ManagerPort)..."
    & $gradlew ":app:run" "-PmainClass=isel.client.Client" "--args=$gradleArgs"
    if ($LASTEXITCODE -ne 0) {
        throw "O pedido falhou com código $LASTEXITCODE."
    }
}
finally {
    Pop-Location
}