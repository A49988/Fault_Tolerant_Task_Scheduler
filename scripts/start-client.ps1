[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("submit", "status", "result")]
    [string]$Operation,

    [string]$ManagerHost = "127.0.0.1",

    [ValidateRange(1, 65535)]
    [int]$ManagerPort = 50051,

    [Parameter(Mandatory = $true)]
    [ValidateNotNullOrEmpty()]
    [string]$Target,

    [string]$InputFile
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

function ConvertTo-GradleArgument([string]$Value) {
    return '"' + ($Value -replace '\\', '\\' -replace '"', '\"') + '"'
}

switch ($Operation) {
    "submit" {
        if (-not (Test-Path $Target -PathType Leaf)) { throw "Ficheiro Python não encontrado: $Target" }
        $programPath = (Resolve-Path $Target).Path
        if ([IO.Path]::GetExtension($programPath) -ne ".py") { throw "O ficheiro tem de ter extensão .py." }

        $arguments = @("submit", $ManagerHost, "$ManagerPort", $programPath)
        if ($InputFile) {
            if (-not (Test-Path $InputFile -PathType Leaf)) { throw "Ficheiro input não encontrado: $InputFile" }
            $arguments += (Resolve-Path $InputFile).Path
        }
    }
    "status" { $arguments = @("status", $ManagerHost, "$ManagerPort", $Target) }
    "result" { $arguments = @("result", $ManagerHost, "$ManagerPort", $Target) }
}

$gradleArgs = ($arguments | ForEach-Object { ConvertTo-GradleArgument $_ }) -join " "

Push-Location $projectDir
try {
    Write-Host "A executar Client: $Operation (através do Manager ${ManagerHost}:$ManagerPort)"
    & $gradlew ":app:run" "-PmainClass=isel.client.Client" "--args=$gradleArgs"
    if ($LASTEXITCODE -ne 0) {
        throw "O Client terminou com código $LASTEXITCODE."
    }
}
finally {
    Pop-Location
}