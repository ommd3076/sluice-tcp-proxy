param()
$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot
try {
    if (Test-Path "out") {
        Remove-Item -Recurse -Force "out"
    }
    New-Item -ItemType Directory -Path "out" | Out-Null

    $sources = Get-ChildItem -Path "src" -Recurse -Filter "*.java" | ForEach-Object { $_.FullName }
    if ($sources.Count -eq 0) {
        throw "No Java source files found under src/"
    }

    Write-Host "[compile.ps1] Compiling $($sources.Count) Java files into out/..."
    & javac --release 17 -Xlint:all -Werror -d out $sources
    if ($LASTEXITCODE -ne 0) {
        throw "javac failed with exit code $LASTEXITCODE"
    }
    Write-Host "[compile.ps1] Compilation succeeded."
}
finally {
    Pop-Location
}
