<#
.SYNOPSIS
    Zero-prerequisite Windows installer for agy-bus.
.DESCRIPTION
    Bootstraps uv (and Python 3.11+ via uv), fetches agy-bus, syncs the virtual
    environment, runs offline tests, registers a hidden logon Scheduled Task
    (AgyBusWorker), and copies the Local MCP server path to the clipboard.
.EXAMPLE
    irm https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.ps1 | iex
.EXAMPLE
    .\install.ps1 -Dir C:\tools\agy-bus -AllowSkipPermissions
.EXAMPLE
    .\install.ps1 -Uninstall
#>
[CmdletBinding()]
param(
    [string]$Dir = "",
    [switch]$NoService,
    [switch]$NoSkill,
    [switch]$Uninstall,
    [switch]$AllowSkipPermissions
)

$ErrorActionPreference = "Stop"

$RepoUrl = "https://github.com/backtomyfuture/agy-bus.git"
$ZipUrl = "https://github.com/backtomyfuture/agy-bus/archive/refs/heads/main.zip"
$UvInstallUrl = "https://astral.sh/uv/install.ps1"
$TaskName = "AgyBusWorker"

function Find-Binary {
    param([string[]]$Names, [string[]]$CandidatePaths = @())
    foreach ($name in $Names) {
        $cmd = Get-Command $name -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($cmd -and $cmd.Source) {
            return $cmd.Source
        }
    }
    foreach ($path in $CandidatePaths) {
        if ($path -and (Test-Path -LiteralPath $path -PathType Leaf)) {
            return $path
        }
    }
    return $null
}

function Bootstrap-Uv {
    $candidates = @(
        (Join-Path $env:USERPROFILE ".local\bin\uv.exe"),
        (Join-Path $env:USERPROFILE ".cargo\bin\uv.exe"),
        (Join-Path $env:LOCALAPPDATA "uv\uv.exe")
    )
    $uvBin = Find-Binary -Names @("uv", "uv.exe") -CandidatePaths $candidates
    if ($uvBin) {
        return $uvBin
    }

    Write-Host "==> uv not found; bootstrapping standalone uv (will also provision Python 3.11+)..." -ForegroundColor Cyan
    Invoke-RestMethod -Uri $UvInstallUrl | Invoke-Expression

    $extraPaths = @(
        (Join-Path $env:USERPROFILE ".local\bin"),
        (Join-Path $env:USERPROFILE ".cargo\bin")
    )
    foreach ($p in $extraPaths) {
        if ((Test-Path -LiteralPath $p) -and ($env:PATH -notlike "*$p*")) {
            $env:PATH = "$p;$env:PATH"
        }
    }

    $uvBin = Find-Binary -Names @("uv", "uv.exe") -CandidatePaths $candidates
    if (-not $uvBin) {
        throw "uv installation completed, but uv.exe could not be found in PATH."
    }
    return $uvBin
}

if ($Uninstall) {
    $existing = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($existing) {
        try {
            Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
        } catch {
            # Ignore if not currently running
        }
        Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
        Write-Host "✅ Removed Windows Scheduled Task: $TaskName" -ForegroundColor Green
    } else {
        Write-Host "ℹ️  No Scheduled Task found named: $TaskName" -ForegroundColor Yellow
    }
    exit 0
}

$UvBin = Bootstrap-Uv

$AgyCandidates = @(
    (Join-Path $env:USERPROFILE ".local\bin\agy.exe"),
    (Join-Path $env:LOCALAPPDATA "Programs\antigravity\agy.exe"),
    (Join-Path $env:LOCALAPPDATA "agy\agy.exe")
)
$AgyBin = Find-Binary -Names @("agy", "agy.exe", "agy.cmd") -CandidatePaths $AgyCandidates
if (-not $AgyBin) {
    Write-Warning "agy CLI not found in PATH. Install and sign in to agy before running tasks."
}

$ScriptRoot = $PSScriptRoot
$NeedFetch = $false
if ($Dir) {
    $ProjectDir = [System.IO.Path]::GetFullPath($Dir)
    if (-not $ScriptRoot -or -not (Test-Path (Join-Path $ScriptRoot "pyproject.toml")) -or ($ProjectDir -ne $ScriptRoot)) {
        $NeedFetch = $true
    }
} elseif ($ScriptRoot -and (Test-Path (Join-Path $ScriptRoot "pyproject.toml"))) {
    $ProjectDir = $ScriptRoot
} else {
    $ProjectDir = Join-Path $env:USERPROFILE ".agy-bus"
    $NeedFetch = $true
}

if ($NeedFetch) {
    Write-Host "==> [1/3] Fetching agy-bus source into $ProjectDir..." -ForegroundColor Cyan
    $GitBin = Find-Binary -Names @("git", "git.exe")
    if ((Test-Path (Join-Path $ProjectDir ".git")) -and $GitBin) {
        & $GitBin -C $ProjectDir pull --ff-only
        if ($LASTEXITCODE -ne 0) { throw "git pull failed with exit code $LASTEXITCODE" }
    } elseif ($GitBin -and -not (Test-Path (Join-Path $ProjectDir "pyproject.toml"))) {
        & $GitBin clone --depth 1 $RepoUrl $ProjectDir
        if ($LASTEXITCODE -ne 0) { throw "git clone failed with exit code $LASTEXITCODE" }
    } else {
        $TempDir = Join-Path ([System.IO.Path]::GetTempPath()) ("agy-bus-dl-" + [System.Guid]::NewGuid().ToString("N"))
        $ZipPath = "$TempDir.zip"
        try {
            New-Item -ItemType Directory -Path $TempDir -Force | Out-Null
            Invoke-WebRequest -Uri $ZipUrl -OutFile $ZipPath -UseBasicParsing
            Expand-Archive -Path $ZipPath -DestinationPath $TempDir -Force
            $ExtractedRoot = Get-ChildItem -Path $TempDir -Directory | Select-Object -First 1
            if (-not $ExtractedRoot) {
                throw "Downloaded archive did not contain a root directory."
            }
            New-Item -ItemType Directory -Path $ProjectDir -Force | Out-Null
            Copy-Item -Path (Join-Path $ExtractedRoot.FullName "*") -Destination $ProjectDir -Recurse -Force
        } finally {
            Remove-Item -Path $TempDir -Recurse -Force -ErrorAction SilentlyContinue
            Remove-Item -Path $ZipPath -Force -ErrorAction SilentlyContinue
        }
    }
    $StepSync = "2/3"
    $StepTest = "3/3"
} else {
    $StepSync = "1/2"
    $StepTest = "2/2"
}

Write-Host "==> [$StepSync] Syncing dependencies and virtual environment with uv..." -ForegroundColor Cyan
& $UvBin --directory $ProjectDir sync
if ($LASTEXITCODE -ne 0) { throw "uv sync failed with exit code $LASTEXITCODE" }

Write-Host "==> [$StepTest] Running offline test suite..." -ForegroundColor Cyan
& $UvBin --directory $ProjectDir run --offline pytest -q
if ($LASTEXITCODE -ne 0) { throw "pytest failed with exit code $LASTEXITCODE" }

$BusDir = Join-Path $ProjectDir ".agy_bus"
$LogsDir = Join-Path $BusDir "logs"
$ScriptsDir = Join-Path $ProjectDir "scripts"
New-Item -ItemType Directory -Path $LogsDir -Force | Out-Null
New-Item -ItemType Directory -Path $ScriptsDir -Force | Out-Null

$McpCmd = Join-Path $ProjectDir ".venv\Scripts\agy-bus-mcp.exe"
$WorkerCmd = Join-Path $ProjectDir ".venv\Scripts\agy-bus-worker.exe"
$CliCmd = Join-Path $ProjectDir ".venv\Scripts\agy-bus.exe"
$RunnerScript = Join-Path $ScriptsDir "run-worker.ps1"

$SkipPermValue = if ($AllowSkipPermissions) { "1" } else { "0" }
$AgyBinLine = if ($AgyBin) { "`$env:AGY_BIN = `"$AgyBin`"" } else { "# `$env:AGY_BIN auto-detected by worker" }

$RunnerContent = @"
`$ErrorActionPreference = "Continue"
`$env:AGY_BUS_DIR = "$BusDir"
$AgyBinLine
`$env:AGY_POLL_INTERVAL = "1.5"
`$env:AGY_MAX_WORKERS = "2"
`$env:AGY_TASK_TIMEOUT = "1800"
`$env:AGY_NOTIFY = "1"
`$env:AGY_ALLOW_SKIP_PERMISSIONS = "$SkipPermValue"

`$StdoutLog = "$LogsDir\worker.stdout.log"
`$StderrLog = "$LogsDir\worker.stderr.log"
New-Item -ItemType Directory -Path "$LogsDir" -Force | Out-Null

Start-Process -FilePath "$WorkerCmd" ``
    -WorkingDirectory "$ProjectDir" ``
    -NoNewWindow ``
    -Wait ``
    -RedirectStandardOutput `$StdoutLog ``
    -RedirectStandardError `$StderrLog
"@

Set-Content -Path $RunnerScript -Value $RunnerContent -Encoding UTF8

$ServiceInstalled = $false
if (-not $NoService) {
    $ExistingTask = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($ExistingTask) {
        try {
            Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
        } catch {
            # Ignore if task is not running
        }
    }

    $Action = New-ScheduledTaskAction `
        -Execute "powershell.exe" `
        -Argument "-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File `"$RunnerScript`""
    $Trigger = New-ScheduledTaskTrigger -AtLogOn
    $Settings = New-ScheduledTaskSettingsSet `
        -AllowStartIfOnBatteries `
        -DontStopIfGoingOnBatteries `
        -ExecutionTimeLimit ([TimeSpan]::Zero) `
        -RestartCount 3 `
        -RestartInterval (New-TimeSpan -Minutes 1)

    Register-ScheduledTask `
        -TaskName $TaskName `
        -Action $Action `
        -Trigger $Trigger `
        -Settings $Settings `
        -Description "agy-bus background worker for agy CLI" `
        -Force | Out-Null

    Start-ScheduledTask -TaskName $TaskName
    $ServiceInstalled = $true
}

# Sync orchestrator Skill into %USERPROFILE%\.gemini\skills\agy-bus-orchestrator by default
$SkillSrc = Join-Path $ProjectDir "skills\agy-bus-orchestrator\SKILL.md"
$SkillDst = Join-Path $env:USERPROFILE ".gemini\skills\agy-bus-orchestrator\SKILL.md"
$SkillNote = "skipped"
if ((-not $NoSkill) -and (Test-Path -LiteralPath $SkillSrc -PathType Leaf)) {
    New-Item -ItemType Directory -Path (Split-Path -Parent $SkillDst) -Force | Out-Null
    Copy-Item -Path $SkillSrc -Destination $SkillDst -Force
    $SkillNote = "synced ($SkillDst)"
}

# Ensure .venv\Scripts is on the user's PATH for direct `agy-bus` invocation
$VenvScripts = Join-Path $ProjectDir ".venv\Scripts"
try {
    $UserPath = [Environment]::GetEnvironmentVariable("Path", "User")
    if (-not $UserPath) { $UserPath = "" }
    if ($UserPath -notlike "*$VenvScripts*") {
        $NewPath = if ($UserPath) { "$VenvScripts;$UserPath" } else { $VenvScripts }
        [Environment]::SetEnvironmentVariable("Path", $NewPath, "User")
    }
} catch {
    # Non-fatal if registry PATH cannot be modified
}

$CopiedNote = ""
try {
    Set-Clipboard -Value $McpCmd
    $CopiedNote = " (copied to clipboard)"
} catch {
    $CopiedNote = ""
}

Write-Host ""
if ($ServiceInstalled) {
    Write-Host "✅ agy-bus installed and Scheduled Task '$TaskName' is running! (dir: $ProjectDir)" -ForegroundColor Green
} else {
    Write-Host "✅ agy-bus installed (background Scheduled Task skipped; dir: $ProjectDir)" -ForegroundColor Green
}
Write-Host "   Orchestrator Skill: $SkillNote"

Write-Host @"

Next Step — Add Local MCP in Gemini Desktop (Task Mode -> Connected Apps -> Local MCP):
  - Name:                   agy-bus
  - Description:            Local async task bus for agy CLI
  - Command:                $McpCmd$CopiedNote
  - Allow full file access: Checked (or add $ProjectDir to Connected Folders)

Diagnostics & Management (open a new terminal to use `agy-bus` directly):
  - Health check:           agy-bus doctor   (or & "$CliCmd" doctor)
  - Queue status:           agy-bus status
  - View logs:              agy-bus logs [task_id]
  - Restart / Update:       agy-bus restart  |  agy-bus update
  - Prune old logs:         agy-bus clean
  - Uninstall service:      powershell -ExecutionPolicy Bypass -File "$ProjectDir\install.ps1" -Uninstall
"@
