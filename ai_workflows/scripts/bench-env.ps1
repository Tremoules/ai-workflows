<#
.SYNOPSIS
Prepare a quiet Windows host for benchmark runs, check it, and restore it afterwards.

.DESCRIPTION
Allowlist approach: keep Windows itself, security software, drivers, Ollama, and
the terminal this script runs in; stop every other third-party app and service.

  .\scripts\bench-env.ps1                  # dry run: show what Prepare would do
  .\scripts\bench-env.ps1 -Apply           # do it (run from an elevated terminal)
  .\scripts\bench-env.ps1 -Mode Check      # report remaining load and warnings only
  .\scripts\bench-env.ps1 -Mode Restore    # restart stopped services and startup apps

Kept automatically:
  - anything whose executable lives under C:\Windows (system, SystemApps, DriverStore
    drivers such as NVIDIA display and Realtek audio)
  - security software (Defender, Malwarebytes, and other antivirus/firewall vendors);
    the script never changes security settings
  - Ollama, Python, Go, the benchmark binary, terminals, and this script's own
    process ancestry
  - names passed with -Keep (default: Tailscale, for checking progress remotely)

Apps are asked to close, then force-closed after a grace period: save your work
first. Stopped services and closed apps are recorded under output/bench-env/ so
Restore can restart them; a reboot also brings everything back.

The script also sets OLLAMA_NUM_PARALLEL and OLLAMA_MAX_LOADED_MODELS for your
user (plus OLLAMA_KV_CACHE_TYPE and OLLAMA_FLASH_ATTENTION when -OllamaKvCacheType
is given, and clears them otherwise), restarts Ollama so they apply, and warns (without changing anything) about
sleep settings, Automatic Maintenance (which runs the scheduled Defender scan),
Windows Update, pending reboots, and
anything still using the GPU.
#>
[CmdletBinding()]
param(
    [ValidateSet("Prepare", "Check", "Restore")]
    [string]$Mode = "Prepare",
    [switch]$Apply,
    [int]$OllamaParallel = 4,
    [int]$OllamaMaxLoadedModels = 1,
    # KV-cache type for the server ("" keeps Ollama's default f16). Quantized types
    # need flash attention, which the script then enables. Used by the c=8 capacity
    # experiment (runbook phase 7); leave empty for the main campaign.
    [ValidateSet("", "f16", "q8_0", "q4_0")]
    [string]$OllamaKvCacheType = "",
    [string[]]$Keep = @("tailscale", "tailscaled", "tailscale-ipn", "Tailscale"),
    [int]$GraceSeconds = 5,
    [int]$RunHours = 12
)

$ErrorActionPreference = "Stop"
$Project = Split-Path -Parent $PSScriptRoot
$StateDir = Join-Path $Project "output\bench-env"
$WindowsDir = $env:SystemRoot.TrimEnd("\") + "\"

$KeepNames = @(
    "ollama", "ollama app", "python", "pythonw", "py", "go", "ai-workflows",
    "WindowsTerminal", "OpenConsole", "pwsh", "powershell", "cmd", "conhost", "wt"
) + $Keep
$SecurityPattern = "Defender|Malwarebytes|MBAM|mbam|antivirus|antimalware|SecurityHealth|Firewall|ESET|Kaspersky|" +
                   "Bitdefender|Norton|Avast|AVG|Sophos|McAfee|Trend ?Micro|Webroot|CrowdStrike|SentinelOne|Avira"

function Write-Section($title) { Write-Host ""; Write-Host "== $title ==" -ForegroundColor Cyan }

function Test-Admin {
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    return (New-Object Security.Principal.WindowsPrincipal $identity).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
}

function Test-Security($text) { return ($text -and ($text -match $SecurityPattern)) }

function Test-KeepName($name) {
    foreach ($item in $KeepNames) { if ($name -ieq $item) { return $true } }
    return $false
}

function Get-Ancestors {
    $ids = @{}
    $all = @{}
    Get-CimInstance Win32_Process | ForEach-Object { $all[[int]$_.ProcessId] = [int]$_.ParentProcessId }
    $current = $PID
    while ($current -and -not $ids.ContainsKey($current)) {
        $ids[$current] = $true
        $current = $all[$current]
    }
    return $ids
}

function Get-ServicePlan {
    $plan = @()
    foreach ($service in Get-CimInstance Win32_Service -Filter "State='Running'") {
        $path = [string]$service.PathName
        $exe = ($path -replace '^"([^"]+)".*$', '$1') -replace '^(\S+\.exe).*$', '$1'
        $reason = $null
        if (-not $path -or $exe.StartsWith($WindowsDir, [StringComparison]::OrdinalIgnoreCase)) { $reason = "windows" }
        elseif (Test-Security "$($service.Name) $($service.DisplayName) $path") { $reason = "security" }
        elseif ((Test-KeepName $service.Name) -or (Test-KeepName ([IO.Path]::GetFileNameWithoutExtension($exe)))) { $reason = "kept" }
        elseif ($service.Name -match '^ollama') { $reason = "kept" }
        $plan += [pscustomobject]@{ Name = $service.Name; DisplayName = $service.DisplayName; Path = $exe; Keep = $reason }
    }
    return $plan
}

function Get-ProcessPlan {
    $session = (Get-Process -Id $PID).SessionId
    $ancestors = Get-Ancestors
    $plan = @()
    foreach ($process in Get-Process) {
        if ($process.SessionId -ne $session -or $process.Id -eq 0) { continue }
        $path = $null
        try { $path = $process.Path } catch { }
        $company = $null
        try { $company = $process.Company } catch { }
        $reason = $null
        if (-not $path) { $reason = "protected" }
        elseif ($path.StartsWith($WindowsDir, [StringComparison]::OrdinalIgnoreCase)) { $reason = "windows" }
        elseif ($ancestors.ContainsKey($process.Id)) { $reason = "this terminal" }
        elseif (Test-KeepName $process.ProcessName) { $reason = "kept" }
        elseif (Test-Security "$($process.ProcessName) $path $company") { $reason = "security" }
        $plan += [pscustomobject]@{ Id = $process.Id; Name = $process.ProcessName; Path = $path; Keep = $reason;
                                    MemMB = [math]::Round($process.WorkingSet64 / 1MB) }
    }
    return $plan
}

function Stop-Apps($targets) {
    $closed = @()
    foreach ($group in $targets | Group-Object Name) {
        foreach ($item in $group.Group) {
            try { $p = Get-Process -Id $item.Id -ErrorAction Stop; [void]$p.CloseMainWindow() } catch { }
        }
    }
    Start-Sleep -Seconds $GraceSeconds
    foreach ($item in $targets) {
        try {
            $p = Get-Process -Id $item.Id -ErrorAction Stop
            Stop-Process -Id $p.Id -Force -ErrorAction Stop
        } catch { }
        $closed += $item
    }
    return $closed
}

function Get-OllamaExe {
    $running = (Get-Process "ollama" -ErrorAction SilentlyContinue | Where-Object { $_.Path } | Select-Object -First 1).Path
    if ($running) { return $running }
    $command = Get-Command ollama -ErrorAction SilentlyContinue
    if ($command) { return $command.Source }
    $default = Join-Path $env:LOCALAPPDATA "Programs\Ollama\ollama.exe"
    if (Test-Path $default) { return $default }
    return $null
}

function Restart-Ollama {
    [Environment]::SetEnvironmentVariable("OLLAMA_NUM_PARALLEL", "$OllamaParallel", "User")
    [Environment]::SetEnvironmentVariable("OLLAMA_MAX_LOADED_MODELS", "$OllamaMaxLoadedModels", "User")
    $env:OLLAMA_NUM_PARALLEL = "$OllamaParallel"
    $env:OLLAMA_MAX_LOADED_MODELS = "$OllamaMaxLoadedModels"
    # Every Apply sets the cache settings explicitly, so a later run without
    # -OllamaKvCacheType returns to the calibrated default instead of inheriting them.
    $kv = if ($OllamaKvCacheType -and $OllamaKvCacheType -ne "f16") { $OllamaKvCacheType } else { $null }
    $flash = if ($kv) { "1" } else { $null }
    [Environment]::SetEnvironmentVariable("OLLAMA_KV_CACHE_TYPE", $kv, "User")
    [Environment]::SetEnvironmentVariable("OLLAMA_FLASH_ATTENTION", $flash, "User")
    [Environment]::SetEnvironmentVariable("OLLAMA_KV_CACHE_TYPE", $kv, "Process")
    [Environment]::SetEnvironmentVariable("OLLAMA_FLASH_ATTENTION", $flash, "Process")
    # Run only the server, hidden: the desktop app opens a window and checks for updates
    # hourly, and a mid-campaign update would change the backend version.
    $server = Get-OllamaExe
    if (-not $server) { Write-Warning "ollama.exe not found; start Ollama yourself."; return }
    Get-Process "ollama app", "ollama" -ErrorAction SilentlyContinue | Stop-Process -Force
    Start-Sleep -Seconds 2
    New-Item -ItemType Directory -Force -Path $StateDir | Out-Null
    $log = Join-Path $StateDir "ollama-serve.log"
    Start-Process -FilePath "cmd.exe" -ArgumentList "/c", "`"`"$server`" serve >> `"$log`" 2>&1`"" -WindowStyle Hidden
    Write-Host "Started the Ollama server without its app window (log: $log)."
    foreach ($i in 1..30) {
        Start-Sleep -Seconds 1
        try {
            $version = Invoke-RestMethod -Uri "http://127.0.0.1:11434/api/version" -TimeoutSec 2
            $cache = if ($kv) { "OLLAMA_KV_CACHE_TYPE=$kv, OLLAMA_FLASH_ATTENTION=1" } else { "default KV cache (f16)" }
            Write-Host "Ollama $($version.version) is up with OLLAMA_NUM_PARALLEL=$OllamaParallel, OLLAMA_MAX_LOADED_MODELS=$OllamaMaxLoadedModels, $cache"
            return
        } catch { }
    }
    Write-Warning "Ollama did not answer on http://127.0.0.1:11434 within 30 s."
}

function Show-Checks {
    Write-Section "Checks (nothing here is changed by the script)"
    $warnings = 0
    $sleep = (powercfg /query SCHEME_CURRENT SUB_SLEEP STANDBYIDLE | Select-String "Current AC") -replace '.*:\s*', ''
    $hibernate = (powercfg /query SCHEME_CURRENT SUB_SLEEP HIBERNATEIDLE | Select-String "Current AC") -replace '.*:\s*', ''
    $scheme = (powercfg /getactivescheme) -replace '^.*\((.*)\).*$', '$1'
    Write-Host "Power plan: $scheme (keep the same plan for pilot and campaign)"
    if ([Convert]::ToInt32($sleep, 16) -ne 0 -or [Convert]::ToInt32($hibernate, 16) -ne 0) {
        Write-Warning "Sleep or hibernate is enabled on AC power; set both to Never for the run."; $warnings++
    } else { Write-Host "Sleep/hibernate on AC: never" }
    # Defender's scheduled scan, disk optimization and cleanup run inside Windows Automatic
    # Maintenance: daily at the maintenance time, and also whenever the PC looks idle.
    $maintenance = Get-ItemProperty "HKLM:\SOFTWARE\Microsoft\Windows NT\CurrentVersion\Schedule\Maintenance" -ErrorAction SilentlyContinue
    $boundary = [timespan]::FromHours(2)
    if ($maintenance -and $maintenance."Activation Boundary") {
        try { $boundary = ([datetime]$maintenance."Activation Boundary").TimeOfDay } catch { }
    }
    $maintenanceAt = [datetime]::Today.Add($boundary)
    if ($maintenanceAt -lt (Get-Date)) { $maintenanceAt = $maintenanceAt.AddDays(1) }
    $wake = if ($maintenance -and $null -ne $maintenance.WakeUp) { [int]$maintenance.WakeUp -eq 1 } else { $null }
    $disabled = $maintenance -and $null -ne $maintenance.MaintenanceDisabled -and [int]$maintenance.MaintenanceDisabled -eq 1
    if ($disabled) {
        Write-Host "Automatic Maintenance: disabled (MaintenanceDisabled=1). Re-enable it and run a Defender quick scan when the benchmarks are done."
    } elseif ($maintenanceAt -lt (Get-Date).AddHours($RunHours)) {
        Write-Warning (("Automatic Maintenance (which runs the Defender scheduled scan) is set for {0}, inside the next {1} h. " +
                        "Change it in Control Panel > Security and Maintenance > Maintenance > Change maintenance settings.") -f
                       $maintenanceAt.ToString('ddd HH:mm'), $RunHours)
        $warnings++
    } else { Write-Host "Automatic Maintenance daily time: $($maintenanceAt.ToString('HH:mm'))" }
    if (-not $disabled -and $wake -eq $true) {
        Write-Warning "Scheduled maintenance may wake the computer; untick that option in the same Maintenance settings."; $warnings++
    }
    $scan = Get-ScheduledTask -TaskPath "\Microsoft\Windows\Windows Defender\" -TaskName "Windows Defender Scheduled Scan" -ErrorAction SilentlyContinue
    if ($scan -and $disabled) {
        Write-Host "Defender scheduled scan last ran $(($scan | Get-ScheduledTaskInfo).LastRunTime); it will not run while maintenance is disabled. Real-time protection stays on."
    } elseif ($scan) {
        Write-Host "Defender scheduled scan last ran $(($scan | Get-ScheduledTaskInfo).LastRunTime). It can also start when Windows considers the PC idle, even mid-run; stop it from the Maintenance panel if you see it, and keep real-time protection on."
    }
    $pause = Get-ItemProperty "HKLM:\SOFTWARE\Microsoft\WindowsUpdate\UX\Settings" -Name PauseUpdatesExpiryTime -ErrorAction SilentlyContinue
    if ($pause -and [datetime]$pause.PauseUpdatesExpiryTime -gt (Get-Date).AddHours($RunHours)) {
        Write-Host "Windows Update paused until $($pause.PauseUpdatesExpiryTime)"
    } else { Write-Warning "Windows Update is not paused; pause it in Settings so it cannot reboot the machine mid-run."; $warnings++ }
    $pending = (Test-Path "HKLM:\SOFTWARE\Microsoft\Windows\CurrentVersion\Component Based Servicing\RebootPending") -or
               (Test-Path "HKLM:\SOFTWARE\Microsoft\Windows\CurrentVersion\WindowsUpdate\Auto Update\RebootRequired")
    if ($pending) { Write-Warning "A reboot is pending; reboot before starting."; $warnings++ }
    $uptime = (Get-Date) - (Get-CimInstance Win32_OperatingSystem).LastBootUpTime
    Write-Host ("Uptime: {0:%d}d {0:hh}h {0:mm}m (a fresh reboot before the run is best)" -f $uptime)
    $userEnv = { param($name) $value = [Environment]::GetEnvironmentVariable($name, 'User'); if ($value) { $value } else { '(unset)' } }
    Write-Host ("Ollama settings: OLLAMA_NUM_PARALLEL={0}  OLLAMA_MAX_LOADED_MODELS={1}  OLLAMA_KV_CACHE_TYPE={2}  OLLAMA_FLASH_ATTENTION={3}" -f
                (& $userEnv 'OLLAMA_NUM_PARALLEL'), (& $userEnv 'OLLAMA_MAX_LOADED_MODELS'), (& $userEnv 'OLLAMA_KV_CACHE_TYPE'), (& $userEnv 'OLLAMA_FLASH_ATTENTION'))
    if (Get-Command nvidia-smi -ErrorAction SilentlyContinue) {
        $gpu = nvidia-smi --query-gpu=memory.used,memory.total,utilization.gpu,temperature.gpu --format=csv,noheader
        Write-Host "GPU memory used/total, utilization, temperature: $gpu"
        $apps = @()
        foreach ($line in nvidia-smi --query-compute-apps=pid,process_name --format=csv,noheader 2>$null) {
            if (-not $line) { continue }
            $gpuPid, $name = $line -split ',\s*', 2
            if ($name -match '\\Windows\\' -or $name -match 'ollama') { continue }
            # Web views hosted by Windows itself (Search, Start, Widgets) restart on their own and sit idle.
            if ($name -match 'msedgewebview2') {
                $owner = Get-CimInstance Win32_Process -Filter "ProcessId=$([int]$gpuPid)" -ErrorAction SilentlyContinue
                while ($owner -and $owner.Name -eq 'msedgewebview2.exe') {
                    $owner = Get-CimInstance Win32_Process -Filter "ProcessId=$($owner.ParentProcessId)" -ErrorAction SilentlyContinue
                }
                if ($owner -and $owner.ExecutablePath -and $owner.ExecutablePath.StartsWith($WindowsDir, [StringComparison]::OrdinalIgnoreCase)) { continue }
            }
            $apps += $name
        }
        if ($apps) { Write-Warning "Other processes still use the GPU: $(($apps | ForEach-Object { Split-Path $_ -Leaf }) -join ', ')"; $warnings++ }
    }
    $load = (Get-CimInstance Win32_Processor | Measure-Object LoadPercentage -Average).Average
    Write-Host "CPU load now: $load%"
    Write-Host ""
    if ($warnings) { Write-Host "$warnings warning(s) to handle before starting." -ForegroundColor Yellow }
    else { Write-Host "Environment looks ready." -ForegroundColor Green }
}

function Invoke-Prepare {
    $admin = Test-Admin
    $services = Get-ServicePlan
    $processes = Get-ProcessPlan
    $stopServices = @($services | Where-Object { -not $_.Keep })
    $closeApps = @($processes | Where-Object { -not $_.Keep -and $_.Name -notmatch '^ollama' })

    Write-Section "Third-party services to stop ($($stopServices.Count))"
    $stopServices | Sort-Object Name | Format-Table Name, DisplayName -AutoSize | Out-String -Width 160 | Write-Host
    Write-Section "Apps to close ($(@($closeApps | Select-Object -Unique Name).Count) apps, $($closeApps.Count) processes)"
    $closeApps | Group-Object Name | ForEach-Object {
        [pscustomobject]@{ App = $_.Name; Processes = $_.Count; MemMB = ($_.Group | Measure-Object MemMB -Sum).Sum }
    } | Sort-Object MemMB -Descending | Format-Table -AutoSize | Out-String -Width 160 | Write-Host
    Write-Section "Kept"
    $kept = @($services | Where-Object { $_.Keep -in "security", "kept" }) + @($processes | Where-Object { $_.Keep -in "security", "kept", "this terminal" })
    Write-Host (($kept | ForEach-Object { "$($_.Name) [$($_.Keep)]" } | Sort-Object -Unique) -join ", ")
    Write-Host "Plus everything under $WindowsDir (Windows, drivers)."

    if (-not $Apply) {
        Write-Host ""
        Write-Host "Dry run: nothing was changed. Save your work, then rerun with -Apply from an elevated terminal." -ForegroundColor Yellow
        Show-Checks
        return
    }
    if (-not $admin) { Write-Warning "Not elevated: services will be left running. Rerun from an administrator terminal to stop them." }

    $startup = @(Get-CimInstance Win32_StartupCommand | Select-Object Name, Command)
    $state = [ordered]@{ created = (Get-Date).ToString("o"); services = @(); apps = @() }
    Write-Section "Closing apps"
    foreach ($app in Stop-Apps $closeApps) {
        $command = ($startup | Where-Object { $app.Path -and $_.Command -like "*$([IO.Path]::GetFileName($app.Path))*" } | Select-Object -First 1).Command
        $state.apps += [ordered]@{ name = $app.Name; path = $app.Path; startup = $command }
    }
    Write-Host "Closed $($closeApps.Count) processes."
    if ($admin) {
        Write-Section "Stopping services"
        foreach ($service in $stopServices) {
            try {
                Stop-Service -Name $service.Name -Force -ErrorAction Stop
                $state.services += $service.Name
                Write-Host "stopped $($service.Name)"
            } catch { Write-Warning "could not stop $($service.Name): $($_.Exception.Message)" }
        }
    }
    New-Item -ItemType Directory -Force -Path $StateDir | Out-Null
    $statePath = Join-Path $StateDir ("state-" + (Get-Date -Format "yyyyMMdd-HHmmss") + ".json")
    $state | ConvertTo-Json -Depth 4 | Set-Content -Path $statePath -Encoding UTF8
    Write-Host "Recorded in $statePath (used by -Mode Restore)."
    Write-Section "Ollama"
    Restart-Ollama
    Show-Checks
}

function Invoke-Restore {
    $latest = Get-ChildItem -Path $StateDir -Filter "state-*.json" -ErrorAction SilentlyContinue | Sort-Object Name | Select-Object -Last 1
    if (-not $latest) { Write-Host "No recorded state in $StateDir; a reboot restores everything."; return }
    $state = Get-Content $latest.FullName -Raw | ConvertFrom-Json
    Write-Section "Restoring from $($latest.Name)"
    if ($state.services.Count -and -not (Test-Admin)) { Write-Warning "Not elevated: services cannot be restarted. Rerun as administrator." }
    elseif (-not $Apply) {
        Write-Host "Would start services: $($state.services -join ', ')"
    } else {
        foreach ($name in $state.services) {
            try { Start-Service -Name $name -ErrorAction Stop; Write-Host "started $name" }
            catch { Write-Warning "could not start ${name}: $($_.Exception.Message)" }
        }
    }
    $commands = @($state.apps | Where-Object { $_.startup } | ForEach-Object { $_.startup } | Sort-Object -Unique)
    $manual = @($state.apps | Where-Object { -not $_.startup } | ForEach-Object { $_.name } | Sort-Object -Unique)
    if (-not $Apply) {
        Write-Host "Would relaunch startup apps:`n  $($commands -join "`n  ")"
        Write-Host "Dry run: rerun with -Mode Restore -Apply." -ForegroundColor Yellow
    } else {
        foreach ($command in $commands) {
            try { Start-Process -FilePath "cmd.exe" -ArgumentList "/c", "start", '""', $command -WindowStyle Hidden; Write-Host "launched $command" }
            catch { Write-Warning "could not launch ${command}" }
        }
    }
    if ($manual) { Write-Host "Not relaunched (open them yourself if needed, or reboot): $($manual -join ', ')" }
    # Prepare left a hidden `ollama serve`; hand Ollama back to its desktop app.
    $server = Get-OllamaExe
    $app = if ($server) { Join-Path (Split-Path $server) "ollama app.exe" } else { $null }
    if ($app -and (Test-Path $app) -and -not (Get-Process "ollama app" -ErrorAction SilentlyContinue)) {
        if (-not $Apply) { Write-Host "Would replace the hidden Ollama server with the Ollama app." }
        else {
            Get-Process "ollama" -ErrorAction SilentlyContinue | Stop-Process -Force
            Start-Sleep -Seconds 2
            Start-Process -FilePath $app
            Write-Host "Restarted the Ollama app."
        }
    }
}

switch ($Mode) {
    "Prepare" { Invoke-Prepare }
    "Check" { Show-Checks }
    "Restore" { Invoke-Restore }
}
