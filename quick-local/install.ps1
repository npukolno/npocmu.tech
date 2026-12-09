# quick-local for Windows:   irm https://npocmu.tech/quick-local/install.ps1 | iex
# Installs a `quick-local` command; later just run: quick-local C:\projects\myapp   (updates itself on start)
$urls = if ($env:QUICK_LOCAL_URL) { @($env:QUICK_LOCAL_URL) } else { @(
    "https://npocmu.tech/quick-local/quick_local.py",
    "https://raw.githubusercontent.com/npukolno/npocmu.tech/main/quick-local/quick_local.py") }
$dir = "$env:USERPROFILE\.cache\quick-local"; $bin = "$env:USERPROFILE\.local\bin"
if (-not (Get-Command uv -ErrorAction SilentlyContinue)) { irm https://astral.sh/uv/install.ps1 | iex; $env:Path = "$bin;$env:Path" }
New-Item -ItemType Directory -Force $dir, $bin | Out-Null
$got = $false
foreach ($u in $urls) { try { Invoke-RestMethod $u -OutFile "$dir\quick_local.py" -ErrorAction Stop; $got = $true; break } catch {} }
if (-not $got) { Write-Host "  could not download quick-local; check your internet connection" -ForegroundColor Red; return }
Set-Content "$bin\quick-local.cmd" "@echo off`r`nif `"%~1`"==`"update`" (uv run `"$dir\quick_local.py`" --update & exit /b)`r`nif `"%~1`"==`"`" (uv run `"$dir\quick_local.py`" `"%CD%`") else (uv run `"$dir\quick_local.py`" %*)"
$userPath = [Environment]::GetEnvironmentVariable("Path", "User")
if (($userPath -split ";") -notcontains $bin) { [Environment]::SetEnvironmentVariable("Path", "$bin;$userPath", "User"); $env:Path = "$bin;$env:Path" }
Write-Host "  installed: quick-local   (next time just run: quick-local C:\projects\myapp)"
uv run "$dir\quick_local.py" (Get-Location).Path
