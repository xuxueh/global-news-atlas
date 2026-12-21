$ErrorActionPreference = 'Stop'
$project = $PSScriptRoot
$logDir = Join-Path $project 'data\logs'
$startupLog = Join-Path $logDir 'desktop-launcher.log'
$serverOut = Join-Path $logDir 'server-stdout.log'
$serverErr = Join-Path $logDir 'server-stderr.log'
$baseUrl = 'http://127.0.0.1:8000'

function Write-LaunchLog([string]$message) {
    Add-Content -LiteralPath $startupLog -Value ("[{0}] {1}" -f (Get-Date -Format 'yyyy-MM-dd HH:mm:ss'), $message) -Encoding UTF8
}

function Test-AtlasReady {
    try {
        $page = Invoke-WebRequest -Uri $baseUrl -TimeoutSec 3 -UseBasicParsing
        if ($page.StatusCode -ne 200 -or $page.Content -notlike '*refreshBtn*') { return $false }
        $api = Invoke-WebRequest -Uri "$baseUrl/api/sources" -TimeoutSec 5 -UseBasicParsing
        if ($api.StatusCode -ne 200) { return $false }
        $payload = $api.Content | ConvertFrom-Json
        return ($null -ne $payload.sources)
    } catch {
        return $false
    }
}

try {
    if (-not (Test-Path -LiteralPath (Join-Path $project 'server.py'))) {
        throw "找不到服务文件：$(Join-Path $project 'server.py')"
    }
    New-Item -ItemType Directory -Path $logDir -Force | Out-Null

    if (-not $env:DEEPSEEK_API_KEY) {
        $userApiKey = [Environment]::GetEnvironmentVariable('DEEPSEEK_API_KEY', 'User')
        if ($userApiKey) { $env:DEEPSEEK_API_KEY = $userApiKey }
    }

    if (Test-AtlasReady) {
        Write-LaunchLog '检测到服务已就绪，跳过重复启动。'
    } else {
        $pythonCommand = Get-Command python.exe -ErrorAction SilentlyContinue
        if ($pythonCommand) {
            $pythonExe = $pythonCommand.Source
        } elseif (Test-Path -LiteralPath 'D:\anaconda\python.exe') {
            $pythonExe = 'D:\anaconda\python.exe'
        } else {
            throw '找不到 Python。请安装 Python，或确认 D:\anaconda\python.exe 存在。'
        }

        Write-LaunchLog ("启动服务，项目目录：{0}；解释器：{1}" -f $project, $pythonExe)
        $serverProcess = Start-Process -FilePath $pythonExe -ArgumentList @('server.py') -WorkingDirectory $project -WindowStyle Hidden -RedirectStandardOutput $serverOut -RedirectStandardError $serverErr -PassThru

        $ready = $false
        for ($i = 0; $i -lt 60; $i++) {
            Start-Sleep -Seconds 1
            if (Test-AtlasReady) { $ready = $true; break }
            if ($serverProcess.HasExited) { break }
        }
        if (-not $ready) {
            $parts = @()
            if (Test-Path -LiteralPath $serverErr) {
                $tail = (Get-Content -LiteralPath $serverErr -Tail 16 -ErrorAction SilentlyContinue) -join [Environment]::NewLine
                if ($tail) { $parts += "标准错误：`n$tail" }
            }
            if (Test-Path -LiteralPath $serverOut) {
                $tail = (Get-Content -LiteralPath $serverOut -Tail 10 -ErrorAction SilentlyContinue) -join [Environment]::NewLine
                if ($tail) { $parts += "标准输出：`n$tail" }
            }
            if ($parts.Count -eq 0) { $parts += "服务进程未能在 60 秒内就绪（PID $($serverProcess.Id)）。" }
            $details = $parts -join "`n`n"
            Write-LaunchLog ("启动失败：{0}" -f $details)
            throw ("服务启动失败。日志位置：{0}`n`n{1}" -f $logDir, $details)
        }
        Write-LaunchLog ("服务启动成功，PID：{0}" -f $serverProcess.Id)
    }

    Start-Process $baseUrl
    Write-LaunchLog '已打开浏览器：http://127.0.0.1:8000'
} catch {
    $message = $_.Exception.Message
    try { Write-LaunchLog ("错误：{0}" -f $message) } catch {}
    try {
        Add-Type -AssemblyName System.Windows.Forms
        [System.Windows.Forms.MessageBox]::Show(
            $message,
            '全球资讯系统启动失败',
            [System.Windows.Forms.MessageBoxButtons]::OK,
            [System.Windows.Forms.MessageBoxIcon]::Error
        ) | Out-Null
    } catch {
        Write-Error $message
        Read-Host '启动失败。按回车关闭此窗口'
    }
    exit 1
}
