<#
.SYNOPSIS
    按需在桌面创建「Antigravity (含额度管家).lnk」无黑框组合快捷方式。
    默认不覆盖原官方 Antigravity.lnk，不修改 Antigravity 任何安装文件。
#>
param(
    [string]$ShortcutName = "Antigravity (含额度管家).lnk"
)

$ErrorActionPreference = "Stop"
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$rootDir   = Split-Path -Parent $scriptDir
$vbsPath   = Join-Path $rootDir "启动额度管家.vbs"

if (-not (Test-Path $vbsPath)) {
    throw "未找到启动脚本: $vbsPath"
}

$desktop = [Environment]::GetFolderPath("Desktop")
$lnkPath = Join-Path $desktop $ShortcutName

$iconSource = Join-Path $env:LOCALAPPDATA "Programs\antigravity\Antigravity.exe"
$sh = New-Object -ComObject WScript.Shell
$s  = $sh.CreateShortcut($lnkPath)
$s.TargetPath       = "wscript.exe"
$s.Arguments        = "`"$vbsPath`""
$s.WorkingDirectory = $rootDir
$s.Description      = "一键启动 Antigravity 与家庭组额度管家（无黑框、不破坏官方更新）"
if (Test-Path $iconSource) {
    $s.IconLocation = "$iconSource,0"
}
$s.Save()

Write-Host "已成功创建组合快捷方式: $lnkPath" -ForegroundColor Green
