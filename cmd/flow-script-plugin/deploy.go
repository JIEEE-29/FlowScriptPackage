package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

const (
	remoteRunnerDir  = `C:\ProgramData\FlyLan\FlowRunner`
	remoteTaskName   = "FlyLanFlowRunner"
	utf8BOM          = "\xef\xbb\xbf"
)

func normalizeServerURL(raw string) (string, error) {
	u := strings.TrimSpace(raw)
	if u == "" {
		return "", errors.New("请填写 FlyButter 中心访问地址（副机需能通过该地址连回 FlyButter）")
	}
	if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
		u = "http://" + u
	}
	if strings.ContainsAny(u, " \t\r\n\"'<>\\`$;|&") {
		return "", errors.New("FlyButter 访问地址格式无效")
	}
	parsed, err := url.Parse(u)
	if err != nil || parsed.Host == "" {
		return "", errors.New("FlyButter 访问地址格式无效")
	}
	host := strings.ToLower(parsed.Hostname())
	if host == "localhost" || host == "127.0.0.1" || host == "::1" || host == "0.0.0.0" {
		return "", errors.New("当前地址是本机回环地址（localhost/127.0.0.1），远程副机无法访问，请改填 FlyButter 的局域网 IP 或域名")
	}
	clean := strings.TrimRight(parsed.Scheme+"://"+parsed.Host+parsed.Path, "/")
	if parsed.Path == "" || parsed.Path == "/" {
		clean += prefix
	} else if !strings.HasSuffix(clean, prefix) {
		clean += prefix
	}
	return clean, nil
}

// deployScriptPS1 reads deploy_meta.json and runner_config.json (written separately as pure JSON)
// so no secrets, URLs, or Unicode hostnames are ever interpolated into PowerShell syntax.
const deployScriptPS1 = `$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12 -bor [Net.SecurityProtocolType]::Tls11 -bor [Net.SecurityProtocolType]::Tls

$BaseDir = 'C:\ProgramData\FlyLan\FlowRunner'
$LogFile = Join-Path $BaseDir 'deploy.log'
$MetaFile = Join-Path $BaseDir 'deploy_meta.json'
$CfgFile = Join-Path $BaseDir 'runner_config.json'
$AppDir = Join-Path $BaseDir 'app'
$AppNew = Join-Path $BaseDir 'app_new'
$AppOld = Join-Path $BaseDir 'app_old'
$ZipPart = Join-Path $BaseDir 'bundle.zip.part'
$HashFile = Join-Path $BaseDir 'bundle.sha256'
$TaskName = 'FlyLanFlowRunner'

function Write-Log([string]$msg) {
  $line = "$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') $msg"
  try { Add-Content -Path $LogFile -Value $line -Encoding UTF8 } catch {}
}

$Meta = $null
function Report-Status([string]$stage, [string]$status, [string]$msg, [string]$hash = '', [string]$ver = '') {
  if (-not $Meta) { return }
  try {
    $payload = @{
      runnerId      = $Meta.runnerId
      stage         = $stage
      status        = $status
      message       = $msg
      installedHash = $hash
      installedVer  = $ver
    } | ConvertTo-Json -Compress
    $bytes = [System.Text.Encoding]::UTF8.GetBytes($payload)
    $wc = New-Object System.Net.WebClient
    $wc.Headers.Add('Content-Type', 'application/json; charset=utf-8')
    $wc.Headers.Add('X-Flow-Token', $Meta.token)
    [void]$wc.UploadData("$($Meta.server)/api/runner/deploy-status", 'POST', $bytes)
  } catch {
    Write-Log "Report-Status($stage) warn: $($_.Exception.Message)"
  }
}

try {
  New-Item -ItemType Directory -Force -Path $BaseDir | Out-Null
  Set-Content -Path $LogFile -Value "$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') Deploy started" -Encoding UTF8

  $Meta = Get-Content -Path $MetaFile -Raw -Encoding UTF8 | ConvertFrom-Json
  $ExpectedHash = ([string]$Meta.expectedSha256).ToLower().Trim()
  $Version = [string]$Meta.version

  Report-Status 'stopping' 'deploying' '正在停止旧版执行器进程…'
  try { Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue } catch {}
  try { schtasks /End /TN $TaskName 2>$null | Out-Null } catch {}
  Get-Process -Name 'FlowRunner' -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue

  for ($i = 0; $i -lt 16; $i++) {
    if (-not (Get-Process -Name 'FlowRunner' -ErrorAction SilentlyContinue)) { break }
    Start-Sleep -Milliseconds 250
  }

  $CurrentHash = ''
  if (Test-Path $HashFile) {
    $CurrentHash = (Get-Content -Path $HashFile -Raw -Encoding UTF8).Trim().ToLower()
  }
  $ExePath = Join-Path $AppDir 'FlowRunner.exe'

  if ($CurrentHash -eq $ExpectedHash -and (Test-Path $ExePath)) {
    Write-Log "Existing FlowRunner matches SHA-256 ($ExpectedHash); skipping download."
  } else {
    Report-Status 'downloading' 'deploying' '正在从 FlyButter 下载执行器包…'
    $DlUrl = "$($Meta.server)/api/runner/bundle"
    Write-Log "Downloading bundle from $DlUrl"
    if (Test-Path $ZipPart) { Remove-Item -Force $ZipPart }
    $CurlExe = Get-Command 'curl.exe' -ErrorAction SilentlyContinue
    if ($CurlExe) {
      & $CurlExe.Source -fsSL --connect-timeout 20 --max-time 900 --retry 3 --retry-delay 2 -H "X-Flow-Token: $($Meta.token)" -o $ZipPart $DlUrl
      if ($LASTEXITCODE -ne 0) {
        throw "curl 下载执行器包失败（退出码 $LASTEXITCODE）"
      }
    } else {
      $req = [System.Net.HttpWebRequest]::Create($DlUrl)
      $req.Method = 'GET'
      $req.Timeout = 900000
      $req.ReadWriteTimeout = 900000
      $req.Headers.Add('X-Flow-Token', $Meta.token)
      $resp = $req.GetResponse()
      try {
        $inStream = $resp.GetResponseStream()
        $outStream = [System.IO.File]::Create($ZipPart)
        try { $inStream.CopyTo($outStream, 131072) } finally { $outStream.Close(); $inStream.Close() }
      } finally { $resp.Close() }
    }

    $ActualHash = (Get-FileHash -Path $ZipPart -Algorithm SHA256).Hash.ToLower()
    if ($ActualHash -ne $ExpectedHash) {
      throw "下载校验失败：期望 $ExpectedHash，实际 $ActualHash"
    }
    Write-Log "Download verified ($ActualHash)"

    Report-Status 'extracting' 'deploying' '正在解压并替换执行器文件…'
    if (Test-Path $AppNew) { Remove-Item -Recurse -Force $AppNew }
    if (Test-Path $AppOld) { Remove-Item -Recurse -Force $AppOld }
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    [System.IO.Compression.ZipFile]::ExtractToDirectory($ZipPart, $AppNew)

    $SrcDir = $AppNew
    if (-not (Test-Path (Join-Path $SrcDir 'FlowRunner.exe'))) {
      $found = Get-ChildItem -Path $AppNew -Filter 'FlowRunner.exe' -Recurse -Depth 2 | Select-Object -First 1
      if (-not $found) { throw '压缩包内未找到 FlowRunner.exe' }
      $SrcDir = $found.Directory.FullName
    }

    if (Test-Path $AppDir) { Rename-Item -Path $AppDir -NewName 'app_old' -Force }
    if ($SrcDir -eq $AppNew) {
      Rename-Item -Path $AppNew -NewName 'app' -Force
    } else {
      Move-Item -Path $SrcDir -Destination $AppDir -Force
      if (Test-Path $AppNew) { Remove-Item -Recurse -Force $AppNew }
    }
    if (Test-Path $AppOld) { Remove-Item -Recurse -Force $AppOld -ErrorAction SilentlyContinue }
    Set-Content -Path $HashFile -Value $ExpectedHash -Encoding UTF8
    Remove-Item -Force $ZipPart -ErrorAction SilentlyContinue
    Write-Log "Extracted FlowRunner into $AppDir"
  }

  $ExePath = Join-Path $AppDir 'FlowRunner.exe'
  if (-not (Test-Path $ExePath)) { throw "未找到执行程序: $ExePath" }

  Report-Status 'starting' 'deploying' '正在注册开机自启后台任务并启动…' $ExpectedHash $Version
  $ArgStr = '--config "' + $CfgFile + '"'
  try {
    $Action = New-ScheduledTaskAction -Execute $ExePath -Argument $ArgStr -WorkingDirectory $AppDir
    $Trigger = New-ScheduledTaskTrigger -AtStartup
    $Principal = New-ScheduledTaskPrincipal -UserId 'SYSTEM' -LogonType ServiceAccount -RunLevel Highest
    $Settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -MultipleInstances IgnoreNew
    Register-ScheduledTask -TaskName $TaskName -Action $Action -Trigger $Trigger -Principal $Principal -Settings $Settings -Force | Out-Null
    Start-ScheduledTask -TaskName $TaskName
    Write-Log "Registered and started ScheduledTask $TaskName"
  } catch {
    Write-Log "Register-ScheduledTask fallback to schtasks: $($_.Exception.Message)"
    $TrCmd = '"' + $ExePath + '" ' + $ArgStr
    schtasks /Create /TN $TaskName /TR $TrCmd /SC ONSTART /RU SYSTEM /RL HIGHEST /F | Out-Null
    schtasks /Run /TN $TaskName | Out-Null
  }

  $alive = $false
  for ($i = 0; $i -lt 16; $i++) {
    Start-Sleep -Milliseconds 350
    if (Get-Process -Name 'FlowRunner' -ErrorAction SilentlyContinue) {
      $alive = $true
      break
    }
  }
  if (-not $alive) {
    $rlog = Join-Path $BaseDir 'runner.log'
    $tail = ''
    if (Test-Path $rlog) { $tail = (Get-Content -Path $rlog -Tail 8 -Encoding UTF8) -join '; ' }
    throw "FlowRunner 启动后迅速退出：$tail"
  }

  Write-Log 'FlowRunner process verified running.'
  Report-Status 'started' 'deploying' '执行器已启动，等待上线心跳…' $ExpectedHash $Version
} catch {
  $errMsg = $_.Exception.Message
  Write-Log "DEPLOY ERROR: $errMsg"
  Report-Status 'failed' 'error' "部署失败：$errMsg"
  exit 1
}
`

const stopScriptCmd = `$ErrorActionPreference='SilentlyContinue'; try { Stop-ScheduledTask -TaskName 'FlyLanFlowRunner' } catch {}; try { Unregister-ScheduledTask -TaskName 'FlyLanFlowRunner' -Confirm:$false } catch {}; try { schtasks /End /TN 'FlyLanFlowRunner' 2>$null | Out-Null; schtasks /Delete /TN 'FlyLanFlowRunner' /F 2>$null | Out-Null } catch {}; Get-Process -Name 'FlowRunner' -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue; Write-Output 'STOPPED'`

func (w *worker) writeRemoteFile(ctx context.Context, agentID, remotePath, content string) error {
	params, _ := json.Marshal(map[string]any{
		"action":    "rw",
		"mode":      "write",
		"file_path": remotePath,
		"content":   content,
	})
	_, err := w.execFlyLanAgent(ctx, agentID, "file", params)
	return err
}

func (w *worker) readRemoteFile(ctx context.Context, agentID, remotePath string) (string, error) {
	params, _ := json.Marshal(map[string]any{
		"action":    "rw",
		"mode":      "read",
		"file_path": remotePath,
	})
	raw, err := w.execFlyLanAgent(ctx, agentID, "file", params)
	if err != nil {
		return "", err
	}
	var out struct {
		Content string `json:"content"`
	}
	_ = json.Unmarshal(raw, &out)
	return out.Content, nil
}

func (w *worker) runRemotePowerShell(ctx context.Context, agentID, cmd string, timeoutSec float64) (string, int, error) {
	params, _ := json.Marshal(map[string]any{
		"command": cmd,
		"timeout": timeoutSec,
	})
	raw, err := w.execFlyLanAgent(ctx, agentID, "command", params)
	if err != nil {
		return "", -1, err
	}
	var out struct {
		ReturnCode int    `json:"returncode"`
		Output     string `json:"output"`
	}
	_ = json.Unmarshal(raw, &out)
	return out.Output, out.ReturnCode, nil
}

func (w *worker) stopRemoteExecutorBestEffort(agentID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, _, err := w.runRemotePowerShell(ctx, agentID, stopScriptCmd, 8)
	return err
}

func (w *worker) deployExecutor(ctx context.Context, agentID, serverURL string) (ExecutorConfig, error) {
	agentID = strings.TrimSpace(agentID)
	if agentID == "" {
		return ExecutorConfig{}, errors.New("请选择一台 FlyLan 在线电脑作为执行器")
	}
	pkg := w.store.runnerPackage()
	if pkg == nil {
		return ExecutorConfig{}, errors.New("尚未上传 FlowRunner 执行器包，请先上传 FlowRunner_Win10.zip")
	}
	normURL, err := normalizeServerURL(serverURL)
	if err != nil {
		return ExecutorConfig{}, err
	}

	agents, _, err := w.fetchFlyLanAgents(ctx)
	if err != nil {
		return ExecutorConfig{}, fmt.Errorf("无法获取 FlyLan 电脑列表：%w", err)
	}
	var target *flyLanAgent
	for i := range agents {
		if agents[i].ID == agentID {
			target = &agents[i]
			break
		}
	}
	if target == nil {
		return ExecutorConfig{}, errors.New("在 FlyLan 中未找到所选电脑")
	}
	if !target.Online {
		return ExecutorConfig{}, errors.New("所选电脑当前离线，请等它上线后再部署")
	}
	if !target.Control {
		return ExecutorConfig{}, errors.New("所选电脑未开启 FlyLan 远程控制权限，无法自动部署执行器")
	}

	dispName := strings.TrimSpace(target.Alias)
	if dispName == "" {
		dispName = strings.TrimSpace(target.Name)
	}
	if dispName == "" {
		dispName = agentID
	}

	prev := w.store.getExecutor()
	runnerID := "flylan_" + agentID
	cfg := ExecutorConfig{
		AgentID:       agentID,
		AgentName:     dispName,
		RunnerID:      runnerID,
		ServerURL:     normURL,
		InstalledHash: prev.InstalledHash,
		InstalledVer:  prev.InstalledVer,
		Status:        "deploying",
		Stage:         "dispatching",
		Message:       "正在向「" + dispName + "」写入配置并启动部署…",
	}
	if prev.AgentID != agentID {
		cfg.InstalledHash = ""
		cfg.InstalledVer = ""
	}
	w.store.setExecutor(cfg)

	// Single-executor mode: if switching from another PC, stop the old PC in background without blocking.
	if prev.AgentID != "" && prev.AgentID != agentID {
		oldID := prev.AgentID
		go func() {
			_ = w.stopRemoteExecutorBestEffort(oldID)
		}()
	}

	tok := w.store.token()
	runnerCfgJSON, _ := json.MarshalIndent(map[string]string{
		"server":      normURL,
		"token":       tok,
		"runner_id":   runnerID,
		"runner_name": dispName,
	}, "", "  ")
	deployMetaJSON, _ := json.MarshalIndent(map[string]string{
		"server":         normURL,
		"token":          tok,
		"runnerId":       runnerID,
		"expectedSha256": pkg.SHA256,
		"version":        pkg.Version,
	}, "", "  ")

	dctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()

	if err := w.writeRemoteFile(dctx, agentID, remoteRunnerDir+`\runner_config.json`, string(runnerCfgJSON)); err != nil {
		w.store.updateExecutorStage(runnerID, "failed", "error", "写入副机配置失败："+err.Error(), "", "")
		return w.store.getExecutor(), fmt.Errorf("写入副机配置失败：%w", err)
	}
	if err := w.writeRemoteFile(dctx, agentID, remoteRunnerDir+`\deploy_meta.json`, string(deployMetaJSON)); err != nil {
		w.store.updateExecutorStage(runnerID, "failed", "error", "写入部署元数据失败："+err.Error(), "", "")
		return w.store.getExecutor(), fmt.Errorf("写入部署元数据失败：%w", err)
	}
	if err := w.writeRemoteFile(dctx, agentID, remoteRunnerDir+`\deploy.ps1`, utf8BOM+deployScriptPS1); err != nil {
		w.store.updateExecutorStage(runnerID, "failed", "error", "下发部署脚本失败："+err.Error(), "", "")
		return w.store.getExecutor(), fmt.Errorf("下发部署脚本失败：%w", err)
	}

	launchCmd := `Start-Process -FilePath 'powershell.exe' -WindowStyle Hidden -ArgumentList @('-NoProfile','-ExecutionPolicy','Bypass','-File','C:\ProgramData\FlyLan\FlowRunner\deploy.ps1'); Write-Output 'LAUNCHED'`
	out, rc, err := w.runRemotePowerShell(dctx, agentID, launchCmd, 12)
	if err != nil || rc != 0 {
		msg := "拉起部署进程失败"
		if err != nil {
			msg += "：" + err.Error()
		} else if out != "" {
			msg += "：" + out
		}
		w.store.updateExecutorStage(runnerID, "failed", "error", msg, "", "")
		return w.store.getExecutor(), errors.New(msg)
	}

	w.store.updateExecutorStage(runnerID, "launched", "deploying", "已触发远程部署，等待副机下载并启动…", "", "")
	return w.store.getExecutor(), nil
}

func (w *worker) stopExecutor(ctx context.Context) (ExecutorConfig, string, error) {
	cur := w.store.getExecutor()
	if cur.AgentID == "" {
		return cur, "当前未指定执行器电脑", nil
	}
	note := "已停止「" + cur.AgentName + "」上的执行器"
	sctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	if _, _, err := w.runRemotePowerShell(sctx, cur.AgentID, stopScriptCmd, 8); err != nil {
		note = "目标电脑当前不可达，已将状态标记为已停止（该电脑恢复后也不会接单）"
	}
	cur.Status = "stopped"
	cur.Stage = "stopped"
	cur.Message = note
	w.store.setExecutor(cur)
	return w.store.getExecutor(), note, nil
}

func (w *worker) fetchExecutorLogs(ctx context.Context) (map[string]any, error) {
	cur := w.store.getExecutor()
	if cur.AgentID == "" {
		return nil, errors.New("当前尚未指定执行器电脑")
	}
	lctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	deployLog, derr := w.readRemoteFile(lctx, cur.AgentID, remoteRunnerDir+`\deploy.log`)
	runnerLog, rerr := w.readRemoteFile(lctx, cur.AgentID, remoteRunnerDir+`\runner.log`)
	if derr != nil && rerr != nil {
		return nil, fmt.Errorf("读取副机日志失败（请确认「%s」在线）：%v", cur.AgentName, derr)
	}
	const maxLogChars = 16000
	if len(deployLog) > maxLogChars {
		deployLog = "...\n" + deployLog[len(deployLog)-maxLogChars:]
	}
	if len(runnerLog) > maxLogChars {
		runnerLog = "...\n" + runnerLog[len(runnerLog)-maxLogChars:]
	}
	return map[string]any{
		"ok":        true,
		"agentName": cur.AgentName,
		"deployLog": deployLog,
		"runnerLog": runnerLog,
	}, nil
}
