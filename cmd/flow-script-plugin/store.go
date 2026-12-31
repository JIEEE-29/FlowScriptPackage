package main

import (
	"archive/zip"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type ParamField struct {
	Key         string `json:"key"`
	Label       string `json:"label"`
	Default     string `json:"default,omitempty"`
	Placeholder string `json:"placeholder,omitempty"`
}

type FlowItem struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Description string            `json:"description,omitempty"`
	Graph       json.RawMessage   `json:"graph"`
	Params      []ParamField      `json:"params,omitempty"`
	Templates   map[string]string `json:"templates,omitempty"` // filename -> base64 PNG
	NodeCount   int               `json:"nodeCount"`
	UpdatedAt   int64             `json:"updatedAt"`
}

type FlowSummary struct {
	ID            string       `json:"id"`
	Name          string       `json:"name"`
	Description   string       `json:"description,omitempty"`
	Params        []ParamField `json:"params,omitempty"`
	NodeCount     int          `json:"nodeCount"`
	TemplateCount int          `json:"templateCount"`
	UpdatedAt     int64        `json:"updatedAt"`
}

type JobLog struct {
	Time    string `json:"time"`
	Level   string `json:"level"`
	Message string `json:"message"`
}

type JobItem struct {
	ID            string            `json:"id"`
	FlowID        string            `json:"flowId"`
	FlowName      string            `json:"flowName"`
	WorkflowRunID string            `json:"workflowRunId,omitempty"`
	AgentID       string            `json:"agentId"`
	AgentName     string            `json:"agentName"`
	RunnerID      string            `json:"runnerId,omitempty"`
	RunnerName    string            `json:"runnerName,omitempty"`
	Vars          map[string]string `json:"vars,omitempty"`
	VarsOut       map[string]any    `json:"varsOut,omitempty"`
	Status        string            `json:"status"` // queued | running | completed | stopped | error
	StopRequested bool              `json:"stopRequested,omitempty"`
	Error         string            `json:"error,omitempty"`
	Logs          []JobLog          `json:"logs,omitempty"`
	CreatedAt     int64             `json:"createdAt"`
	StartedAt     int64             `json:"startedAt,omitempty"`
	EndedAt       int64             `json:"endedAt,omitempty"`
}

type RunnerInfo struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Hostname string `json:"hostname,omitempty"`
	Version  string `json:"version,omitempty"`
	LastSeen int64  `json:"lastSeen"`
	Online   bool   `json:"online"`
}

type RunnerPackageMeta struct {
	Filename   string `json:"filename"`
	Size       int64  `json:"size"`
	SHA256     string `json:"sha256"`
	Version    string `json:"version,omitempty"`
	UploadedAt int64  `json:"uploadedAt"`
}

type ExecutorConfig struct {
	AgentID       string `json:"agentId"`
	AgentName     string `json:"agentName"`
	RunnerID      string `json:"runnerId"`
	ServerURL     string `json:"serverUrl"`
	InstalledHash string `json:"installedHash,omitempty"`
	InstalledVer  string `json:"installedVer,omitempty"`
	Status        string `json:"status"` // idle | deploying | running | stopped | error
	Stage         string `json:"stage,omitempty"`
	Message       string `json:"message,omitempty"`
	UpdatedAt     int64  `json:"updatedAt"`
}

type uploadSession struct {
	id        string
	filename  string
	version   string
	totalSize int64
	written   int64
	tmpPath   string
	file      *os.File
	hasher    hash.Hash
	createdAt time.Time
}

const (
	maxRunnerBundleBytes = 300 << 20 // 300 MiB
	// FlyButter center caps /api/plugins/.../invoke at 1 MiB (and default nginx client_max_body_size is 1 MB).
	// 512 KiB binary -> ~683 KiB base64 JSON payload, staying safely under 1 MiB with generous headroom.
	runnerUploadChunkLen = 512 * 1024
)

type ClaimedJob struct {
	Job       JobItem           `json:"job"`
	Graph     json.RawMessage   `json:"graph"`
	Templates map[string]string `json:"templates,omitempty"`
}

type store struct {
	dir string

	mu          sync.Mutex
	runnerToken string
	flows       map[string]*FlowItem
	jobs        []*JobItem
	runners     map[string]*RunnerInfo
	runnerPkg   *RunnerPackageMeta
	executor    ExecutorConfig
	uploads     map[string]*uploadSession
	workflows   map[string]*WorkflowRule
	wfRuns      []*WorkflowRun
	wfCircuits  map[string]*CircuitState
	radarBinds  map[string]string
	notifyCh    chan struct{}
}

func newStore(dir string) (*store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	s := &store{
		dir:        dir,
		flows:      map[string]*FlowItem{},
		runners:    map[string]*RunnerInfo{},
		uploads:    map[string]*uploadSession{},
		workflows:  map[string]*WorkflowRule{},
		wfCircuits: map[string]*CircuitState{},
		radarBinds: map[string]string{},
		executor:   ExecutorConfig{Status: "idle"},
		notifyCh:   make(chan struct{}, 1),
	}
	s.loadSecrets()
	s.loadFlows()
	s.loadJobs()
	s.loadRunnerPackage()
	s.loadExecutor()
	s.loadWorkflows()
	s.loadWorkflowRuns()
	s.loadWorkflowCircuits()
	s.loadRadarBindings()
	return s, nil
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *store) wake() {
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
}

func (s *store) secretsFile() string     { return filepath.Join(s.dir, "secrets.json") }
func (s *store) flowsFile() string       { return filepath.Join(s.dir, "flows.json") }
func (s *store) jobsFile() string        { return filepath.Join(s.dir, "jobs.json") }
func (s *store) runnerPkgFile() string   { return filepath.Join(s.dir, "runner_package.json") }
func (s *store) runnerBundlePath() string { return filepath.Join(s.dir, "runner_bundle.zip") }
func (s *store) executorFile() string      { return filepath.Join(s.dir, "executor.json") }
func (s *store) uploadsDir() string        { return filepath.Join(s.dir, "uploads") }
func (s *store) workflowsFile() string     { return filepath.Join(s.dir, "workflows.json") }
func (s *store) workflowRunsFile() string  { return filepath.Join(s.dir, "workflow_runs.json") }
func (s *store) circuitsFile() string      { return filepath.Join(s.dir, "workflow_circuits.json") }
func (s *store) radarBindingsFile() string { return filepath.Join(s.dir, "radar_bindings.json") }

func (s *store) loadSecrets() {
	var sec struct {
		RunnerToken string `json:"runnerToken"`
	}
	if b, err := os.ReadFile(s.secretsFile()); err == nil {
		_ = json.Unmarshal(b, &sec)
	}
	if strings.TrimSpace(sec.RunnerToken) == "" {
		sec.RunnerToken = randomHex(24)
		s.writeJSON(s.secretsFile(), sec)
	}
	s.runnerToken = sec.RunnerToken
}

func (s *store) token() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.runnerToken
}

func (s *store) tokenOK(tok string) bool {
	s.mu.Lock()
	expected := s.runnerToken
	s.mu.Unlock()
	if expected == "" || tok == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(tok), []byte(expected)) == 1
}

func (s *store) resetToken() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runnerToken = randomHex(24)
	s.writeJSON(s.secretsFile(), map[string]string{"runnerToken": s.runnerToken})
	return s.runnerToken
}

func (s *store) writeJSON(path string, v any) {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err == nil {
		_ = os.Rename(tmp, path)
	}
}

func (s *store) loadFlows() {
	b, err := os.ReadFile(s.flowsFile())
	if err != nil {
		return
	}
	var list []*FlowItem
	if json.Unmarshal(b, &list) == nil {
		for _, f := range list {
			if f != nil && f.ID != "" {
				s.flows[f.ID] = f
			}
		}
	}
}

func (s *store) saveFlowsLocked() {
	list := make([]*FlowItem, 0, len(s.flows))
	for _, f := range s.flows {
		list = append(list, f)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].UpdatedAt > list[j].UpdatedAt })
	s.writeJSON(s.flowsFile(), list)
}

func (s *store) loadJobs() {
	b, err := os.ReadFile(s.jobsFile())
	if err != nil {
		return
	}
	var list []*JobItem
	if json.Unmarshal(b, &list) == nil {
		for _, j := range list {
			if j == nil {
				continue
			}
			// Any job left running across a worker restart becomes error/stopped cleanly
			if j.Status == "running" || j.Status == "queued" {
				j.Status = "stopped"
				j.Error = "插件重启，任务已终止"
				j.EndedAt = time.Now().UnixMilli()
			}
			s.jobs = append(s.jobs, j)
		}
	}
}

func (s *store) saveJobsLocked() {
	if len(s.jobs) > 120 {
		s.jobs = s.jobs[:120]
	}
	s.writeJSON(s.jobsFile(), s.jobs)
}

func countGraphNodes(graph json.RawMessage) int {
	var g struct {
		Nodes []json.RawMessage `json:"nodes"`
	}
	if json.Unmarshal(graph, &g) == nil {
		return len(g.Nodes)
	}
	return 0
}

func (s *store) saveFlow(in FlowItem) (*FlowItem, error) {
	in.Name = strings.TrimSpace(in.Name)
	if in.Name == "" {
		return nil, errors.New("流程名称不能为空")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if strings.TrimSpace(in.ID) == "" {
		in.ID = "flow_" + randomHex(6)
	}
	prev := s.flows[in.ID]
	if len(in.Graph) == 0 && prev != nil && len(prev.Graph) > 0 {
		in.Graph = prev.Graph
	}
	if len(in.Graph) == 0 || !json.Valid(in.Graph) {
		return nil, errors.New("流程 JSON 内容无效")
	}
	// Preserve existing templates if caller updated metadata/graph without re-uploading images
	if prev != nil && len(in.Templates) == 0 && len(prev.Templates) > 0 {
		in.Templates = prev.Templates
	}
	in.NodeCount = countGraphNodes(in.Graph)
	in.UpdatedAt = time.Now().UnixMilli()
	cp := in
	s.flows[in.ID] = &cp
	s.saveFlowsLocked()
	return &cp, nil
}

func (s *store) deleteFlow(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.flows[id]; !ok {
		return false
	}
	delete(s.flows, id)
	s.saveFlowsLocked()
	return true
}

func (s *store) listFlowSummaries() []FlowSummary {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]FlowSummary, 0, len(s.flows))
	for _, f := range s.flows {
		out = append(out, FlowSummary{
			ID:            f.ID,
			Name:          f.Name,
			Description:   f.Description,
			Params:        f.Params,
			NodeCount:     f.NodeCount,
			TemplateCount: len(f.Templates),
			UpdatedAt:     f.UpdatedAt,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UpdatedAt > out[j].UpdatedAt })
	return out
}

func (s *store) getFlow(id string) *FlowItem {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f := s.flows[id]; f != nil {
		cp := *f
		return &cp
	}
	return nil
}

func (s *store) touchRunner(id, name, hostname, version string) {
	if strings.TrimSpace(id) == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if name == "" {
		name = hostname
	}
	if name == "" {
		name = id
	}
	s.runners[id] = &RunnerInfo{
		ID:       id,
		Name:     name,
		Hostname: hostname,
		Version:  strings.TrimSpace(version),
		LastSeen: time.Now().UnixMilli(),
		Online:   true,
	}
	if s.executor.AgentID != "" && s.executor.RunnerID == id && s.executor.Status != "stopped" {
		changed := s.executor.Status != "running" || s.executor.Stage != "online"
		if version != "" && s.executor.InstalledVer != version {
			s.executor.InstalledVer = version
			changed = true
		}
		if changed {
			s.executor.Status = "running"
			s.executor.Stage = "online"
			s.executor.Message = ""
			s.executor.UpdatedAt = time.Now().UnixMilli()
			s.writeJSON(s.executorFile(), s.executor)
		}
	}
}

func (s *store) listRunners() []RunnerInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UnixMilli()
	out := make([]RunnerInfo, 0, len(s.runners))
	for _, r := range s.runners {
		cp := *r
		cp.Online = (now - cp.LastSeen) < 25_000
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].LastSeen > out[j].LastSeen })
	return out
}

func (s *store) enqueueJobs(flowID string, targets []struct {
	AgentID   string
	AgentName string
	Vars      map[string]string
}) ([]*JobItem, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f := s.flows[flowID]
	if f == nil {
		return nil, errors.New("流程不存在")
	}
	if len(targets) == 0 {
		return nil, errors.New("请至少选择一台 FlyLan 在线电脑")
	}
	now := time.Now().UnixMilli()
	created := make([]*JobItem, 0, len(targets))
	for _, t := range targets {
		// Prevent two concurrent jobs fighting for mouse/keyboard on the same PC
		for _, existing := range s.jobs {
			if existing.AgentID == t.AgentID && (existing.Status == "queued" || existing.Status == "running") {
				return nil, errors.New("电脑「" + t.AgentName + "」已有任务正在执行，请等待完成或先停止")
			}
		}
		vars := map[string]string{}
		for _, pf := range f.Params {
			if pf.Key != "" && pf.Default != "" {
				vars[pf.Key] = pf.Default
			}
		}
		for k, v := range t.Vars {
			vars[k] = v
		}
		j := &JobItem{
			ID:        "job_" + randomHex(6),
			FlowID:    f.ID,
			FlowName:  f.Name,
			AgentID:   t.AgentID,
			AgentName: t.AgentName,
			Vars:      vars,
			Status:    "queued",
			CreatedAt: now,
		}
		s.jobs = append([]*JobItem{j}, s.jobs...)
		created = append(created, j)
	}
	s.saveJobsLocked()
	s.wake()
	return created, nil
}

func (s *store) claimPending(runnerID, runnerName string) ([]ClaimedJob, []string, bool, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UnixMilli()
	var claimed []ClaimedJob
	var stopIDs []string

	// Collect any stop requests targeted at this runner even if it is being disabled/stopped.
	for _, j := range s.jobs {
		if j.Status == "running" && j.StopRequested && (j.RunnerID == "" || j.RunnerID == runnerID) {
			stopIDs = append(stopIDs, j.ID)
		}
	}

	// Single-executor ownership: when a FlyLan PC is explicitly designated, prevent other
	// stale/old runners from claiming jobs, and ask a stopped executor to self-stop cleanly.
	if s.executor.AgentID != "" {
		if s.executor.Status == "stopped" {
			return nil, stopIDs, true, runnerID == s.executor.RunnerID
		}
		if runnerID != s.executor.RunnerID {
			return nil, stopIDs, true, false
		}
	}

	for _, j := range s.jobs {
		if j.Status == "queued" {
			f := s.flows[j.FlowID]
			if f == nil {
				j.Status = "error"
				j.Error = "流程已被删除"
				j.EndedAt = now
				continue
			}
			j.Status = "running"
			j.RunnerID = runnerID
			j.RunnerName = runnerName
			j.StartedAt = now
			claimed = append(claimed, ClaimedJob{
				Job:       *j,
				Graph:     f.Graph,
				Templates: f.Templates,
			})
		}
	}
	if len(claimed) > 0 {
		s.saveJobsLocked()
	}
	return claimed, stopIDs, false, false
}

func (s *store) requestStop(jobID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.jobs {
		if j.ID == jobID {
			if j.Status == "queued" {
				j.Status = "stopped"
				j.EndedAt = time.Now().UnixMilli()
				s.saveJobsLocked()
				return true
			}
			if j.Status == "running" {
				j.StopRequested = true
				s.saveJobsLocked()
				s.wake()
				return true
			}
		}
	}
	return false
}

func (s *store) recordJobEvent(jobID string, evType, level, msg, status, errText string, varsOut map[string]any) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.jobs {
		if j.ID != jobID {
			continue
		}
		if evType == "log" && msg != "" {
			j.Logs = append(j.Logs, JobLog{
				Time:    time.Now().Format("15:04:05"),
				Level:   level,
				Message: msg,
			})
			if len(j.Logs) > 150 {
				j.Logs = j.Logs[len(j.Logs)-150:]
			}
		}
		if varsOut != nil {
			j.VarsOut = varsOut
		}
		if status != "" {
			j.Status = status
			if errText != "" {
				j.Error = errText
			}
			if status == "completed" || status == "stopped" || status == "error" {
				j.EndedAt = time.Now().UnixMilli()
				j.StopRequested = false
			}
		}
		s.saveJobsLocked()
		return true
	}
	return false
}

func (s *store) listJobs() []JobItem {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]JobItem, 0, len(s.jobs))
	for _, j := range s.jobs {
		cp := *j
		out = append(out, cp)
	}
	return out
}

func (s *store) clearFinishedJobs() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keep []*JobItem
	removed := 0
	for _, j := range s.jobs {
		if j.Status == "queued" || j.Status == "running" {
			keep = append(keep, j)
		} else {
			removed++
		}
	}
	s.jobs = keep
	s.saveJobsLocked()
	return removed
}

func (s *store) loadRunnerPackage() {
	b, err := os.ReadFile(s.runnerPkgFile())
	if err != nil {
		return
	}
	var meta RunnerPackageMeta
	if json.Unmarshal(b, &meta) == nil && meta.SHA256 != "" {
		if st, err := os.Stat(s.runnerBundlePath()); err == nil && st.Size() > 0 {
			meta.Size = st.Size()
			s.runnerPkg = &meta
		}
	}
}

func (s *store) runnerPackage() *RunnerPackageMeta {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runnerPkg == nil {
		return nil
	}
	cp := *s.runnerPkg
	return &cp
}

func (s *store) deleteRunnerPackage() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	had := s.runnerPkg != nil
	s.runnerPkg = nil
	_ = os.Remove(s.runnerBundlePath())
	_ = os.Remove(s.runnerPkgFile())
	return had
}

func (s *store) loadExecutor() {
	b, err := os.ReadFile(s.executorFile())
	if err != nil {
		return
	}
	var cfg ExecutorConfig
	if json.Unmarshal(b, &cfg) == nil {
		if cfg.Status == "" {
			cfg.Status = "idle"
		}
		if cfg.Status == "deploying" {
			// Restarted mid-deploy; leave message clear
			cfg.Status = "idle"
			cfg.Message = "插件重启，如执行器未上线请重新部署"
		}
		s.executor = cfg
	}
}

func (s *store) getExecutor() ExecutorConfig {
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg := s.executor
	if cfg.AgentID != "" && cfg.RunnerID != "" {
		if r := s.runners[cfg.RunnerID]; r != nil {
			online := (time.Now().UnixMilli() - r.LastSeen) < 25_000
			if online && cfg.Status != "stopped" {
				cfg.Status = "running"
				cfg.Stage = "online"
			} else if !online && cfg.Status == "running" {
				cfg.Stage = "offline"
			}
		}
	}
	return cfg
}

func (s *store) setExecutor(cfg ExecutorConfig) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg.UpdatedAt = time.Now().UnixMilli()
	s.executor = cfg
	s.writeJSON(s.executorFile(), s.executor)
	s.wake()
}

func (s *store) updateExecutorStage(runnerID, stage, status, message, installedHash, installedVer string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.executor.AgentID == "" || (runnerID != "" && s.executor.RunnerID != runnerID) {
		return
	}
	if stage != "" {
		s.executor.Stage = stage
	}
	if status != "" {
		s.executor.Status = status
	}
	if message != "" || status == "running" {
		s.executor.Message = message
	}
	if installedHash != "" {
		s.executor.InstalledHash = installedHash
	}
	if installedVer != "" {
		s.executor.InstalledVer = installedVer
	}
	s.executor.UpdatedAt = time.Now().UnixMilli()
	s.writeJSON(s.executorFile(), s.executor)
}

func validateRunnerZip(zipPath string) (detectedVersion string, err error) {
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return "", errors.New("上传的文件不是有效的 ZIP 压缩包")
	}
	defer zr.Close()

	hasExe := false
	for _, f := range zr.File {
		clean := path.Clean(strings.ReplaceAll(f.Name, "\\", "/"))
		if strings.HasPrefix(clean, "../") || clean == ".." || strings.HasPrefix(clean, "/") {
			return "", errors.New("压缩包包含非法路径")
		}
		parts := strings.Split(clean, "/")
		base := strings.ToLower(parts[len(parts)-1])
		if base == "flowrunner.exe" && len(parts) <= 2 {
			hasExe = true
		}
		if base == "version.json" && len(parts) <= 2 && f.UncompressedSize64 <= 64*1024 {
			if rc, openErr := f.Open(); openErr == nil {
				b, _ := io.ReadAll(io.LimitReader(rc, 64*1024))
				_ = rc.Close()
				var vj struct {
					Version string `json:"version"`
				}
				if json.Unmarshal(b, &vj) == nil && strings.TrimSpace(vj.Version) != "" {
					detectedVersion = strings.TrimSpace(vj.Version)
				}
			}
		}
	}
	if !hasExe {
		return "", errors.New("ZIP 包中未找到 FlowRunner.exe，请上传通过 build_runner.py 打包的 FlowRunner_Win10.zip")
	}
	return detectedVersion, nil
}

func (s *store) pruneStaleUploadsLocked() {
	cutoff := time.Now().Add(-30 * time.Minute)
	for id, u := range s.uploads {
		if u.createdAt.Before(cutoff) {
			_ = u.file.Close()
			_ = os.Remove(u.tmpPath)
			delete(s.uploads, id)
		}
	}
}

func (s *store) beginRunnerUpload(filename string, size int64, version string) (string, int, error) {
	filename = filepath.Base(strings.TrimSpace(filename))
	if filename == "" || filename == "." || filename == "/" {
		filename = "FlowRunner_Win10.zip"
	}
	if !strings.HasSuffix(strings.ToLower(filename), ".zip") {
		return "", 0, errors.New("请上传 .zip 格式的 FlowRunner 执行器包")
	}
	if size <= 0 || size > maxRunnerBundleBytes {
		return "", 0, fmt.Errorf("文件大小必须在 1B ~ %dMB 之间", maxRunnerBundleBytes>>20)
	}
	if err := os.MkdirAll(s.uploadsDir(), 0o700); err != nil {
		return "", 0, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneStaleUploadsLocked()

	uid := "up_" + randomHex(8)
	tmpPath := filepath.Join(s.uploadsDir(), uid+".part")
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return "", 0, err
	}
	s.uploads[uid] = &uploadSession{
		id:        uid,
		filename:  filename,
		version:   strings.TrimSpace(version),
		totalSize: size,
		tmpPath:   tmpPath,
		file:      f,
		hasher:    sha256.New(),
		createdAt: time.Now(),
	}
	return uid, runnerUploadChunkLen, nil
}

func (s *store) appendRunnerChunk(uploadID string, offset int64, data []byte) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u := s.uploads[uploadID]
	if u == nil {
		return 0, errors.New("上传会话已过期或不存在，请重新上传")
	}
	if offset+int64(len(data)) == u.written {
		// Idempotent retry of the immediately preceding committed chunk.
		return u.written, nil
	}
	if offset != u.written {
		return u.written, fmt.Errorf("分片偏移不匹配（期望 %d，收到 %d）", u.written, offset)
	}
	if u.written+int64(len(data)) > maxRunnerBundleBytes {
		return u.written, errors.New("文件超过最大体积限制")
	}
	n, err := u.file.Write(data)
	if err != nil {
		return u.written, err
	}
	_, _ = u.hasher.Write(data[:n])
	u.written += int64(n)
	return u.written, nil
}

func (s *store) finishRunnerUpload(uploadID, expectedSHA256 string) (*RunnerPackageMeta, error) {
	s.mu.Lock()
	u := s.uploads[uploadID]
	if u == nil {
		s.mu.Unlock()
		return nil, errors.New("上传会话已过期或不存在")
	}
	delete(s.uploads, uploadID)
	s.mu.Unlock()

	closeErr := u.file.Close()
	if closeErr != nil {
		_ = os.Remove(u.tmpPath)
		return nil, closeErr
	}
	if u.totalSize > 0 && u.written != u.totalSize {
		_ = os.Remove(u.tmpPath)
		return nil, fmt.Errorf("文件传输不完整（收到 %d / %d 字节）", u.written, u.totalSize)
	}
	digest := hex.EncodeToString(u.hasher.Sum(nil))
	if exp := strings.ToLower(strings.TrimSpace(expectedSHA256)); exp != "" && exp != digest {
		_ = os.Remove(u.tmpPath)
		return nil, errors.New("文件 SHA-256 校验失败")
	}
	detectedVer, err := validateRunnerZip(u.tmpPath)
	if err != nil {
		_ = os.Remove(u.tmpPath)
		return nil, err
	}
	ver := u.version
	if ver == "" {
		ver = detectedVer
	}
	if err := os.Rename(u.tmpPath, s.runnerBundlePath()); err != nil {
		_ = os.Remove(u.tmpPath)
		return nil, err
	}
	meta := &RunnerPackageMeta{
		Filename:   u.filename,
		Size:       u.written,
		SHA256:     digest,
		Version:    ver,
		UploadedAt: time.Now().UnixMilli(),
	}
	s.mu.Lock()
	s.runnerPkg = meta
	s.writeJSON(s.runnerPkgFile(), meta)
	s.mu.Unlock()
	cp := *meta
	return &cp, nil
}


func (s *store) saveRunnerBundleFromReader(filename, version string, r io.Reader) (*RunnerPackageMeta, error) {
	filename = filepath.Base(strings.TrimSpace(filename))
	if filename == "" || filename == "." || filename == "/" {
		filename = "FlowRunner_Win10.zip"
	}
	if err := os.MkdirAll(s.uploadsDir(), 0o700); err != nil {
		return nil, err
	}
	tmpPath := filepath.Join(s.uploadsDir(), "http_"+randomHex(8)+".part")
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	h := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(f, h), io.LimitReader(r, maxRunnerBundleBytes+1))
	closeErr := f.Close()
	if copyErr != nil || closeErr != nil || n == 0 || n > maxRunnerBundleBytes {
		_ = os.Remove(tmpPath)
		if copyErr != nil {
			return nil, copyErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
		return nil, errors.New("上传文件为空或超过 300MB 限制")
	}
	detectedVer, err := validateRunnerZip(tmpPath)
	if err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	ver := strings.TrimSpace(version)
	if ver == "" {
		ver = detectedVer
	}
	if err := os.Rename(tmpPath, s.runnerBundlePath()); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	meta := &RunnerPackageMeta{
		Filename:   filename,
		Size:       n,
		SHA256:     hex.EncodeToString(h.Sum(nil)),
		Version:    ver,
		UploadedAt: time.Now().UnixMilli(),
	}
	s.mu.Lock()
	s.runnerPkg = meta
	s.writeJSON(s.runnerPkgFile(), meta)
	s.mu.Unlock()
	cp := *meta
	return &cp, nil
}

func (s *store) getJob(id string) *JobItem {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.jobs {
		if j.ID == id {
			cp := *j
			if j.VarsOut != nil {
				cp.VarsOut = make(map[string]any, len(j.VarsOut))
				for k, v := range j.VarsOut {
					cp.VarsOut[k] = v
				}
			}
			return &cp
		}
	}
	return nil
}

func (s *store) agentHasActiveJob(agentID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.jobs {
		if j.AgentID == agentID && (j.Status == "queued" || j.Status == "running") {
			return true
		}
	}
	return false
}

func (s *store) hasOnlineRunner() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UnixMilli()
	if s.executor.AgentID != "" {
		if s.executor.Status == "stopped" {
			return false
		}
		if r := s.runners[s.executor.RunnerID]; r != nil {
			return (now - r.LastSeen) < 25_000
		}
		return false
	}
	for _, r := range s.runners {
		if (now - r.LastSeen) < 25_000 {
			return true
		}
	}
	return false
}

func (s *store) enqueueSingleWorkflowJob(flowID, agentID, agentName string, vars map[string]string, wfRunID string) (*JobItem, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f := s.flows[flowID]
	if f == nil {
		return nil, errors.New("步骤引用的流程不存在")
	}
	for _, existing := range s.jobs {
		if existing.AgentID == agentID && (existing.Status == "queued" || existing.Status == "running") {
			return nil, errors.New("目标电脑当前已有脚本任务在执行")
		}
	}
	merged := map[string]string{}
	for _, pf := range f.Params {
		if pf.Key != "" && pf.Default != "" {
			merged[pf.Key] = pf.Default
		}
	}
	for k, v := range vars {
		merged[k] = v
	}
	j := &JobItem{
		ID:            "job_" + randomHex(6),
		FlowID:        f.ID,
		FlowName:      f.Name,
		WorkflowRunID: wfRunID,
		AgentID:       agentID,
		AgentName:     agentName,
		Vars:          merged,
		Status:        "queued",
		CreatedAt:     time.Now().UnixMilli(),
	}
	s.jobs = append([]*JobItem{j}, s.jobs...)
	s.saveJobsLocked()
	s.wake()
	cp := *j
	return &cp, nil
}

func (s *store) loadWorkflows() {
	b, err := os.ReadFile(s.workflowsFile())
	if err != nil {
		return
	}
	var list []*WorkflowRule
	if json.Unmarshal(b, &list) == nil {
		for _, wf := range list {
			if wf != nil && wf.ID != "" {
				s.workflows[wf.ID] = wf
			}
		}
	}
}

func (s *store) saveWorkflowsLocked() {
	list := make([]*WorkflowRule, 0, len(s.workflows))
	for _, wf := range s.workflows {
		list = append(list, wf)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].UpdatedAt > list[j].UpdatedAt })
	s.writeJSON(s.workflowsFile(), list)
}

func (s *store) saveWorkflow(in WorkflowRule) (*WorkflowRule, error) {
	norm, err := normalizeWorkflowRule(in)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, st := range norm.Steps {
		if s.flows[st.FlowID] == nil {
			return nil, fmt.Errorf("步骤「%s」选择的流程不存在", st.Name)
		}
	}
	if strings.TrimSpace(norm.ID) == "" {
		norm.ID = "wf_" + randomHex(6)
	}
	norm.UpdatedAt = time.Now().UnixMilli()
	cp := norm
	s.workflows[norm.ID] = &cp
	s.saveWorkflowsLocked()
	out := cp
	return &out, nil
}

func (s *store) toggleWorkflow(id string, enabled bool) (*WorkflowRule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	wf := s.workflows[id]
	if wf == nil {
		return nil, errors.New("工作流不存在")
	}
	wf.Enabled = enabled
	wf.UpdatedAt = time.Now().UnixMilli()
	s.saveWorkflowsLocked()
	cp := *wf
	return &cp, nil
}

func (s *store) deleteWorkflow(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.workflows[id]; !ok {
		return false
	}
	delete(s.workflows, id)
	for ck, cs := range s.wfCircuits {
		if cs.WorkflowID == id {
			delete(s.wfCircuits, ck)
		}
	}
	s.saveWorkflowsLocked()
	s.writeJSON(s.circuitsFile(), s.wfCircuits)
	return true
}

func (s *store) getWorkflow(id string) *WorkflowRule {
	s.mu.Lock()
	defer s.mu.Unlock()
	wf := s.workflows[id]
	if wf == nil {
		return nil
	}
	cp := *wf
	return &cp
}

func (s *store) listWorkflows() []WorkflowRule {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]WorkflowRule, 0, len(s.workflows))
	for _, wf := range s.workflows {
		out = append(out, *wf)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UpdatedAt > out[j].UpdatedAt })
	return out
}

func (s *store) loadWorkflowRuns() {
	b, err := os.ReadFile(s.workflowRunsFile())
	if err != nil {
		return
	}
	var list []*WorkflowRun
	if json.Unmarshal(b, &list) == nil {
		for _, r := range list {
			if r == nil {
				continue
			}
			if r.Status == "running" {
				r.Status = "stopped"
				r.Error = "插件重启，工作流已终止"
				r.EndedAt = time.Now().UnixMilli()
			}
			s.wfRuns = append(s.wfRuns, r)
		}
	}
}

func (s *store) saveWorkflowRunsLocked() {
	if len(s.wfRuns) > 100 {
		s.wfRuns = s.wfRuns[:100]
	}
	s.writeJSON(s.workflowRunsFile(), s.wfRuns)
}

func (s *store) addWorkflowRun(r *WorkflowRun) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *r
	s.wfRuns = append([]*WorkflowRun{&cp}, s.wfRuns...)
	s.saveWorkflowRunsLocked()
}

func (s *store) updateWorkflowStep(runID string, idx int, fn func(*WorkflowStepResult)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.wfRuns {
		if r.ID == runID && idx >= 0 && idx < len(r.Steps) {
			fn(&r.Steps[idx])
			s.saveWorkflowRunsLocked()
			return
		}
	}
}

func (s *store) finishWorkflowRun(runID, status, errMsg string, endedAt int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.wfRuns {
		if r.ID == runID {
			r.Status = status
			r.Error = errMsg
			r.EndedAt = endedAt
			s.saveWorkflowRunsLocked()
			return
		}
	}
}

func (s *store) listWorkflowRuns() []WorkflowRun {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]WorkflowRun, 0, len(s.wfRuns))
	for _, r := range s.wfRuns {
		out = append(out, *r)
	}
	return out
}

func (s *store) clearFinishedWorkflowRuns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keep []*WorkflowRun
	removed := 0
	for _, r := range s.wfRuns {
		if r.Status == "running" {
			keep = append(keep, r)
		} else {
			removed++
		}
	}
	s.wfRuns = keep
	s.saveWorkflowRunsLocked()
	return removed
}

func (s *store) loadWorkflowCircuits() {
	b, err := os.ReadFile(s.circuitsFile())
	if err != nil {
		return
	}
	var m map[string]*CircuitState
	if json.Unmarshal(b, &m) == nil && m != nil {
		s.wfCircuits = m
	}
}

func (s *store) getCircuit(key string) CircuitState {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c := s.wfCircuits[key]; c != nil {
		return *c
	}
	return CircuitState{Key: key}
}

func (s *store) touchCircuitRun(key, wfID, agentID, agentName string, nowMs int64, slot string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.wfCircuits[key]
	if c == nil {
		c = &CircuitState{Key: key, WorkflowID: wfID, AgentID: agentID}
		s.wfCircuits[key] = c
	}
	c.AgentName = agentName
	c.LastRunAt = nowMs
	if slot != "" {
		c.LastSlot = slot
	}
	s.writeJSON(s.circuitsFile(), s.wfCircuits)
}

func (s *store) recordCircuitSuccess(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c := s.wfCircuits[key]; c != nil {
		c.ConsecutiveFails = 0
		c.Tripped = false
		c.TrippedAt = 0
		c.LastError = ""
		s.writeJSON(s.circuitsFile(), s.wfCircuits)
	}
}

func (s *store) recordCircuitFailure(key, wfID, agentID, agentName string, maxRetries int, errMsg string, nowMs int64) CircuitState {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.wfCircuits[key]
	if c == nil {
		c = &CircuitState{Key: key, WorkflowID: wfID, AgentID: agentID}
		s.wfCircuits[key] = c
	}
	c.AgentName = agentName
	c.ConsecutiveFails++
	c.LastError = errMsg
	if maxRetries > 0 && c.ConsecutiveFails >= maxRetries {
		c.Tripped = true
		c.TrippedAt = nowMs
	}
	s.writeJSON(s.circuitsFile(), s.wfCircuits)
	return *c
}

func (s *store) clearCircuitIfTrippedOrFailed(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.wfCircuits[key]
	if c == nil || (!c.Tripped && c.ConsecutiveFails == 0) {
		return false
	}
	c.ConsecutiveFails = 0
	c.Tripped = false
	c.TrippedAt = 0
	c.LastError = ""
	s.writeJSON(s.circuitsFile(), s.wfCircuits)
	return true
}

func (s *store) resetCircuit(wfID, agentID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for ck, c := range s.wfCircuits {
		if (wfID == "" || c.WorkflowID == wfID) && (agentID == "" || c.AgentID == agentID) {
			delete(s.wfCircuits, ck)
			n++
		}
	}
	if n > 0 {
		s.writeJSON(s.circuitsFile(), s.wfCircuits)
	}
	return n
}

func (s *store) listCircuits() []CircuitState {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]CircuitState, 0, len(s.wfCircuits))
	for _, c := range s.wfCircuits {
		out = append(out, *c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].LastRunAt > out[j].LastRunAt })
	return out
}

func (s *store) loadRadarBindings() {
	b, err := os.ReadFile(s.radarBindingsFile())
	if err != nil {
		return
	}
	var m map[string]string
	if json.Unmarshal(b, &m) == nil && m != nil {
		s.radarBinds = m
	}
}

func (s *store) getRadarBindings() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make(map[string]string, len(s.radarBinds))
	for k, v := range s.radarBinds {
		cp[k] = v
	}
	return cp
}

func (s *store) saveRadarBindings(m map[string]string) map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	clean := map[string]string{}
	for k, v := range m {
		rk := strings.TrimSpace(k)
		av := strings.TrimSpace(v)
		if rk != "" && av != "" {
			clean[rk] = av
		}
	}
	s.radarBinds = clean
	s.writeJSON(s.radarBindingsFile(), clean)
	return clean
}
