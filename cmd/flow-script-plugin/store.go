package main

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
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
	LastSeen int64  `json:"lastSeen"`
	Online   bool   `json:"online"`
}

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
	notifyCh    chan struct{}
}

func newStore(dir string) (*store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	s := &store{
		dir:      dir,
		flows:    map[string]*FlowItem{},
		runners:  map[string]*RunnerInfo{},
		notifyCh: make(chan struct{}, 1),
	}
	s.loadSecrets()
	s.loadFlows()
	s.loadJobs()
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

func (s *store) secretsFile() string { return filepath.Join(s.dir, "secrets.json") }
func (s *store) flowsFile() string   { return filepath.Join(s.dir, "flows.json") }
func (s *store) jobsFile() string    { return filepath.Join(s.dir, "jobs.json") }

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

func (s *store) touchRunner(id, name, hostname string) {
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
		LastSeen: time.Now().UnixMilli(),
		Online:   true,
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

func (s *store) claimPending(runnerID, runnerName string) ([]ClaimedJob, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UnixMilli()
	var claimed []ClaimedJob
	var stopIDs []string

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
		} else if j.Status == "running" && j.StopRequested && (j.RunnerID == "" || j.RunnerID == runnerID) {
			stopIDs = append(stopIDs, j.ID)
		}
	}
	if len(claimed) > 0 {
		s.saveJobsLocked()
	}
	return claimed, stopIDs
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
