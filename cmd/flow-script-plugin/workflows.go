package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/JIEEE-29/FlowScriptPackage/sdk/kernel"
)

type pcState struct {
	Label      string  `json:"label"`
	Tone       string  `json:"tone,omitempty"`
	Detail     string  `json:"detail,omitempty"`
	Rule       string  `json:"rule,omitempty"`
	Confidence float64 `json:"confidence,omitempty"`
	Since      int64   `json:"since,omitempty"`
	UpdatedAt  int64   `json:"updatedAt,omitempty"`
}

type radarInstanceView struct {
	ID                 string `json:"id"`
	NodeID             string `json:"nodeId,omitempty"`
	Name               string `json:"name"`
	DesiredState       string `json:"desiredState,omitempty"`
	ReportedState      string `json:"reportedState,omitempty"`
	ReportedMessage    string `json:"reportedMessage,omitempty"`
	GameState          string `json:"gameState,omitempty"`
	DataSilenceSeconds int    `json:"dataSilenceSeconds,omitempty"`
	CommandStatus      string `json:"commandStatus,omitempty"`
	CommandError       string `json:"commandError,omitempty"`
	BoundAgentID       string `json:"boundAgentId,omitempty"`
	BoundAgentName     string `json:"boundAgentName,omitempty"`
	BoundAuto          bool   `json:"boundAuto,omitempty"`
}

type TriggerCondition struct {
	Field string `json:"field"`
	Op    string `json:"op"` // eq | neq | contains | not_contains | in | gt | gte | lt | lte | not_empty | is_empty
	Value string `json:"value,omitempty"`
}

type WorkflowTrigger struct {
	Type            string             `json:"type"` // radar_state | flylan_label | schedule
	Preset          string             `json:"preset,omitempty"`
	Conditions      []TriggerCondition `json:"conditions,omitempty"`
	ScheduleMode    string             `json:"scheduleMode,omitempty"` // daily | interval
	ScheduleTime    string             `json:"scheduleTime,omitempty"` // HH:MM
	IntervalMinutes int                `json:"intervalMinutes,omitempty"`
}

type WorkflowPolicy struct {
	HoldSeconds        int      `json:"holdSeconds"`
	CooldownSeconds    int      `json:"cooldownSeconds"`
	MaxRetries         int      `json:"maxRetries"` // 0 = unlimited
	TargetMode         string   `json:"targetMode"` // all | selected
	AgentIDs           []string `json:"agentIds,omitempty"`
	SkipWhenControlled bool     `json:"skipWhenControlled"`
	SkipWhenBusy       bool     `json:"skipWhenBusy"`
	NotifyOnFailure    bool     `json:"notifyOnFailure"`
}

type StepCondition struct {
	Source string `json:"source"` // prev | vars | trigger
	Key    string `json:"key"`
	Op     string `json:"op"`
	Value  string `json:"value,omitempty"`
}

type WorkflowStep struct {
	ID             string            `json:"id"`
	Name           string            `json:"name"`
	FlowID         string            `json:"flowId"`
	Vars           map[string]string `json:"vars,omitempty"`
	TimeoutSeconds int               `json:"timeoutSeconds,omitempty"`
	RunIf          []StepCondition   `json:"runIf,omitempty"`
	OnError        string            `json:"onError,omitempty"` // fail | continue
}

type WorkflowRule struct {
	ID          string          `json:"id"`
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Enabled     bool            `json:"enabled"`
	Trigger     WorkflowTrigger `json:"trigger"`
	Policy      WorkflowPolicy  `json:"policy"`
	Steps       []WorkflowStep  `json:"steps"`
	UpdatedAt   int64           `json:"updatedAt"`
}

type WorkflowStepResult struct {
	StepID     string         `json:"stepId"`
	Name       string         `json:"name"`
	FlowID     string         `json:"flowId"`
	FlowName   string         `json:"flowName,omitempty"`
	JobID      string         `json:"jobId,omitempty"`
	Status     string         `json:"status"` // pending | running | completed | skipped | error | stopped
	SkipReason string         `json:"skipReason,omitempty"`
	Error      string         `json:"error,omitempty"`
	VarsOut    map[string]any `json:"varsOut,omitempty"`
	StartedAt  int64          `json:"startedAt,omitempty"`
	EndedAt    int64          `json:"endedAt,omitempty"`
}

type WorkflowRun struct {
	ID             string               `json:"id"`
	WorkflowID     string               `json:"workflowId"`
	WorkflowName   string               `json:"workflowName"`
	AgentID        string               `json:"agentId"`
	AgentName      string               `json:"agentName"`
	RadarID        string               `json:"radarId,omitempty"`
	RadarName      string               `json:"radarName,omitempty"`
	TriggerSource  string               `json:"triggerSource"`
	TriggerSummary string               `json:"triggerSummary,omitempty"`
	Manual         bool                 `json:"manual,omitempty"`
	Status         string               `json:"status"` // running | completed | error | stopped
	Error          string               `json:"error,omitempty"`
	Steps          []WorkflowStepResult `json:"steps"`
	CreatedAt      int64                `json:"createdAt"`
	EndedAt        int64                `json:"endedAt,omitempty"`
}

type CircuitState struct {
	Key              string `json:"key"` // workflowId + ":" + agentId
	WorkflowID       string `json:"workflowId"`
	AgentID          string `json:"agentId"`
	AgentName        string `json:"agentName,omitempty"`
	ConsecutiveFails int    `json:"consecutiveFails"`
	Tripped          bool   `json:"tripped"`
	TrippedAt        int64  `json:"trippedAt,omitempty"`
	LastRunAt        int64  `json:"lastRunAt,omitempty"`
	LastError        string `json:"lastError,omitempty"`
	LastSlot         string `json:"lastSlot,omitempty"` // for daily schedule dedupe
}

type workflowEngine struct {
	w *worker

	mu           sync.Mutex
	matchSince   map[string]int64 // key: wfId:agentId -> unix ms when trigger first matched continuously
	normalSince  map[string]int64 // key: wfId:agentId -> unix ms when trigger returned normal
	activeByPC   map[string]string // agentId -> runId
	now          func() time.Time
	notifyFn     func(ctx context.Context, msg kernel.Message, ring *kernel.Ring)
	resolveMsgFn func(ctx context.Context, key string)
}

func newWorkflowEngine(w *worker) *workflowEngine {
	return &workflowEngine{
		w:           w,
		matchSince:  map[string]int64{},
		normalSince: map[string]int64{},
		activeByPC:  map[string]string{},
		now:         time.Now,
		notifyFn: func(ctx context.Context, msg kernel.Message, ring *kernel.Ring) {
			nctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := kernel.PublishMessages(nctx, msg); err != nil {
				log.Printf("workflow publish message: %v", err)
			}
			if ring != nil {
				if _, err := kernel.RingSound(nctx, *ring); err != nil {
					log.Printf("workflow ring sound: %v", err)
				}
			}
		},
		resolveMsgFn: func(ctx context.Context, key string) {
			rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_ = kernel.ResolveMessages(rctx, key)
		},
	}
}

func (e *workflowEngine) start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(3 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				e.evaluateOnce(ctx)
			}
		}
	}()
}

var wfTplRe = regexp.MustCompile(`\{\{\s*([a-zA-Z0-9_.\p{Han}]+)\s*\}\}`)

func evalCondition(actual, op, expected string) bool {
	a := strings.TrimSpace(actual)
	b := strings.TrimSpace(expected)
	switch strings.ToLower(strings.TrimSpace(op)) {
	case "", "eq", "==":
		return strings.EqualFold(a, b)
	case "neq", "!=":
		return !strings.EqualFold(a, b)
	case "contains":
		return b != "" && strings.Contains(strings.ToLower(a), strings.ToLower(b))
	case "not_contains":
		return b == "" || !strings.Contains(strings.ToLower(a), strings.ToLower(b))
	case "in":
		for _, item := range strings.Split(b, ",") {
			if t := strings.TrimSpace(item); t != "" && strings.EqualFold(a, t) {
				return true
			}
		}
		return false
	case "not_empty":
		return a != ""
	case "is_empty":
		return a == ""
	case "gt", ">", "gte", ">=", "lt", "<", "lte", "<=":
		af, err1 := strconv.ParseFloat(a, 64)
		bf, err2 := strconv.ParseFloat(b, 64)
		if err1 != nil || err2 != nil {
			return false
		}
		switch strings.ToLower(strings.TrimSpace(op)) {
		case "gt", ">":
			return af > bf
		case "gte", ">=":
			return af >= bf
		case "lt", "<":
			return af < bf
		case "lte", "<=":
			return af <= bf
		}
	}
	return false
}

func evalTriggerConditions(conds []TriggerCondition, fields map[string]string) bool {
	if len(conds) == 0 {
		return false
	}
	for _, c := range conds {
		val := fields[strings.TrimSpace(c.Field)]
		if !evalCondition(val, c.Op, c.Value) {
			return false
		}
	}
	return true
}

func evalStepConditions(conds []StepCondition, triggerCtx, prevVars, allVars map[string]string) (bool, string) {
	for _, c := range conds {
		src := strings.ToLower(strings.TrimSpace(c.Source))
		key := strings.TrimSpace(c.Key)
		if key == "" {
			continue
		}
		var actual string
		switch src {
		case "trigger":
			actual = triggerCtx[key]
		case "vars":
			actual = allVars[key]
		default: // "prev"
			actual = prevVars[key]
		}
		if !evalCondition(actual, c.Op, c.Value) {
			return false, fmt.Sprintf("前置条件不满足：%s.%s（当前=%q）%s %q", src, key, actual, c.Op, c.Value)
		}
	}
	return true, ""
}

func renderWorkflowVars(tpl map[string]string, triggerCtx, prevVars, allVars map[string]string) map[string]string {
	out := map[string]string{}
	for k, raw := range tpl {
		val := wfTplRe.ReplaceAllStringFunc(raw, func(match string) string {
			sub := wfTplRe.FindStringSubmatch(match)
			if len(sub) < 2 {
				return match
			}
			expr := sub[1]
			if strings.HasPrefix(expr, "trigger.") {
				return triggerCtx[strings.TrimPrefix(expr, "trigger.")]
			}
			if strings.HasPrefix(expr, "prev.") {
				return prevVars[strings.TrimPrefix(expr, "prev.")]
			}
			if v, ok := allVars[expr]; ok {
				return v
			}
			if v, ok := triggerCtx[expr]; ok {
				return v
			}
			return ""
		})
		out[k] = val
	}
	return out
}

func radarFields(r radarInstanceView) map[string]string {
	return map[string]string{
		"id":                 r.ID,
		"name":               r.Name,
		"desiredState":       r.DesiredState,
		"reportedState":      r.ReportedState,
		"reportedMessage":    r.ReportedMessage,
		"gameState":          r.GameState,
		"dataSilenceSeconds": strconv.Itoa(r.DataSilenceSeconds),
		"commandStatus":      r.CommandStatus,
		"commandError":       r.CommandError,
	}
}

func pcStateFields(a flyLanAgent) map[string]string {
	disp := strings.TrimSpace(a.Alias)
	if disp == "" {
		disp = a.Name
	}
	m := map[string]string{
		"id":    a.ID,
		"name":  disp,
		"label": "",
		"tone":  "",
		"detail": "",
		"rule":  "",
		"confidence": "0",
	}
	if a.State != nil {
		m["label"] = a.State.Label
		m["tone"] = a.State.Tone
		m["detail"] = a.State.Detail
		m["rule"] = a.State.Rule
		m["confidence"] = fmt.Sprintf("%.2f", a.State.Confidence)
	}
	return m
}

func agentDisplayName(a flyLanAgent) string {
	if s := strings.TrimSpace(a.Alias); s != "" {
		return s
	}
	if s := strings.TrimSpace(a.Name); s != "" {
		return s
	}
	return a.ID
}

func resolveRadarAgent(r radarInstanceView, agents []flyLanAgent, bindings map[string]string) (*flyLanAgent, bool) {
	byID := make(map[string]*flyLanAgent, len(agents))
	for i := range agents {
		byID[agents[i].ID] = &agents[i]
	}
	if explicit := strings.TrimSpace(bindings[r.ID]); explicit != "" {
		if a := byID[explicit]; a != nil {
			return a, false
		}
		return nil, false
	}
	rname := strings.TrimSpace(r.Name)
	if rname == "" {
		return nil, false
	}
	for i := range agents {
		if strings.EqualFold(strings.TrimSpace(agents[i].Alias), rname) {
			return &agents[i], true
		}
	}
	for i := range agents {
		if strings.EqualFold(strings.TrimSpace(agents[i].Name), rname) {
			return &agents[i], true
		}
	}
	return nil, false
}

func (e *workflowEngine) activeExecutorID() string {
	ex := e.w.store.getExecutor()
	if ex.AgentID != "" && ex.Status != "stopped" {
		return ex.AgentID
	}
	return ""
}

func workflowAllowsAgent(wf WorkflowRule, agentID, execID string) bool {
	if agentID == "" || (execID != "" && agentID == execID) {
		return false
	}
	if wf.Policy.TargetMode == "selected" {
		for _, id := range wf.Policy.AgentIDs {
			if id == agentID {
				return true
			}
		}
		return false
	}
	return true
}

func (e *workflowEngine) evaluateOnce(ctx context.Context) {
	rules := e.w.store.listWorkflows()
	needEval := false
	needRadar := false
	for _, wf := range rules {
		if wf.Enabled && len(wf.Steps) > 0 {
			needEval = true
			if wf.Trigger.Type == "radar_state" {
				needRadar = true
			}
		}
	}
	if !needEval {
		return
	}

	// Don't fire workflows when no runner is online to avoid piling up stale queued runs.
	if !e.w.store.hasOnlineRunner() {
		return
	}

	agents, controlling, err := e.w.fetchFlyLanAgents(ctx)
	if err != nil || len(agents) == 0 {
		return
	}
	ctrlSet := map[string]bool{}
	for _, cid := range controlling {
		ctrlSet[cid] = true
	}

	var radars []radarInstanceView
	if needRadar {
		rlist, ok := e.w.fetchRadarInstances(ctx)
		if ok {
			radars = rlist
		}
	}
	bindings := e.w.store.getRadarBindings()
	execID := e.activeExecutorID()
	now := e.now()
	nowMs := now.UnixMilli()

	for _, wf := range rules {
		if !wf.Enabled || len(wf.Steps) == 0 {
			continue
		}
		switch wf.Trigger.Type {
		case "radar_state":
			if len(radars) == 0 {
				continue
			}
			for _, r := range radars {
				agent, _ := resolveRadarAgent(r, agents, bindings)
				if agent == nil || !agent.Online || !agent.Control {
					continue
				}
				if !workflowAllowsAgent(wf, agent.ID, execID) {
					continue
				}
				fields := radarFields(r)
				matched := evalTriggerConditions(wf.Trigger.Conditions, fields)
				summary := fmt.Sprintf("雷达「%s」状态=%s / 对局=%s / 无数据=%ds", r.Name, r.ReportedState, r.GameState, r.DataSilenceSeconds)
				e.handleConditionState(ctx, wf, *agent, &r, fields, matched, summary, nowMs, ctrlSet)
			}

		case "flylan_label":
			for _, agent := range agents {
				if !agent.Online || !agent.Control {
					continue
				}
				if !workflowAllowsAgent(wf, agent.ID, execID) {
					continue
				}
				fields := pcStateFields(agent)
				matched := evalTriggerConditions(wf.Trigger.Conditions, fields)
				lbl := ""
				if agent.State != nil {
					lbl = agent.State.Label
				}
				summary := fmt.Sprintf("电脑「%s」屏幕标签=%s", agentDisplayName(agent), lbl)
				e.handleConditionState(ctx, wf, agent, nil, fields, matched, summary, nowMs, ctrlSet)
			}

		case "schedule":
			for _, agent := range agents {
				if !agent.Online || !agent.Control {
					continue
				}
				if !workflowAllowsAgent(wf, agent.ID, execID) {
					continue
				}
				e.handleSchedule(ctx, wf, agent, now, ctrlSet)
			}
		}
	}
}

func (e *workflowEngine) handleConditionState(
	ctx context.Context,
	wf WorkflowRule,
	agent flyLanAgent,
	radar *radarInstanceView,
	fields map[string]string,
	matched bool,
	summary string,
	nowMs int64,
	ctrlSet map[string]bool,
) {
	ck := wf.ID + ":" + agent.ID

	e.mu.Lock()
	if !matched {
		delete(e.matchSince, ck)
		if _, ok := e.normalSince[ck]; !ok {
			e.normalSince[ck] = nowMs
		}
		normalFor := nowMs - e.normalSince[ck]
		e.mu.Unlock()
		// After 10s back in normal state, auto-clear circuit breaker & open failure alerts!
		if normalFor >= 10_000 {
			if e.w.store.clearCircuitIfTrippedOrFailed(ck) && e.resolveMsgFn != nil {
				go e.resolveMsgFn(context.Background(), "workflow_fail:"+ck)
			}
		}
		return
	}

	delete(e.normalSince, ck)
	since, ok := e.matchSince[ck]
	if !ok {
		e.matchSince[ck] = nowMs
		since = nowMs
	}
	_, alreadyRunning := e.activeByPC[agent.ID]
	e.mu.Unlock()

	holdMs := int64(wf.Policy.HoldSeconds) * 1000
	if holdMs > 0 && (nowMs-since) < holdMs {
		return
	}
	if alreadyRunning {
		return
	}
	if wf.Policy.SkipWhenControlled && ctrlSet[agent.ID] {
		return
	}
	if wf.Policy.SkipWhenBusy && e.w.store.agentHasActiveJob(agent.ID) {
		return
	}

	cs := e.w.store.getCircuit(ck)
	if cs.Tripped {
		return
	}
	coolMs := int64(wf.Policy.CooldownSeconds) * 1000
	if coolMs > 0 && cs.LastRunAt > 0 && (nowMs-cs.LastRunAt) < coolMs {
		return
	}

	e.launchRun(ctx, wf, agent, radar, fields, summary, false, "")
}

func (e *workflowEngine) handleSchedule(ctx context.Context, wf WorkflowRule, agent flyLanAgent, now time.Time, ctrlSet map[string]bool) {
	ck := wf.ID + ":" + agent.ID
	nowMs := now.UnixMilli()
	cs := e.w.store.getCircuit(ck)
	if cs.Tripped {
		return
	}
	slot := ""
	if wf.Trigger.ScheduleMode == "interval" {
		mins := wf.Trigger.IntervalMinutes
		if mins < 1 {
			return
		}
		if cs.LastRunAt > 0 && (nowMs-cs.LastRunAt) < int64(mins)*60_000 {
			return
		}
		slot = fmt.Sprintf("interval:%d", nowMs/60_000)
	} else {
		hhmm := strings.TrimSpace(wf.Trigger.ScheduleTime)
		if len(hhmm) != 5 || hhmm[2] != ':' {
			return
		}
		if now.Format("15:04") != hhmm {
			return
		}
		slot = now.Format("2006-01-02") + " " + hhmm
		if cs.LastSlot == slot {
			return
		}
	}

	e.mu.Lock()
	_, alreadyRunning := e.activeByPC[agent.ID]
	e.mu.Unlock()
	if alreadyRunning {
		return
	}
	if wf.Policy.SkipWhenControlled && ctrlSet[agent.ID] {
		return
	}
	if wf.Policy.SkipWhenBusy && e.w.store.agentHasActiveJob(agent.ID) {
		return
	}
	summary := "定时触发（" + slot + "）"
	e.launchRun(ctx, wf, agent, nil, map[string]string{"schedule": slot}, summary, false, slot)
}

func (e *workflowEngine) launchRun(
	ctx context.Context,
	wf WorkflowRule,
	agent flyLanAgent,
	radar *radarInstanceView,
	triggerFields map[string]string,
	summary string,
	manual bool,
	scheduleSlot string,
) (*WorkflowRun, error) {
	e.mu.Lock()
	if _, busy := e.activeByPC[agent.ID]; busy {
		e.mu.Unlock()
		return nil, errors.New("目标电脑当前已有工作流正在执行")
	}
	runID := "wfr_" + randomHex(6)
	e.activeByPC[agent.ID] = runID
	e.mu.Unlock()

	nowMs := e.now().UnixMilli()
	steps := make([]WorkflowStepResult, 0, len(wf.Steps))
	for _, st := range wf.Steps {
		fname := st.FlowID
		if f := e.w.store.getFlow(st.FlowID); f != nil {
			fname = f.Name
		}
		steps = append(steps, WorkflowStepResult{
			StepID:   st.ID,
			Name:     st.Name,
			FlowID:   st.FlowID,
			FlowName: fname,
			Status:   "pending",
		})
	}
	dispName := agentDisplayName(agent)
	run := &WorkflowRun{
		ID:             runID,
		WorkflowID:     wf.ID,
		WorkflowName:   wf.Name,
		AgentID:        agent.ID,
		AgentName:      dispName,
		TriggerSource:  wf.Trigger.Type,
		TriggerSummary: summary,
		Manual:         manual,
		Status:         "running",
		Steps:          steps,
		CreatedAt:      nowMs,
	}
	if radar != nil {
		run.RadarID = radar.ID
		run.RadarName = radar.Name
	}
	e.w.store.addWorkflowRun(run)

	ck := wf.ID + ":" + agent.ID
	if !manual {
		e.w.store.touchCircuitRun(ck, wf.ID, agent.ID, dispName, nowMs, scheduleSlot)
	}

	trigCtx := map[string]string{
		"pc":         dispName,
		"agentId":    agent.ID,
		"workflow":   wf.Name,
		"summary":    summary,
		"source":     wf.Trigger.Type,
	}
	if radar != nil {
		trigCtx["radar"] = radar.Name
		trigCtx["radarId"] = radar.ID
	}
	for k, v := range triggerFields {
		trigCtx[k] = v
	}

	go e.runPipeline(context.Background(), wf, runID, agent, dispName, trigCtx, manual)
	cp := *run
	return &cp, nil
}

func (e *workflowEngine) runPipeline(
	ctx context.Context,
	wf WorkflowRule,
	runID string,
	agent flyLanAgent,
	dispName string,
	trigCtx map[string]string,
	manual bool,
) {
	defer func() {
		e.mu.Lock()
		if e.activeByPC[agent.ID] == runID {
			delete(e.activeByPC, agent.ID)
		}
		e.mu.Unlock()
	}()

	prevVars := map[string]string{}
	allVars := map[string]string{}
	finalStatus := "completed"
	finalErr := ""

	for idx, step := range wf.Steps {
		if ok, reason := evalStepConditions(step.RunIf, trigCtx, prevVars, allVars); !ok {
			nowMs := e.now().UnixMilli()
			e.w.store.updateWorkflowStep(runID, idx, func(sr *WorkflowStepResult) {
				sr.Status = "skipped"
				sr.SkipReason = reason
				sr.StartedAt = nowMs
				sr.EndedAt = nowMs
			})
			prevVars["status"] = "skipped"
			continue
		}

		vars := renderWorkflowVars(step.Vars, trigCtx, prevVars, allVars)
		job, err := e.w.store.enqueueSingleWorkflowJob(step.FlowID, agent.ID, dispName, vars, runID)
		if err != nil {
			nowMs := e.now().UnixMilli()
			e.w.store.updateWorkflowStep(runID, idx, func(sr *WorkflowStepResult) {
				sr.Status = "error"
				sr.Error = err.Error()
				sr.StartedAt = nowMs
				sr.EndedAt = nowMs
			})
			prevVars = map[string]string{"status": "error", "error": err.Error()}
			if step.OnError != "continue" {
				finalStatus = "error"
				finalErr = fmt.Sprintf("步骤「%s」入队失败：%s", step.Name, err.Error())
				break
			}
			continue
		}

		startMs := e.now().UnixMilli()
		e.w.store.updateWorkflowStep(runID, idx, func(sr *WorkflowStepResult) {
			sr.Status = "running"
			sr.JobID = job.ID
			sr.StartedAt = startMs
		})

		timeoutSec := step.TimeoutSeconds
		if timeoutSec <= 0 {
			timeoutSec = 180
		}
		doneJob, timedOut := e.waitForJob(ctx, job.ID, time.Duration(timeoutSec)*time.Second)
		endMs := e.now().UnixMilli()

		if timedOut {
			e.w.store.requestStop(job.ID)
			e.w.store.updateWorkflowStep(runID, idx, func(sr *WorkflowStepResult) {
				sr.Status = "error"
				sr.Error = fmt.Sprintf("执行超过 %d 秒超时已终止", timeoutSec)
				sr.EndedAt = endMs
			})
			prevVars = map[string]string{"status": "error", "error": "timeout"}
			if step.OnError != "continue" {
				finalStatus = "error"
				finalErr = fmt.Sprintf("步骤「%s」超时（>%ds）", step.Name, timeoutSec)
				break
			}
			continue
		}

		nextPrev := map[string]string{"status": doneJob.Status, "error": doneJob.Error}
		for k, v := range doneJob.VarsOut {
			sv := fmt.Sprint(v)
			nextPrev[k] = sv
			allVars[k] = sv
		}
		prevVars = nextPrev

		e.w.store.updateWorkflowStep(runID, idx, func(sr *WorkflowStepResult) {
			sr.Status = doneJob.Status
			sr.Error = doneJob.Error
			sr.VarsOut = doneJob.VarsOut
			sr.EndedAt = endMs
		})

		if doneJob.Status == "stopped" {
			finalStatus = "stopped"
			finalErr = "任务已被手动停止"
			break
		}
		if doneJob.Status == "error" && step.OnError != "continue" {
			finalStatus = "error"
			finalErr = fmt.Sprintf("步骤「%s」执行出错：%s", step.Name, doneJob.Error)
			break
		}
	}

	e.w.store.finishWorkflowRun(runID, finalStatus, finalErr, e.now().UnixMilli())

	ck := wf.ID + ":" + agent.ID
	if finalStatus == "completed" {
		if !manual {
			e.w.store.recordCircuitSuccess(ck)
			if e.resolveMsgFn != nil {
				e.resolveMsgFn(ctx, "workflow_fail:"+ck)
			}
		}
		return
	}

	if finalStatus == "error" {
		tripped := false
		fails := 0
		if !manual {
			cs := e.w.store.recordCircuitFailure(ck, wf.ID, agent.ID, dispName, wf.Policy.MaxRetries, finalErr, e.now().UnixMilli())
			tripped = cs.Tripped
			fails = cs.ConsecutiveFails
		}
		if wf.Policy.NotifyOnFailure && e.notifyFn != nil {
			title := fmt.Sprintf("工作流「%s」修复失败（%s）", wf.Name, dispName)
			body := finalErr
			if tripped {
				title = fmt.Sprintf("工作流「%s」触发熔断（%s）", wf.Name, dispName)
				body = fmt.Sprintf("连续失败 %d 次已暂停自动修复，请人工介入。最后错误：%s", fails, finalErr)
			}
			msg := kernel.Message{
				Key:   "workflow_fail:" + ck,
				Kind:  "workflow_failed",
				Level: "error",
				Title: title,
				Body:  body,
				Link:  "/plugins/flow.script",
			}
			ring := &kernel.Ring{
				Event:      "workflow_failed",
				Key:        runID,
				Subject:    "workflow:" + ck,
				Title:      wf.Name,
				Detail:     dispName + " · " + finalErr,
				OccurredAt: e.now(),
			}
			e.notifyFn(ctx, msg, ring)
		}
	}
}

func (e *workflowEngine) waitForJob(ctx context.Context, jobID string, timeout time.Duration) (*JobItem, bool) {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		if j := e.w.store.getJob(jobID); j != nil {
			if j.Status == "completed" || j.Status == "error" || j.Status == "stopped" {
				return j, false
			}
		} else {
			return &JobItem{ID: jobID, Status: "error", Error: "任务记录丢失"}, false
		}
		select {
		case <-ctx.Done():
			return &JobItem{ID: jobID, Status: "stopped", Error: "插件退出"}, false
		case <-deadline.C:
			return nil, true
		case <-ticker.C:
		}
	}
}

func normalizeWorkflowRule(in WorkflowRule) (WorkflowRule, error) {
	in.Name = strings.TrimSpace(in.Name)
	if in.Name == "" {
		return in, errors.New("工作流名称不能为空")
	}
	switch in.Trigger.Type {
	case "radar_state", "flylan_label", "schedule":
	default:
		return in, errors.New("无效的触发类型")
	}
	if in.Trigger.Type != "schedule" && len(in.Trigger.Conditions) == 0 {
		return in, errors.New("请至少配置 1 条触发条件")
	}
	if len(in.Steps) == 0 {
		return in, errors.New("请至少添加 1 个执行步骤")
	}
	if in.Policy.HoldSeconds < 0 {
		in.Policy.HoldSeconds = 0
	}
	if in.Policy.HoldSeconds > 3600 {
		in.Policy.HoldSeconds = 3600
	}
	if in.Policy.CooldownSeconds < 0 {
		in.Policy.CooldownSeconds = 0
	}
	if in.Policy.CooldownSeconds > 86400 {
		in.Policy.CooldownSeconds = 86400
	}
	if in.Policy.MaxRetries < 0 {
		in.Policy.MaxRetries = 0
	}
	if in.Policy.MaxRetries > 50 {
		in.Policy.MaxRetries = 50
	}
	if in.Policy.TargetMode != "selected" {
		in.Policy.TargetMode = "all"
	}
	for i := range in.Steps {
		st := &in.Steps[i]
		if strings.TrimSpace(st.ID) == "" {
			st.ID = fmt.Sprintf("step_%d", i+1)
		}
		if strings.TrimSpace(st.FlowID) == "" {
			return in, fmt.Errorf("第 %d 步未选择要执行的流程", i+1)
		}
		if strings.TrimSpace(st.Name) == "" {
			st.Name = fmt.Sprintf("步骤 %d", i+1)
		}
		if st.TimeoutSeconds <= 0 {
			st.TimeoutSeconds = 180
		}
		if st.TimeoutSeconds > 3600 {
			st.TimeoutSeconds = 3600
		}
		if st.OnError != "continue" {
			st.OnError = "fail"
		}
	}
	return in, nil
}
