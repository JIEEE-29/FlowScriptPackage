package main

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/JIEEE-29/FlowScriptPackage/sdk/kernel"
)

func TestWorkflowRadarTriggerPipelineAndGuards(t *testing.T) {
	w, err := newWorker(t.TempDir())
	if err != nil {
		t.Fatalf("newWorker: %v", err)
	}

	curTime := time.Date(2026, 12, 31, 20, 30, 0, 0, time.Local)
	var timeMu sync.Mutex
	w.wf.now = func() time.Time {
		timeMu.Lock()
		defer timeMu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		timeMu.Lock()
		curTime = curTime.Add(d)
		timeMu.Unlock()
	}

	var mu sync.Mutex
	controlling := []string{}
	radarState := "error"
	radarSilence := 90
	var notified []kernel.Message
	var rung []kernel.Ring

	w.wf.notifyFn = func(ctx context.Context, msg kernel.Message, ring *kernel.Ring) {
		mu.Lock()
		defer mu.Unlock()
		notified = append(notified, msg)
		if ring != nil {
			rung = append(rung, *ring)
		}
	}
	w.wf.resolveMsgFn = func(ctx context.Context, key string) {}

	w.callPlugin = func(ctx context.Context, pluginID, method string, payload json.RawMessage) (json.RawMessage, error) {
		mu.Lock()
		ctrl := append([]string(nil), controlling...)
		rState := radarState
		rSil := radarSilence
		mu.Unlock()
		if pluginID == "fly.lan" && method == "agent.list" {
			return json.Marshal(map[string]any{
				"agents": []map[string]any{
					{"id": "pc-05", "name": "DESKTOP-05", "alias": "05", "online": true, "control": true},
					{"id": "pc-exec", "name": "DESKTOP-EXEC", "alias": "04服务器", "online": true, "control": true},
				},
				"controlling": ctrl,
			})
		}
		if pluginID == "radar.instances" && method == "instances.list" {
			return json.Marshal(map[string]any{
				"items": []map[string]any{
					{
						"id":                 "inst-05",
						"name":               "05",
						"desiredState":       "running",
						"reportedState":      rState,
						"gameState":          "waiting",
						"dataSilenceSeconds": rSil,
					},
				},
			})
		}
		return json.RawMessage(`{"ok":true}`), nil
	}

	// Mark a runner online so workflow engine is allowed to dispatch
	w.store.touchRunner("r1", "04服务器", "DESKTOP-EXEC", "1.4.0")

	// Create 2 flows: check_crash and restart_radar
	saveFlow := func(name string) string {
		raw, err := w.Invoke(context.Background(), "script.saveFlow", json.RawMessage(`{"name":"`+name+`","graph":{"name":"`+name+`","nodes":[{"id":"1","type":"start"}],"edges":[]}}`))
		if err != nil {
			t.Fatalf("saveFlow %s: %v", name, err)
		}
		var out struct {
			Flow FlowItem `json:"flow"`
		}
		_ = json.Unmarshal(raw, &out)
		return out.Flow.ID
	}
	checkFlowID := saveFlow("确认异常")
	startFlowID := saveFlow("启动雷达")

	// Save workflow: radar reportedState==error, hold=15s, cooldown=60s, maxRetries=2
	// Step 1: checkFlowID -> Step 2: startFlowID only if prev.status == "闪退"
	wfPayload, _ := json.Marshal(WorkflowRule{
		Name:    "雷达闪退自愈",
		Enabled: true,
		Trigger: WorkflowTrigger{
			Type: "radar_state",
			Conditions: []TriggerCondition{
				{Field: "reportedState", Op: "eq", Value: "error"},
			},
		},
		Policy: WorkflowPolicy{
			HoldSeconds:        15,
			CooldownSeconds:    60,
			MaxRetries:         2,
			TargetMode:         "all",
			SkipWhenControlled: true,
			SkipWhenBusy:       true,
			NotifyOnFailure:    true,
		},
		Steps: []WorkflowStep{
			{ID: "s1", Name: "确认异常", FlowID: checkFlowID, Vars: map[string]string{"radar": "{{trigger.radar}}"}, TimeoutSeconds: 10},
			{
				ID:     "s2",
				Name:   "自动启动",
				FlowID: startFlowID,
				Vars:   map[string]string{"radar": "{{trigger.radar}}", "reason": "{{prev.status}}"},
				RunIf:  []StepCondition{{Source: "prev", Key: "status", Op: "eq", Value: "闪退"}},
				TimeoutSeconds: 10,
			},
		},
	})
	saveWFRaw, err := w.Invoke(context.Background(), "workflow.save", wfPayload)
	if err != nil {
		t.Fatalf("workflow.save: %v", err)
	}
	var savedWF struct {
		OK       bool         `json:"ok"`
		Workflow WorkflowRule `json:"workflow"`
	}
	_ = json.Unmarshal(saveWFRaw, &savedWF)
	if !savedWF.OK || savedWF.Workflow.ID == "" {
		t.Fatalf("unexpected saved workflow: %s", string(saveWFRaw))
	}

	// 1) First tick starts anti-flap timer; must NOT trigger yet
	w.wf.evaluateOnce(context.Background())
	if runs := w.store.listWorkflowRuns(); len(runs) != 0 {
		t.Fatalf("expected 0 runs during hold period, got %d", len(runs))
	}

	// 2) Advance 20s while operator is remote-controlling pc-05 -> SkipWhenControlled must defer!
	advance(20 * time.Second)
	mu.Lock()
	controlling = []string{"pc-05"}
	mu.Unlock()
	w.wf.evaluateOnce(context.Background())
	if runs := w.store.listWorkflowRuns(); len(runs) != 0 {
		t.Fatalf("expected 0 runs while operator controlling pc-05, got %d", len(runs))
	}

	// 3) Operator leaves remote control -> workflow fires!
	mu.Lock()
	controlling = nil
	mu.Unlock()
	w.wf.evaluateOnce(context.Background())
	runs := w.store.listWorkflowRuns()
	if len(runs) != 1 || runs[0].RadarName != "05" || runs[0].AgentID != "pc-05" {
		t.Fatalf("expected 1 triggered run on pc-05, got %+v", runs)
	}

	// Helper to claim next queued job and complete it with varsOut / status
	completeNextJob := func(status, errMsg string, varsOut map[string]any) ClaimedJob {
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			claimed, _, _, _ := w.store.claimPending("r1", "04服务器")
			if len(claimed) > 0 {
				j := claimed[0]
				w.store.recordJobEvent(j.Job.ID, "run_end", "info", "done", status, errMsg, varsOut)
				return j
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for workflow step job")
		return ClaimedJob{}
	}

	// Step 1 executes checkFlowID and returns status="闪退"
	j1 := completeNextJob("completed", "", map[string]any{"status": "闪退"})
	if j1.Job.FlowID != checkFlowID || j1.Job.Vars["radar"] != "05" {
		t.Fatalf("unexpected step 1 job: %+v", j1.Job)
	}
	// Step 2 must trigger because prev.status == "闪退", receiving rendered {{prev.status}}
	j2 := completeNextJob("completed", "", map[string]any{"started": true})
	if j2.Job.FlowID != startFlowID || j2.Job.Vars["reason"] != "闪退" {
		t.Fatalf("unexpected step 2 job: %+v", j2.Job)
	}

	// Wait for workflow run to finish silently (0 notifications on success!)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r := w.store.listWorkflowRuns()[0]
		if r.Status == "completed" {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	r0 := w.store.listWorkflowRuns()[0]
	if r0.Status != "completed" || r0.Steps[0].Status != "completed" || r0.Steps[1].Status != "completed" {
		t.Fatalf("unexpected run result: %+v", r0)
	}
	mu.Lock()
	if len(notified) != 0 || len(rung) != 0 {
		t.Fatalf("expected silent success, got notified=%d rung=%d", len(notified), len(rung))
	}
	mu.Unlock()

	// 4) Manual test run where step 1 returns status="正常" -> step 2 must be SKIPPED cleanly!
	testReq, _ := json.Marshal(map[string]any{"workflowId": savedWF.Workflow.ID, "agentId": "pc-05"})
	if _, err := w.Invoke(context.Background(), "workflow.test", testReq); err != nil {
		t.Fatalf("workflow.test: %v", err)
	}
	completeNextJob("completed", "", map[string]any{"status": "正常"})
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r := w.store.listWorkflowRuns()[0]
		if r.Status == "completed" {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	r1 := w.store.listWorkflowRuns()[0]
	if r1.Status != "completed" || r1.Steps[1].Status != "skipped" {
		t.Fatalf("expected step 2 skipped, got %+v", r1)
	}

	// 5) Failure path + circuit breaker (2 consecutive failures -> tripped + message + ring!)
	for attempt := 1; attempt <= 2; attempt++ {
		advance(90 * time.Second) // past cooldown
		w.wf.evaluateOnce(context.Background())
		completeNextJob("error", "找不到按钮", nil)
		deadline = time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if w.store.listWorkflowRuns()[0].Status == "error" {
				break
			}
			time.Sleep(30 * time.Millisecond)
		}
	}
	cs := w.store.getCircuit(savedWF.Workflow.ID + ":pc-05")
	if !cs.Tripped || cs.ConsecutiveFails != 2 {
		t.Fatalf("expected tripped circuit after 2 fails, got %+v", cs)
	}
	mu.Lock()
	if len(notified) != 2 || len(rung) != 2 {
		t.Fatalf("expected 2 failure notifications + rings, got msg=%d ring=%d", len(notified), len(rung))
	}
	mu.Unlock()

	// 6) While tripped, further ticks must NOT trigger even past cooldown
	prevCount := len(w.store.listWorkflowRuns())
	advance(120 * time.Second)
	w.wf.evaluateOnce(context.Background())
	if len(w.store.listWorkflowRuns()) != prevCount {
		t.Fatalf("expected tripped circuit to block new runs")
	}

	// 7) Reset circuit unlocks it
	resetReq, _ := json.Marshal(map[string]any{"workflowId": savedWF.Workflow.ID, "agentId": "pc-05"})
	if _, err := w.Invoke(context.Background(), "workflow.resetCircuit", resetReq); err != nil {
		t.Fatalf("resetCircuit: %v", err)
	}
	if w.store.getCircuit(savedWF.Workflow.ID + ":pc-05").Tripped {
		t.Fatalf("circuit should be cleared after reset")
	}
}
