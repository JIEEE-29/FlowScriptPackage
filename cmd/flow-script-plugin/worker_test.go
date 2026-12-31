package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestFlowLifecycleAndRunnerGateway(t *testing.T) {
	w, err := newWorker(t.TempDir())
	if err != nil {
		t.Fatalf("newWorker: %v", err)
	}
	w.callPlugin = func(ctx context.Context, pluginID, method string, payload json.RawMessage) (json.RawMessage, error) {
		if pluginID != "fly.lan" {
			t.Fatalf("unexpected target plugin: %s", pluginID)
		}
		if method == "agent.list" {
			return json.RawMessage(`{"agents":[{"id":"pc-1","name":"主机1号","online":true,"control":true}]}`), nil
		}
		if method == "agent.exec" {
			return json.RawMessage(`{"ok":true,"exists":true,"pid":4321}`), nil
		}
		return json.RawMessage(`{}`), nil
	}

	// 1) Save flow via Invoke
	savePayload := json.RawMessage(`{
		"name": "自动登录",
		"description": "测试流程",
		"graph": {"name":"自动登录","nodes":[{"id":"s","type":"start"}],"edges":[]},
		"params": [{"key":"账号","label":"登录账号","default":"u1"}]
	}`)
	raw, err := w.Invoke(context.Background(), "script.saveFlow", savePayload)
	if err != nil {
		t.Fatalf("saveFlow: %v", err)
	}
	var saved struct {
		OK   bool     `json:"ok"`
		Flow FlowItem `json:"flow"`
	}
	if err := json.Unmarshal(raw, &saved); err != nil || !saved.OK || saved.Flow.ID == "" {
		t.Fatalf("unexpected save result: %s", string(raw))
	}

	// 2) Enqueue job via Invoke
	runReq, _ := json.Marshal(map[string]any{
		"flowId":   saved.Flow.ID,
		"agentIds": []string{"pc-1"},
		"vars":     map[string]string{"账号": "alice"},
	})
	if _, err := w.Invoke(context.Background(), "script.run", runReq); err != nil {
		t.Fatalf("script.run: %v", err)
	}

	// 3) Runner polls over HTTP gateway with Bearer token
	ts := httptest.NewServer(w.webHandler())
	defer ts.Close()
	tok := w.store.token()

	// Reject bad token
	badReq, _ := http.NewRequest("GET", ts.URL+"/api/runner/ping", nil)
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil || badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token")
	}

	// Poll claims queued job
	pollReq, _ := http.NewRequest("GET", ts.URL+"/api/runner/poll?runnerId=r1&name=副机A", nil)
	pollReq.Header.Set("Authorization", "Bearer "+tok)
	pollResp, err := http.DefaultClient.Do(pollReq)
	if err != nil || pollResp.StatusCode != http.StatusOK {
		t.Fatalf("poll failed: %v", err)
	}
	var pollOut struct {
		OK   bool         `json:"ok"`
		Jobs []ClaimedJob `json:"jobs"`
	}
	_ = json.NewDecoder(pollResp.Body).Decode(&pollOut)
	if len(pollOut.Jobs) != 1 || pollOut.Jobs[0].Job.Vars["账号"] != "alice" {
		t.Fatalf("unexpected claimed jobs: %+v", pollOut)
	}
	jobID := pollOut.Jobs[0].Job.ID

	// 4) Runner calls FlyLan agent.exec proxy
	execReq, _ := http.NewRequest("POST", ts.URL+"/api/runner/agent/pc-1/exec", bytes.NewBufferString(`{"action":"process","params":{"process_name":"NASA.exe"}}`))
	execReq.Header.Set("Authorization", "Bearer "+tok)
	execResp, err := http.DefaultClient.Do(execReq)
	if err != nil || execResp.StatusCode != http.StatusOK {
		t.Fatalf("agent exec proxy failed: %v", err)
	}

	// 5) Runner reports completion event
	evReq, _ := http.NewRequest("POST", ts.URL+"/api/runner/job/"+jobID+"/event", bytes.NewBufferString(`{"type":"log","level":"success","message":"done","status":"completed"}`))
	evReq.Header.Set("Authorization", "Bearer "+tok)
	evResp, err := http.DefaultClient.Do(evReq)
	if err != nil || evResp.StatusCode != http.StatusOK {
		t.Fatalf("job event failed: %v", err)
	}

	// 6) Verify state reflects completed job and online runner
	stRaw, err := w.Invoke(context.Background(), "script.state", json.RawMessage(`{"origin":"http://127.0.0.1:8080"}`))
	if err != nil {
		t.Fatalf("script.state: %v", err)
	}
	if !bytes.Contains(stRaw, []byte(`"completed"`)) || !bytes.Contains(stRaw, []byte(`"副机A"`)) {
		t.Fatalf("unexpected state: %s", string(stRaw))
	}
}
