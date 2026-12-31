package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func buildTestRunnerZip(t *testing.T, includeExe bool, ver string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	if includeExe {
		f, err := zw.Create("FlowRunner.exe")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = f.Write([]byte("MZ-fake-runner-exe-payload"))
	}
	if ver != "" {
		f, err := zw.Create("version.json")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = f.Write([]byte(`{"name":"FlowRunner","version":"` + ver + `"}`))
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestRunnerPackageUploadAndZeroTouchDeploy(t *testing.T) {
	w, err := newWorker(t.TempDir())
	if err != nil {
		t.Fatalf("newWorker: %v", err)
	}

	var mu sync.Mutex
	var execCalls []string
	writtenFiles := map[string]string{}

	w.callPlugin = func(ctx context.Context, pluginID, method string, payload json.RawMessage) (json.RawMessage, error) {
		if pluginID != "fly.lan" {
			t.Fatalf("unexpected plugin: %s", pluginID)
		}
		if method == "agent.list" {
			return json.RawMessage(`{"agents":[
				{"id":"pc-exec-1","name":"DESKTOP-EXEC1","alias":"副机01","online":true,"control":true},
				{"id":"pc-exec-2","name":"DESKTOP-EXEC2","alias":"副机02","online":true,"control":true},
				{"id":"pc-ro","name":"DESKTOP-RO","online":true,"control":false}
			]}`), nil
		}
		if method == "agent.exec" {
			var req struct {
				AgentID string          `json:"agentId"`
				Action  string          `json:"action"`
				Params  json.RawMessage `json:"params"`
			}
			_ = json.Unmarshal(payload, &req)
			mu.Lock()
			execCalls = append(execCalls, req.AgentID+":"+req.Action)
			mu.Unlock()
			if req.Action == "file" {
				var fp struct {
					Mode     string `json:"mode"`
					FilePath string `json:"file_path"`
					Content  string `json:"content"`
				}
				_ = json.Unmarshal(req.Params, &fp)
				if fp.Mode == "write" {
					mu.Lock()
					writtenFiles[req.AgentID+"|"+fp.FilePath] = fp.Content
					mu.Unlock()
					return json.RawMessage(`{"ok":true}`), nil
				}
				if fp.Mode == "read" {
					return json.RawMessage(`{"ok":true,"content":"2026-12-31 Deploy started\nOK"}`), nil
				}
			}
			if req.Action == "command" {
				return json.RawMessage(`{"ok":true,"returncode":0,"output":"LAUNCHED"}`), nil
			}
		}
		return json.RawMessage(`{"ok":true}`), nil
	}

	// 1) Reject zip without FlowRunner.exe
	badZip := buildTestRunnerZip(t, false, "1.4.0")
	beginBad, _ := json.Marshal(map[string]any{"filename": "bad.zip", "size": len(badZip)})
	rawBeginBad, err := w.Invoke(context.Background(), "script.runnerPkgBegin", beginBad)
	if err != nil {
		t.Fatalf("beginBad: %v", err)
	}
	var bOut struct {
		UploadID string `json:"uploadId"`
	}
	_ = json.Unmarshal(rawBeginBad, &bOut)
	chunkBad, _ := json.Marshal(map[string]any{
		"uploadId": bOut.UploadID,
		"offset":   0,
		"data":     base64.StdEncoding.EncodeToString(badZip),
	})
	if _, err := w.Invoke(context.Background(), "script.runnerPkgChunk", chunkBad); err != nil {
		t.Fatalf("chunkBad: %v", err)
	}
	finBad, _ := json.Marshal(map[string]any{"uploadId": bOut.UploadID})
	if _, err := w.Invoke(context.Background(), "script.runnerPkgFinish", finBad); err == nil {
		t.Fatalf("expected error for zip missing FlowRunner.exe")
	}

	// 2) Upload valid FlowRunner_Win10.zip in 2 chunks and verify auto version detection
	goodZip := buildTestRunnerZip(t, true, "1.4.0")
	sum := sha256.Sum256(goodZip)
	wantHash := hex.EncodeToString(sum[:])

	beginReq, _ := json.Marshal(map[string]any{"filename": "FlowRunner_Win10.zip", "size": len(goodZip)})
	rawBegin, err := w.Invoke(context.Background(), "script.runnerPkgBegin", beginReq)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	var beginResp struct {
		OK         bool   `json:"ok"`
		UploadID   string `json:"uploadId"`
		ChunkBytes int    `json:"chunkBytes"`
	}
	_ = json.Unmarshal(rawBegin, &beginResp)
	if beginResp.ChunkBytes <= 0 || beginResp.ChunkBytes > 512*1024 {
		t.Fatalf("chunkBytes must stay <= 512 KiB so base64 JSON stays < 1 MiB invoke limit, got %d", beginResp.ChunkBytes)
	}
	mid := len(goodZip) / 2
	for _, part := range []struct {
		off  int
		data []byte
	}{{0, goodZip[:mid]}, {0, goodZip[:mid]}, {mid, goodZip[mid:]}} {
		cReq, _ := json.Marshal(map[string]any{
			"uploadId": beginResp.UploadID,
			"offset":   part.off,
			"data":     base64.StdEncoding.EncodeToString(part.data),
		})
		if _, err := w.Invoke(context.Background(), "script.runnerPkgChunk", cReq); err != nil {
			t.Fatalf("chunk off=%d: %v", part.off, err)
		}
	}
	finReq, _ := json.Marshal(map[string]any{"uploadId": beginResp.UploadID, "sha256": wantHash})
	rawFin, err := w.Invoke(context.Background(), "script.runnerPkgFinish", finReq)
	if err != nil {
		t.Fatalf("finish: %v", err)
	}
	var finResp struct {
		OK            bool              `json:"ok"`
		RunnerPackage RunnerPackageMeta `json:"runnerPackage"`
	}
	_ = json.Unmarshal(rawFin, &finResp)
	if !finResp.OK || finResp.RunnerPackage.Version != "1.4.0" || finResp.RunnerPackage.SHA256 != wantHash {
		t.Fatalf("unexpected runnerPackage: %+v", finResp)
	}

	// 3) Verify HTTP bundle download endpoint with token auth
	ts := httptest.NewServer(w.webHandler())
	defer ts.Close()
	tok := w.store.token()
	dlReq, _ := http.NewRequest("GET", ts.URL+"/api/runner/bundle", nil)
	dlReq.Header.Set("X-Flow-Token", tok)
	dlResp, err := http.DefaultClient.Do(dlReq)
	if err != nil || dlResp.StatusCode != http.StatusOK {
		t.Fatalf("bundle download failed: %v", err)
	}
	dlBytes, _ := io.ReadAll(dlResp.Body)
	_ = dlResp.Body.Close()
	if !bytes.Equal(dlBytes, goodZip) || dlResp.Header.Get("X-Bundle-SHA256") != wantHash {
		t.Fatalf("bundle content/hash mismatch")
	}

	// 4) Reject loopback serverUrl and no-control agent
	badURLReq, _ := json.Marshal(map[string]any{"agentId": "pc-exec-1", "serverUrl": "http://127.0.0.1:8080"})
	if _, err := w.Invoke(context.Background(), "script.executorDeploy", badURLReq); err == nil {
		t.Fatalf("expected loopback serverUrl rejection")
	}
	roReq, _ := json.Marshal(map[string]any{"agentId": "pc-ro", "serverUrl": "http://192.168.1.10:8080"})
	if _, err := w.Invoke(context.Background(), "script.executorDeploy", roReq); err == nil {
		t.Fatalf("expected no-control rejection")
	}

	// 5) Deploy to pc-exec-1
	depReq, _ := json.Marshal(map[string]any{"agentId": "pc-exec-1", "serverUrl": "http://192.168.1.10:8080"})
	rawDep, err := w.Invoke(context.Background(), "script.executorDeploy", depReq)
	if err != nil {
		t.Fatalf("deploy pc-exec-1: %v", err)
	}
	var depOut struct {
		OK       bool           `json:"ok"`
		Executor ExecutorConfig `json:"executor"`
	}
	_ = json.Unmarshal(rawDep, &depOut)
	if !depOut.OK || depOut.Executor.RunnerID != "flylan_pc-exec-1" || depOut.Executor.ServerURL != "http://192.168.1.10:8080/p/flow.script" {
		t.Fatalf("unexpected executor cfg: %+v", depOut.Executor)
	}
	ps1 := writtenFiles[`pc-exec-1|C:\ProgramData\FlyLan\FlowRunner\deploy.ps1`]
	if !strings.HasPrefix(ps1, utf8BOM) || !strings.Contains(ps1, "FlyLanFlowRunner") {
		t.Fatalf("deploy.ps1 missing UTF-8 BOM or task name")
	}

	// 6) Simulate deploy-status callback and single-executor claim ownership
	stReq, _ := http.NewRequest("POST", ts.URL+"/api/runner/deploy-status", bytes.NewBufferString(`{"runnerId":"flylan_pc-exec-1","stage":"downloading","status":"deploying","message":"downloading"}`))
	stReq.Header.Set("X-Flow-Token", tok)
	stResp, err := http.DefaultClient.Do(stReq)
	if err != nil || stResp.StatusCode != http.StatusOK {
		t.Fatalf("deploy-status failed: %v", err)
	}

	// Save a flow and verify active executor PC cannot be targeted as a script target!
	saveRaw, _ := w.Invoke(context.Background(), "script.saveFlow", json.RawMessage(`{"name":"t","graph":{"name":"t","nodes":[{"id":"1","type":"start"}],"edges":[]}}`))
	var saved struct {
		Flow FlowItem `json:"flow"`
	}
	_ = json.Unmarshal(saveRaw, &saved)
	selfRunReq, _ := json.Marshal(map[string]any{"flowId": saved.Flow.ID, "agentIds": []string{"pc-exec-1"}})
	if _, err := w.Invoke(context.Background(), "script.run", selfRunReq); err == nil {
		t.Fatalf("expected error when dispatching job to active executor PC")
	}
	runReq, _ := json.Marshal(map[string]any{"flowId": saved.Flow.ID, "agentIds": []string{"pc-exec-2"}})
	if _, err := w.Invoke(context.Background(), "script.run", runReq); err != nil {
		t.Fatalf("script.run: %v", err)
	}

	rogueReq, _ := http.NewRequest("GET", ts.URL+"/api/runner/poll?runnerId=old_runner&name=Old", nil)
	rogueReq.Header.Set("X-Flow-Token", tok)
	rogueResp, err := http.DefaultClient.Do(rogueReq)
	if err != nil {
		t.Fatalf("rogue poll: %v", err)
	}
	var rogueOut struct {
		Jobs     []ClaimedJob `json:"jobs"`
		Disabled bool         `json:"disabled"`
	}
	_ = json.NewDecoder(rogueResp.Body).Decode(&rogueOut)
	if !rogueOut.Disabled || len(rogueOut.Jobs) != 0 {
		t.Fatalf("expected rogue runner disabled with 0 jobs, got %+v", rogueOut)
	}

	ownReq, _ := http.NewRequest("GET", ts.URL+"/api/runner/poll?runnerId=flylan_pc-exec-1&name=副机01&version=1.4.0", nil)
	ownReq.Header.Set("X-Flow-Token", tok)
	ownResp, err := http.DefaultClient.Do(ownReq)
	if err != nil {
		t.Fatalf("designated poll: %v", err)
	}
	var ownOut struct {
		Jobs     []ClaimedJob `json:"jobs"`
		Disabled bool         `json:"disabled"`
	}
	_ = json.NewDecoder(ownResp.Body).Decode(&ownOut)
	if ownOut.Disabled || len(ownOut.Jobs) != 1 {
		t.Fatalf("expected designated executor to claim job, got %+v", ownOut)
	}
	if ex := w.store.getExecutor(); ex.Status != "running" || ex.InstalledVer != "1.4.0" {
		t.Fatalf("expected executor running v1.4.0, got %+v", ex)
	}

	// 7) Fetch logs & stop executor
	logsRaw, err := w.Invoke(context.Background(), "script.executorLogs", json.RawMessage(`{}`))
	if err != nil || !bytes.Contains(logsRaw, []byte("Deploy started")) {
		t.Fatalf("executorLogs failed: %v %s", err, string(logsRaw))
	}
	if _, err := w.Invoke(context.Background(), "script.executorStop", json.RawMessage(`{}`)); err != nil {
		t.Fatalf("executorStop: %v", err)
	}
	if ex := w.store.getExecutor(); ex.Status != "stopped" {
		t.Fatalf("expected stopped, got %+v", ex)
	}
}

func TestFlowLifecycleAndRunnerGateway(t *testing.T) {
	w, err := newWorker(t.TempDir())
	if err != nil {
		t.Fatalf("newWorker: %v", err)
	}
	w.callPlugin = func(ctx context.Context, pluginID, method string, payload json.RawMessage) (json.RawMessage, error) {
		if pluginID == "radar.instances" {
			return nil, context.DeadlineExceeded
		}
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
