package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/JIEEE-29/FlowScriptPackage/sdk"
)

const (
	pluginID      = "flow.script"
	pluginVersion = "0.3.0-pre.2"
	prefix        = "/p/" + pluginID
)

func main() {
	socket := flag.String("socket", os.Getenv("RADAR_PLUGIN_SOCKET"), "")
	id := flag.String("id", pluginID, "")
	version := flag.String("version", pluginVersion, "")
	flag.Parse()

	dir := strings.TrimSpace(sdk.PluginEnv("DATA_DIR"))
	if dir == "" {
		log.Fatal("FLYBUTTER_PLUGIN_DATA_DIR is required")
	}
	w, err := newWorker(dir)
	if err != nil {
		log.Fatal(err)
	}
	ln, err := sdk.ListenWeb()
	if err != nil {
		log.Fatal(err)
	}
	go func() {
		srv := &http.Server{Handler: w.webHandler(), ReadHeaderTimeout: 15 * time.Second}
		log.Fatal(srv.Serve(ln))
	}()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	w.wf.start(ctx)
	if err := sdk.NewServer(*id, *version, w).Serve(ctx, *socket); err != nil {
		log.Fatal(err)
	}
}

type flyLanAgent struct {
	ID      string   `json:"id"`
	Name    string   `json:"name"`
	Alias   string   `json:"alias,omitempty"`
	OS      string   `json:"os,omitempty"`
	Version string   `json:"version,omitempty"`
	Online  bool     `json:"online"`
	Control bool     `json:"control,omitempty"`
	Addr    string   `json:"addr,omitempty"`
	State   *pcState `json:"state,omitempty"`
}

type worker struct {
	dir        string
	store      *store
	wf         *workflowEngine
	callPlugin func(ctx context.Context, pluginID, method string, payload json.RawMessage) (json.RawMessage, error)
}

func newWorker(dir string) (*worker, error) {
	st, err := newStore(dir)
	if err != nil {
		return nil, err
	}
	w := &worker{
		dir:        dir,
		store:      st,
		callPlugin: sdk.CallPlugin,
	}
	w.wf = newWorkflowEngine(w)
	return w, nil
}

func (w *worker) fetchFlyLanAgents(ctx context.Context) ([]flyLanAgent, []string, error) {
	cctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	raw, err := w.callPlugin(cctx, "fly.lan", "agent.list", json.RawMessage(`{}`))
	if err != nil {
		// Backward-compatible fallback to wall.state on older FlyLan 1.2.1
		raw, err = w.callPlugin(cctx, "fly.lan", "wall.state", json.RawMessage(`{}`))
		if err != nil {
			return nil, nil, err
		}
	}
	var out struct {
		Agents      []flyLanAgent `json:"agents"`
		Controlling []string      `json:"controlling"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, nil, err
	}
	return out.Agents, out.Controlling, nil
}

func (w *worker) fetchRadarInstances(ctx context.Context) ([]radarInstanceView, bool) {
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	raw, err := w.callPlugin(cctx, "radar.instances", "instances.list", json.RawMessage(`{}`))
	if err != nil {
		return nil, false
	}
	var out struct {
		Items []struct {
			ID                 string `json:"id"`
			NodeID             string `json:"nodeId"`
			Name               string `json:"name"`
			DesiredState       string `json:"desiredState"`
			ReportedState      string `json:"reportedState"`
			ReportedMessage    string `json:"reportedMessage"`
			GameState          string `json:"gameState"`
			DataSilenceSeconds int    `json:"dataSilenceSeconds"`
			Command            *struct {
				Status string `json:"status"`
				Error  string `json:"error"`
			} `json:"command"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, false
	}
	res := make([]radarInstanceView, 0, len(out.Items))
	for _, it := range out.Items {
		rv := radarInstanceView{
			ID:                 it.ID,
			NodeID:             it.NodeID,
			Name:               it.Name,
			DesiredState:       it.DesiredState,
			ReportedState:      it.ReportedState,
			ReportedMessage:    it.ReportedMessage,
			GameState:          it.GameState,
			DataSilenceSeconds: it.DataSilenceSeconds,
		}
		if it.Command != nil {
			rv.CommandStatus = it.Command.Status
			rv.CommandError = it.Command.Error
		}
		res = append(res, rv)
	}
	return res, true
}

func (w *worker) execFlyLanAgent(ctx context.Context, agentID, action string, params json.RawMessage) (json.RawMessage, error) {
	body, err := json.Marshal(map[string]any{
		"agentId": agentID,
		"action":  action,
		"params":  params,
	})
	if err != nil {
		return nil, err
	}
	return w.callPlugin(ctx, "fly.lan", "agent.exec", body)
}

func cleanOrigin(s string) string {
	s = strings.TrimSpace(s)
	if !strings.HasPrefix(s, "http://") && !strings.HasPrefix(s, "https://") {
		return ""
	}
	scheme, rest, _ := strings.Cut(s, "://")
	host, _, _ := strings.Cut(rest, "/")
	if host == "" || strings.ContainsAny(host, " \"'<>\\@") {
		return ""
	}
	return scheme + "://" + host
}

func marshal(v any) (json.RawMessage, error) {
	return json.Marshal(v)
}

func (w *worker) Invoke(ctx context.Context, method string, payload json.RawMessage) (json.RawMessage, error) {
	switch method {
	case "script.state":
		var in struct {
			Origin string `json:"origin"`
		}
		if len(payload) > 0 {
			_ = json.Unmarshal(payload, &in)
		}
		agents, controlling, agentErr := w.fetchFlyLanAgents(ctx)
		if agents == nil {
			agents = []flyLanAgent{}
		}
		if controlling == nil {
			controlling = []string{}
		}
		bindings := w.store.getRadarBindings()
		radars, radarOK := w.fetchRadarInstances(ctx)
		if radars == nil {
			radars = []radarInstanceView{}
		}
		for i := range radars {
			if a, auto := resolveRadarAgent(radars[i], agents, bindings); a != nil {
				radars[i].BoundAgentID = a.ID
				radars[i].BoundAgentName = agentDisplayName(*a)
				radars[i].BoundAuto = auto
			}
		}
		origin := cleanOrigin(in.Origin)
		apiURL := prefix
		if origin != "" {
			apiURL = origin + prefix
		}
		resp := map[string]any{
			"flows":             w.store.listFlowSummaries(),
			"agents":            agents,
			"controllingAgents": controlling,
			"jobs":              w.store.listJobs(),
			"runners":           w.store.listRunners(),
			"runnerPackage":     w.store.runnerPackage(),
			"executor":          w.store.getExecutor(),
			"workflows":         w.store.listWorkflows(),
			"workflowRuns":      w.store.listWorkflowRuns(),
			"workflowCircuits":  w.store.listCircuits(),
			"radars":            radars,
			"radarAvailable":    radarOK,
			"radarBindings":     bindings,
			"runnerApi": map[string]any{
				"server": apiURL,
				"prefix": prefix,
				"token":  w.store.token(),
			},
			"version": pluginVersion,
		}
		if agentErr != nil {
			resp["flylanError"] = agentErr.Error()
		}
		return marshal(resp)

	case "script.saveFlow":
		var in FlowItem
		if err := json.Unmarshal(payload, &in); err != nil {
			return nil, errors.New("参数格式错误: " + err.Error())
		}
		saved, err := w.store.saveFlow(in)
		if err != nil {
			return nil, err
		}
		return marshal(map[string]any{"ok": true, "flow": saved})

	case "script.deleteFlow":
		var in struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(payload, &in); err != nil || strings.TrimSpace(in.ID) == "" {
			return nil, errors.New("缺少流程 ID")
		}
		if !w.store.deleteFlow(in.ID) {
			return nil, errors.New("流程不存在")
		}
		return marshal(map[string]any{"ok": true})

	case "script.run":
		var in struct {
			FlowID      string                       `json:"flowId"`
			AgentIDs    []string                     `json:"agentIds"`
			Vars        map[string]string            `json:"vars"`
			VarsByAgent map[string]map[string]string `json:"varsByAgent"`
		}
		if err := json.Unmarshal(payload, &in); err != nil {
			return nil, errors.New("参数格式错误")
		}
		agents, _, _ := w.fetchFlyLanAgents(ctx)
		nameByID := map[string]string{}
		for _, a := range agents {
			disp := a.Name
			if a.Alias != "" {
				disp = a.Alias
			}
			nameByID[a.ID] = disp
		}
		ex := w.store.getExecutor()
		execBlockedID := ""
		if ex.AgentID != "" && ex.Status != "stopped" {
			execBlockedID = ex.AgentID
		}
		targets := make([]struct {
			AgentID   string
			AgentName string
			Vars      map[string]string
		}, 0, len(in.AgentIDs))
		for _, aid := range in.AgentIDs {
			aid = strings.TrimSpace(aid)
			if aid == "" {
				continue
			}
			aname := nameByID[aid]
			if aname == "" {
				aname = aid
			}
			if execBlockedID != "" && aid == execBlockedID {
				return nil, errors.New("电脑「" + aname + "」当前已设为副机执行器，不能同时作为目标电脑执行脚本")
			}
			merged := map[string]string{}
			for k, v := range in.Vars {
				merged[k] = v
			}
			for k, v := range in.VarsByAgent[aid] {
				merged[k] = v
			}
			targets = append(targets, struct {
				AgentID   string
				AgentName string
				Vars      map[string]string
			}{AgentID: aid, AgentName: aname, Vars: merged})
		}
		jobs, err := w.store.enqueueJobs(in.FlowID, targets)
		if err != nil {
			return nil, err
		}
		return marshal(map[string]any{"ok": true, "jobs": jobs})

	case "script.stop":
		var in struct {
			JobID string `json:"jobId"`
		}
		if err := json.Unmarshal(payload, &in); err != nil || strings.TrimSpace(in.JobID) == "" {
			return nil, errors.New("缺少任务 ID")
		}
		ok := w.store.requestStop(in.JobID)
		return marshal(map[string]any{"ok": ok})

	case "script.clearJobs":
		n := w.store.clearFinishedJobs()
		return marshal(map[string]any{"ok": true, "removed": n})

	case "script.resetToken":
		var in struct {
			Origin string `json:"origin"`
		}
		if len(payload) > 0 {
			_ = json.Unmarshal(payload, &in)
		}
		tok := w.store.resetToken()
		origin := cleanOrigin(in.Origin)
		apiURL := prefix
		if origin != "" {
			apiURL = origin + prefix
		}
		return marshal(map[string]any{"ok": true, "token": tok, "server": apiURL})

	case "script.runnerPkgBegin":
		var in struct {
			Filename string `json:"filename"`
			Size     int64  `json:"size"`
			Version  string `json:"version"`
		}
		if err := json.Unmarshal(payload, &in); err != nil {
			return nil, errors.New("参数格式错误")
		}
		uid, chunkBytes, err := w.store.beginRunnerUpload(in.Filename, in.Size, in.Version)
		if err != nil {
			return nil, err
		}
		return marshal(map[string]any{"ok": true, "uploadId": uid, "chunkBytes": chunkBytes})

	case "script.runnerPkgChunk":
		var in struct {
			UploadID string `json:"uploadId"`
			Offset   int64  `json:"offset"`
			Data     string `json:"data"`
		}
		if err := json.Unmarshal(payload, &in); err != nil {
			return nil, errors.New("分片参数错误")
		}
		raw, err := base64.StdEncoding.DecodeString(in.Data)
		if err != nil {
			return nil, errors.New("分片数据解码失败")
		}
		received, err := w.store.appendRunnerChunk(in.UploadID, in.Offset, raw)
		if err != nil {
			return nil, err
		}
		return marshal(map[string]any{"ok": true, "received": received})

	case "script.runnerPkgFinish":
		var in struct {
			UploadID string `json:"uploadId"`
			SHA256   string `json:"sha256"`
		}
		if err := json.Unmarshal(payload, &in); err != nil {
			return nil, errors.New("参数格式错误")
		}
		meta, err := w.store.finishRunnerUpload(in.UploadID, in.SHA256)
		if err != nil {
			return nil, err
		}
		return marshal(map[string]any{"ok": true, "runnerPackage": meta})

	case "script.runnerPkgDelete":
		removed := w.store.deleteRunnerPackage()
		return marshal(map[string]any{"ok": true, "removed": removed})

	case "script.executorDeploy":
		var in struct {
			AgentID   string `json:"agentId"`
			ServerURL string `json:"serverUrl"`
		}
		if err := json.Unmarshal(payload, &in); err != nil {
			return nil, errors.New("参数格式错误")
		}
		cfg, err := w.deployExecutor(ctx, in.AgentID, in.ServerURL)
		if err != nil {
			return nil, err
		}
		return marshal(map[string]any{"ok": true, "executor": cfg})

	case "script.executorRestart":
		var in struct {
			ServerURL string `json:"serverUrl"`
		}
		if len(payload) > 0 {
			_ = json.Unmarshal(payload, &in)
		}
		cur := w.store.getExecutor()
		if cur.AgentID == "" {
			return nil, errors.New("当前尚未指定执行器电脑")
		}
		srv := strings.TrimSpace(in.ServerURL)
		if srv == "" {
			srv = cur.ServerURL
		}
		cfg, err := w.deployExecutor(ctx, cur.AgentID, srv)
		if err != nil {
			return nil, err
		}
		return marshal(map[string]any{"ok": true, "executor": cfg})

	case "script.executorStop":
		cfg, msg, err := w.stopExecutor(ctx)
		if err != nil {
			return nil, err
		}
		return marshal(map[string]any{"ok": true, "executor": cfg, "message": msg})

	case "script.executorLogs":
		res, err := w.fetchExecutorLogs(ctx)
		if err != nil {
			return nil, err
		}
		return marshal(res)

	case "workflow.save":
		var in WorkflowRule
		if err := json.Unmarshal(payload, &in); err != nil {
			return nil, errors.New("工作流格式错误: " + err.Error())
		}
		saved, err := w.store.saveWorkflow(in)
		if err != nil {
			return nil, err
		}
		return marshal(map[string]any{"ok": true, "workflow": saved})

	case "workflow.toggle":
		var in struct {
			ID      string `json:"id"`
			Enabled bool   `json:"enabled"`
		}
		if err := json.Unmarshal(payload, &in); err != nil || strings.TrimSpace(in.ID) == "" {
			return nil, errors.New("缺少工作流 ID")
		}
		saved, err := w.store.toggleWorkflow(in.ID, in.Enabled)
		if err != nil {
			return nil, err
		}
		return marshal(map[string]any{"ok": true, "workflow": saved})

	case "workflow.delete":
		var in struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(payload, &in); err != nil || strings.TrimSpace(in.ID) == "" {
			return nil, errors.New("缺少工作流 ID")
		}
		if !w.store.deleteWorkflow(in.ID) {
			return nil, errors.New("工作流不存在")
		}
		return marshal(map[string]any{"ok": true})

	case "workflow.test":
		var in struct {
			WorkflowID string `json:"workflowId"`
			AgentID    string `json:"agentId"`
		}
		if err := json.Unmarshal(payload, &in); err != nil {
			return nil, errors.New("参数格式错误")
		}
		wf := w.store.getWorkflow(strings.TrimSpace(in.WorkflowID))
		if wf == nil {
			return nil, errors.New("工作流不存在")
		}
		agents, _, err := w.fetchFlyLanAgents(ctx)
		if err != nil {
			return nil, errors.New("无法读取 FlyLan 电脑列表：" + err.Error())
		}
		var target *flyLanAgent
		for i := range agents {
			if agents[i].ID == strings.TrimSpace(in.AgentID) {
				target = &agents[i]
				break
			}
		}
		if target == nil {
			return nil, errors.New("未找到所选目标电脑")
		}
		if !target.Online {
			return nil, errors.New("所选电脑当前离线")
		}
		if execID := w.wf.activeExecutorID(); execID != "" && target.ID == execID {
			return nil, errors.New("电脑「" + agentDisplayName(*target) + "」当前是副机执行器，不能作为目标测试")
		}
		var matchedRadar *radarInstanceView
		radars, _ := w.fetchRadarInstances(ctx)
		bindings := w.store.getRadarBindings()
		for i := range radars {
			if a, _ := resolveRadarAgent(radars[i], agents, bindings); a != nil && a.ID == target.ID {
				matchedRadar = &radars[i]
				break
			}
		}
		fields := map[string]string{}
		if matchedRadar != nil {
			fields = radarFields(*matchedRadar)
		} else {
			fields = pcStateFields(*target)
		}
		run, err := w.wf.launchRun(ctx, *wf, *target, matchedRadar, fields, "手动测试触发", true, "")
		if err != nil {
			return nil, err
		}
		return marshal(map[string]any{"ok": true, "run": run})

	case "workflow.resetCircuit":
		var in struct {
			WorkflowID string `json:"workflowId"`
			AgentID    string `json:"agentId"`
		}
		if len(payload) > 0 {
			_ = json.Unmarshal(payload, &in)
		}
		n := w.store.resetCircuit(strings.TrimSpace(in.WorkflowID), strings.TrimSpace(in.AgentID))
		return marshal(map[string]any{"ok": true, "reset": n})

	case "workflow.clearRuns":
		n := w.store.clearFinishedWorkflowRuns()
		return marshal(map[string]any{"ok": true, "removed": n})

	case "workflow.saveBindings":
		var in struct {
			Bindings map[string]string `json:"bindings"`
		}
		if err := json.Unmarshal(payload, &in); err != nil {
			return nil, errors.New("参数格式错误")
		}
		saved := w.store.saveRadarBindings(in.Bindings)
		return marshal(map[string]any{"ok": true, "bindings": saved})
	}
	return nil, errors.New("unknown method " + method)
}
