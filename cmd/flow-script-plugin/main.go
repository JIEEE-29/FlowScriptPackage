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
	pluginVersion = "0.2.0-pre.3"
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
	if err := sdk.NewServer(*id, *version, w).Serve(ctx, *socket); err != nil {
		log.Fatal(err)
	}
}

type flyLanAgent struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Alias   string `json:"alias,omitempty"`
	OS      string `json:"os,omitempty"`
	Version string `json:"version,omitempty"`
	Online  bool   `json:"online"`
	Control bool   `json:"control,omitempty"`
	Addr    string `json:"addr,omitempty"`
}

type worker struct {
	dir        string
	store      *store
	callPlugin func(ctx context.Context, pluginID, method string, payload json.RawMessage) (json.RawMessage, error)
}

func newWorker(dir string) (*worker, error) {
	st, err := newStore(dir)
	if err != nil {
		return nil, err
	}
	return &worker{
		dir:        dir,
		store:      st,
		callPlugin: sdk.CallPlugin,
	}, nil
}

func (w *worker) fetchFlyLanAgents(ctx context.Context) ([]flyLanAgent, error) {
	cctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	raw, err := w.callPlugin(cctx, "fly.lan", "agent.list", json.RawMessage(`{}`))
	if err != nil {
		// Backward-compatible fallback to wall.state on older FlyLan 1.2.1
		raw, err = w.callPlugin(cctx, "fly.lan", "wall.state", json.RawMessage(`{}`))
		if err != nil {
			return nil, err
		}
	}
	var out struct {
		Agents []flyLanAgent `json:"agents"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out.Agents, nil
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
		agents, agentErr := w.fetchFlyLanAgents(ctx)
		if agents == nil {
			agents = []flyLanAgent{}
		}
		origin := cleanOrigin(in.Origin)
		apiURL := prefix
		if origin != "" {
			apiURL = origin + prefix
		}
		resp := map[string]any{
			"flows":         w.store.listFlowSummaries(),
			"agents":        agents,
			"jobs":          w.store.listJobs(),
			"runners":       w.store.listRunners(),
			"runnerPackage": w.store.runnerPackage(),
			"executor":      w.store.getExecutor(),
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
		agents, _ := w.fetchFlyLanAgents(ctx)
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
	}
	return nil, errors.New("unknown method " + method)
}
