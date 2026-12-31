package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"
)

func (w *worker) runnerAuthOK(r *http.Request) bool {
	tok := strings.TrimSpace(r.Header.Get("X-Flow-Token"))
	if tok == "" {
		if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
			tok = strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
		}
	}
	if tok == "" {
		tok = strings.TrimSpace(r.URL.Query().Get("token"))
	}
	return w.store.tokenOK(tok)
}

func writeJSON(rw http.ResponseWriter, code int, v any) {
	rw.Header().Set("Content-Type", "application/json; charset=utf-8")
	rw.Header().Set("Cache-Control", "no-store")
	rw.WriteHeader(code)
	_ = json.NewEncoder(rw).Encode(v)
}

func (w *worker) webHandler() http.Handler {
	mux := http.NewServeMux()

	// Ping & runner heartbeat + live FlyLan agent list
	mux.HandleFunc("/api/runner/ping", func(rw http.ResponseWriter, r *http.Request) {
		if !w.runnerAuthOK(r) {
			writeJSON(rw, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		rid := strings.TrimSpace(r.URL.Query().Get("runnerId"))
		rname := strings.TrimSpace(r.URL.Query().Get("name"))
		host := strings.TrimSpace(r.URL.Query().Get("hostname"))
		ver := strings.TrimSpace(r.URL.Query().Get("version"))
		if rid != "" {
			w.store.touchRunner(rid, rname, host, ver)
		}
		agents, _, err := w.fetchFlyLanAgents(r.Context())
		if err != nil {
			writeJSON(rw, http.StatusOK, map[string]any{"ok": true, "agents": []any{}, "flylanError": err.Error()})
			return
		}
		writeJSON(rw, http.StatusOK, map[string]any{"ok": true, "agents": agents})
	})

	// List FlyLan agents for desktop FlowScriptStudio target picker
	mux.HandleFunc("/api/runner/agents", func(rw http.ResponseWriter, r *http.Request) {
		if !w.runnerAuthOK(r) {
			writeJSON(rw, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		agents, _, err := w.fetchFlyLanAgents(r.Context())
		if err != nil {
			writeJSON(rw, http.StatusBadGateway, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(rw, http.StatusOK, map[string]any{"ok": true, "agents": agents})
	})

	// List flows or upload a flow directly from desktop FlowScriptStudio
	mux.HandleFunc("/api/runner/flows", func(rw http.ResponseWriter, r *http.Request) {
		if !w.runnerAuthOK(r) {
			writeJSON(rw, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		if r.Method == http.MethodGet {
			writeJSON(rw, http.StatusOK, map[string]any{"ok": true, "flows": w.store.listFlowSummaries()})
			return
		}
		if r.Method == http.MethodPost {
			r.Body = http.MaxBytesReader(rw, r.Body, 16<<20)
			var in FlowItem
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
				writeJSON(rw, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
				return
			}
			saved, err := w.store.saveFlow(in)
			if err != nil {
				writeJSON(rw, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
				return
			}
			writeJSON(rw, http.StatusOK, map[string]any{"ok": true, "flow": saved})
			return
		}
		writeJSON(rw, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
	})

	// Long-poll for pending jobs and stop requests (LAN Runner calls this in a loop)
	mux.HandleFunc("/api/runner/poll", func(rw http.ResponseWriter, r *http.Request) {
		if !w.runnerAuthOK(r) {
			writeJSON(rw, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		rid := strings.TrimSpace(r.URL.Query().Get("runnerId"))
		rname := strings.TrimSpace(r.URL.Query().Get("name"))
		host := strings.TrimSpace(r.URL.Query().Get("hostname"))
		ver := strings.TrimSpace(r.URL.Query().Get("version"))
		if rid == "" {
			rid = "runner_default"
		}
		w.store.touchRunner(rid, rname, host, ver)

		claimed, stops, disabled, selfStop := w.store.claimPending(rid, rname)
		if len(claimed) == 0 && len(stops) == 0 && !disabled && !selfStop {
			timer := time.NewTimer(10 * time.Second)
			defer timer.Stop()
			select {
			case <-r.Context().Done():
				return
			case <-w.store.notifyCh:
				claimed, stops, disabled, selfStop = w.store.claimPending(rid, rname)
			case <-timer.C:
			}
		}
		w.store.touchRunner(rid, rname, host, ver)
		writeJSON(rw, http.StatusOK, map[string]any{
			"ok":       true,
			"jobs":     claimed,
			"stopIds":  stops,
			"disabled": disabled,
			"selfStop": selfStop,
		})
	})

	// Runner reports job logs, variables, and completion status
	mux.HandleFunc("/api/runner/job/", func(rw http.ResponseWriter, r *http.Request) {
		if !w.runnerAuthOK(r) {
			writeJSON(rw, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		if r.Method != http.MethodPost {
			writeJSON(rw, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, "/api/runner/job/")
		parts := strings.Split(rest, "/")
		if len(parts) != 2 || parts[1] != "event" {
			writeJSON(rw, http.StatusNotFound, map[string]any{"ok": false, "error": "not found"})
			return
		}
		jobID := parts[0]
		var in struct {
			Type    string         `json:"type"`
			Level   string         `json:"level"`
			Message string         `json:"message"`
			Status  string         `json:"status"`
			Error   string         `json:"error"`
			VarsOut map[string]any `json:"varsOut"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			writeJSON(rw, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		ok := w.store.recordJobEvent(jobID, in.Type, in.Level, in.Message, in.Status, in.Error, in.VarsOut)
		writeJSON(rw, http.StatusOK, map[string]any{"ok": ok})
	})

	// Proxy one atomic primitive to an online FlyLan agent via sdk.CallPlugin("fly.lan", "agent.exec")
	mux.HandleFunc("/api/runner/agent/", func(rw http.ResponseWriter, r *http.Request) {
		if !w.runnerAuthOK(r) {
			writeJSON(rw, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		if r.Method != http.MethodPost {
			writeJSON(rw, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, "/api/runner/agent/")
		parts := strings.Split(rest, "/")
		if len(parts) != 2 || parts[1] != "exec" || parts[0] == "" {
			writeJSON(rw, http.StatusNotFound, map[string]any{"ok": false, "error": "not found"})
			return
		}
		agentID := parts[0]
		var req struct {
			Action string          `json:"action"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(rw, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		execCtx, cancel := context.WithTimeout(r.Context(), 35*time.Second)
		defer cancel()
		raw, err := w.execFlyLanAgent(execCtx, agentID, req.Action, req.Params)
		if err != nil {
			writeJSON(rw, http.StatusBadGateway, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		rw.Header().Set("Content-Type", "application/json; charset=utf-8")
		rw.Header().Set("Cache-Control", "no-store")
		rw.WriteHeader(http.StatusOK)
		_, _ = rw.Write(raw)
	})

	// Serve or upload the hosted FlowRunner_Win10.zip package over LAN/HTTPS
	mux.HandleFunc("/api/runner/bundle", func(rw http.ResponseWriter, r *http.Request) {
		if !w.runnerAuthOK(r) {
			writeJSON(rw, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		switch r.Method {
		case http.MethodGet, http.MethodHead:
			pkg := w.store.runnerPackage()
			if pkg == nil {
				writeJSON(rw, http.StatusNotFound, map[string]any{"ok": false, "error": "尚未上传执行器包"})
				return
			}
			f, err := os.Open(w.store.runnerBundlePath())
			if err != nil {
				writeJSON(rw, http.StatusNotFound, map[string]any{"ok": false, "error": "执行器包文件不存在"})
				return
			}
			defer f.Close()
			st, err := f.Stat()
			if err != nil {
				writeJSON(rw, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
				return
			}
			rw.Header().Set("Content-Type", "application/zip")
			rw.Header().Set("Cache-Control", "no-store")
			rw.Header().Set("X-Bundle-SHA256", pkg.SHA256)
			rw.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, pkg.Filename))
			http.ServeContent(rw, r, pkg.Filename, st.ModTime(), f)
		case http.MethodPost:
			r.Body = http.MaxBytesReader(rw, r.Body, maxRunnerBundleBytes+8<<20)
			fname := strings.TrimSpace(r.URL.Query().Get("filename"))
			ver := strings.TrimSpace(r.URL.Query().Get("version"))
			var reader = r.Body
			if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data") {
				file, hdr, err := r.FormFile("file")
				if err != nil {
					writeJSON(rw, http.StatusBadRequest, map[string]any{"ok": false, "error": "缺少 file 字段"})
					return
				}
				defer file.Close()
				if fname == "" && hdr != nil {
					fname = hdr.Filename
				}
				if ver == "" {
					ver = strings.TrimSpace(r.FormValue("version"))
				}
				reader = file
			}
			meta, err := w.store.saveRunnerBundleFromReader(fname, ver, reader)
			if err != nil {
				writeJSON(rw, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
				return
			}
			writeJSON(rw, http.StatusOK, map[string]any{"ok": true, "runnerPackage": meta})
		default:
			writeJSON(rw, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
		}
	})

	// Receive live remote deployment progress/errors from deploy.ps1 on the chosen FlyLan PC
	mux.HandleFunc("/api/runner/deploy-status", func(rw http.ResponseWriter, r *http.Request) {
		if !w.runnerAuthOK(r) {
			writeJSON(rw, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		if r.Method != http.MethodPost {
			writeJSON(rw, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
			return
		}
		var in struct {
			RunnerID      string `json:"runnerId"`
			Stage         string `json:"stage"`
			Status        string `json:"status"`
			Message       string `json:"message"`
			InstalledHash string `json:"installedHash"`
			InstalledVer  string `json:"installedVer"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			writeJSON(rw, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		w.store.updateExecutorStage(in.RunnerID, in.Stage, in.Status, in.Message, in.InstalledHash, in.InstalledVer)
		writeJSON(rw, http.StatusOK, map[string]any{"ok": true})
	})

	return mux
}
