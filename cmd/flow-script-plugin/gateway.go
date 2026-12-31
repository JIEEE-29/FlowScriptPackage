package main

import (
	"context"
	"encoding/json"
	"net/http"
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
		if rid != "" {
			w.store.touchRunner(rid, rname, host)
		}
		agents, err := w.fetchFlyLanAgents(r.Context())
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
		agents, err := w.fetchFlyLanAgents(r.Context())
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
		if rid == "" {
			rid = "runner_default"
		}
		w.store.touchRunner(rid, rname, host)

		claimed, stops := w.store.claimPending(rid, rname)
		if len(claimed) == 0 && len(stops) == 0 {
			timer := time.NewTimer(10 * time.Second)
			defer timer.Stop()
			select {
			case <-r.Context().Done():
				return
			case <-w.store.notifyCh:
				claimed, stops = w.store.claimPending(rid, rname)
			case <-timer.C:
			}
		}
		w.store.touchRunner(rid, rname, host)
		writeJSON(rw, http.StatusOK, map[string]any{"ok": true, "jobs": claimed, "stopIds": stops})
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

	return mux
}
