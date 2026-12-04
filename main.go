package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var idPattern = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

type config struct {
	WSURL          string `json:"ws_url"`
	Max            int    `json:"max_connections"`
	DelayMS        int    `json:"delay_ms"`
	HTTPURL        string `json:"http_url"`
	HTTPMode       string `json:"http_mode"`
	HTTPIntervalMS int    `json:"http_interval_ms"`
}
type event struct {
	Type         string  `json:"type"`
	RunID        string  `json:"run_id"`
	At           string  `json:"timestamp"`
	Attempt      int     `json:"attempt,omitempty"`
	Protocol     string  `json:"protocol,omitempty"`
	Outcome      string  `json:"outcome,omitempty"`
	DurationMS   int64   `json:"duration_ms,omitempty"`
	Status       int     `json:"status,omitempty"`
	CloseCode    int     `json:"close_code,omitempty"`
	Error        string  `json:"error,omitempty"`
	Open         int     `json:"open"`
	Connecting   int     `json:"connecting"`
	Closed       int     `json:"closed"`
	Failed       int     `json:"failed"`
	HTTPAttempts int     `json:"http_attempts"`
	HTTPSuccess  int     `json:"http_success"`
	HTTPFailure  int     `json:"http_failure"`
	Config       *config `json:"config,omitempty"`
}
type run struct {
	id           string
	cfg          config
	ctx          context.Context
	cancel       context.CancelFunc
	done         chan struct{}
	mu           sync.Mutex
	sockets      map[int]*websocket.Conn
	subscribers  map[chan event]struct{}
	connecting   int
	socketWG     sync.WaitGroup
	httpWG       sync.WaitGroup
	state        event
	attempts     int
	closed       int
	failed       int
	httpAttempts int
	httpSuccess  int
	httpFailure  int
}

var runs = struct {
	sync.Mutex
	m map[string]*run
}{m: map[string]*run{}}
var logger = slog.New(slog.NewJSONHandler(&slogWriter{}, &slog.HandlerOptions{Level: slog.LevelInfo}))

type slogWriter struct{}

func (*slogWriter) Write(p []byte) (int, error) { return fmt.Print(string(p)) }

func main() {
	basePath := strings.TrimSuffix(strings.TrimSpace(os.Getenv("APP_BASE_PATH")), "/")
	if basePath == "/" {
		basePath = ""
	} else if basePath != "" && !strings.HasPrefix(basePath, "/") {
		basePath = "/" + basePath
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/", dashboard)
	mux.HandleFunc("/test-target/health", testTargetHealth)
	mux.HandleFunc("/test-target/ws", testTargetWebSocket)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/api/runs", apiRuns)
	mux.HandleFunc("/api/runs/", runAPI)
	mux.HandleFunc("/api/client-events", apiClientEvents)
	addr := ":8080"
	logger.Info("server_start", "addr", addr, "base_path", basePath)
	if err := http.ListenAndServe(addr, logRequest(withBasePath(basePath, mux))); err != nil {
		logger.Error("server_exit", "error", err.Error())
	}
}

func withBasePath(basePath string, next http.Handler) http.Handler {
	if basePath == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		if r.URL.Path != basePath && !strings.HasPrefix(r.URL.Path, basePath+"/") {
			http.NotFound(w, r)
			return
		}
		request := r.Clone(r.Context())
		request.URL.Path = strings.TrimPrefix(request.URL.Path, basePath)
		if request.URL.Path == "" {
			request.URL.Path = "/"
		}
		next.ServeHTTP(w, request)
	})
}

func testTargetHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func testTargetWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	for {
		messageType, payload, readErr := conn.ReadMessage()
		if readErr != nil {
			return
		}
		if messageType != websocket.TextMessage {
			continue
		}
		var message struct {
			Type        string `json:"type"`
			RunID       string `json:"run_id"`
			Attempt     int    `json:"attempt"`
			HeartbeatID int    `json:"heartbeat_id"`
		}
		if json.Unmarshal(payload, &message) == nil && message.Type == "ping" {
			if err = conn.WriteJSON(map[string]any{"type": "pong", "run_id": message.RunID, "attempt": message.Attempt, "heartbeat_id": message.HeartbeatID}); err != nil {
				return
			}
		}
	}
}
func logRequest(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { next.ServeHTTP(w, r) })
}
func dashboard(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(page))
}
func apiRuns(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "method not allowed", 405)
		return
	}
	var req struct {
		RunID  string `json:"run_id"`
		Config config `json:"config"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", 400)
		return
	}
	c := req.Config
	if !idPattern.MatchString(req.RunID) {
		http.Error(w, "run_id must be a UUID", 400)
		return
	}
	wu, err := url.Parse(c.WSURL)
	if err != nil || (wu.Scheme != "ws" && wu.Scheme != "wss") || wu.Host == "" {
		http.Error(w, "websocket URL must use ws:// or wss://", 400)
		return
	}
	hu, err := url.Parse(c.HTTPURL)
	if err != nil || (hu.Scheme != "http" && hu.Scheme != "https") || hu.Host == "" {
		http.Error(w, "HTTP URL must use http:// or https://", 400)
		return
	}
	if c.Max < 1 || c.Max > 500 {
		http.Error(w, "max_connections must be between 1 and 500", 400)
		return
	}
	if c.DelayMS < 100 || c.DelayMS > 60000 {
		http.Error(w, "delay_ms must be between 100 and 60000", 400)
		return
	}
	if c.HTTPMode != "after_each" && c.HTTPMode != "interval" {
		http.Error(w, "invalid HTTP mode", 400)
		return
	}
	if c.HTTPMode == "interval" && (c.HTTPIntervalMS < 100 || c.HTTPIntervalMS > 60000) {
		http.Error(w, "HTTP interval must be between 100 and 60000 ms", 400)
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	rr := &run{id: req.RunID, cfg: c, ctx: ctx, cancel: cancel, done: make(chan struct{}), sockets: map[int]*websocket.Conn{}, subscribers: map[chan event]struct{}{}}
	runs.Lock()
	if _, ok := runs.m[req.RunID]; ok {
		runs.Unlock()
		cancel()
		http.Error(w, "run ID already exists", 409)
		return
	}
	runs.m[req.RunID] = rr
	runs.Unlock()
	rr.update("run_started", 0, "", "", 0, 0, 0, "", &c)
	logger.Info("run_started", "run_id", req.RunID, "ws_target", sanitize(c.WSURL), "http_target", sanitize(c.HTTPURL), "max_connections", c.Max, "ws_delay_ms", c.DelayMS, "http_mode", c.HTTPMode, "http_interval_ms", c.HTTPIntervalMS)
	go rr.work()
	writeJSON(w, map[string]string{"run_id": req.RunID, "events": "/api/runs/" + req.RunID + "/events"})
}
func runAPI(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/runs/"), "/"), "/")
	if len(parts) < 1 {
		http.NotFound(w, r)
		return
	}
	runs.Lock()
	rr := runs.m[parts[0]]
	runs.Unlock()
	if rr == nil {
		http.Error(w, "run not found", 404)
		return
	}
	if len(parts) == 2 && parts[1] == "events" {
		rr.stream(w, r)
		return
	}
	if len(parts) == 2 && parts[1] == "stop" && r.Method == "POST" {
		rr.stop()
		<-rr.done
		writeJSON(w, map[string]string{"status": "stopped"})
		return
	}
	if len(parts) == 1 && r.Method == "GET" {
		rr.mu.Lock()
		state := rr.state
		rr.mu.Unlock()
		writeJSON(w, state)
		return
	}
	http.NotFound(w, r)
}
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

type clientEvent struct {
	Type         string `json:"type"`
	RunID        string `json:"run_id"`
	At           string `json:"timestamp"`
	Attempt      int    `json:"attempt"`
	Protocol     string `json:"protocol"`
	Outcome      string `json:"outcome"`
	DurationMS   int64  `json:"duration_ms"`
	Status       int    `json:"status"`
	CloseCode    int    `json:"close_code"`
	Error        string `json:"error"`
	Target       string `json:"target"`
	Open         int    `json:"open"`
	Connecting   int    `json:"connecting"`
	Closed       int    `json:"closed"`
	Failed       int    `json:"failed"`
	HTTPAttempts int    `json:"http_attempts"`
	HTTPSuccess  int    `json:"http_success"`
	HTTPFailure  int    `json:"http_failure"`
}

func apiClientEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var e clientEvent
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&e); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}
	if !idPattern.MatchString(e.RunID) || e.Attempt < 0 || e.DurationMS < 0 || e.Open < 0 || e.Connecting < 0 || e.Closed < 0 || e.Failed < 0 {
		http.Error(w, "invalid event", http.StatusBadRequest)
		return
	}
	allowedTypes := map[string]bool{
		"run_started": true, "websocket_attempt_started": true, "websocket_open": true,
		"websocket_attempt_failed": true, "websocket_closed": true,
		"websocket_heartbeat_sent": true, "websocket_heartbeat_received": true,
		"http_attempt_started": true, "http_attempt_completed": true,
		"run_stopping": true, "run_stopped": true,
	}
	if !allowedTypes[e.Type] || (e.Protocol != "" && e.Protocol != "websocket" && e.Protocol != "http") {
		http.Error(w, "invalid event", http.StatusBadRequest)
		return
	}
	if len(e.Error) > 512 {
		e.Error = e.Error[:512]
	}
	target := ""
	if e.Target != "" {
		target = sanitize(e.Target)
	}
	logger.Info("browser_test_event",
		"event", e.Type, "run_id", e.RunID, "client_timestamp", e.At,
		"attempt", e.Attempt, "protocol", e.Protocol, "outcome", e.Outcome,
		"target", target, "duration_ms", e.DurationMS,
		"status", e.Status, "close_code", e.CloseCode, "error", e.Error,
		"open", e.Open, "connecting", e.Connecting, "closed", e.Closed,
		"failed", e.Failed, "http_attempts", e.HTTPAttempts,
		"http_success", e.HTTPSuccess, "http_failure", e.HTTPFailure)
	w.WriteHeader(http.StatusNoContent)
}

func sanitize(raw string) string {
	u, e := url.Parse(raw)
	if e != nil {
		return "invalid-target"
	}
	u.User = nil
	q := u.Query()
	for k := range q {
		name := strings.ToLower(k)
		sensitive := []string{"token", "key", "secret", "auth", "password", "passwd", "credential", "session", "cookie", "signature", "sig"}
		for _, marker := range sensitive {
			if strings.Contains(name, marker) {
				q.Set(k, "REDACTED")
				break
			}
		}
	}
	u.RawQuery = q.Encode()
	return u.String()
}
func (rr *run) update(kind string, attempt int, protocol, outcome string, d time.Duration, status, code int, errText string, c *config) {
	var safeConfig *config
	if c != nil {
		safe := *c
		safe.WSURL = sanitize(safe.WSURL)
		safe.HTTPURL = sanitize(safe.HTTPURL)
		safeConfig = &safe
	}
	rr.mu.Lock()
	rr.state = event{Type: kind, RunID: rr.id, At: time.Now().UTC().Format(time.RFC3339Nano), Attempt: attempt, Protocol: protocol, Outcome: outcome, DurationMS: d.Milliseconds(), Status: status, CloseCode: code, Error: errText, Open: len(rr.sockets), Connecting: rr.connecting, Closed: rr.closed, Failed: rr.failed, HTTPAttempts: rr.httpAttempts, HTTPSuccess: rr.httpSuccess, HTTPFailure: rr.httpFailure, Config: safeConfig}
	ev := rr.state
	subs := make([]chan event, 0, len(rr.subscribers))
	for ch := range rr.subscribers {
		subs = append(subs, ch)
	}
	rr.mu.Unlock()
	logger.Info(kind, "run_id", rr.id, "attempt", attempt, "protocol", protocol, "outcome", outcome, "target", targetFor(rr.cfg, protocol), "duration_ms", d.Milliseconds(), "status", status, "close_code", code, "error", errText, "open", ev.Open, "closed", ev.Closed, "failed", ev.Failed, "http_attempts", ev.HTTPAttempts, "http_success", ev.HTTPSuccess, "http_failure", ev.HTTPFailure)
	for _, ch := range subs {
		select {
		case ch <- ev:
		default:
		}
	}
}
func targetFor(c config, p string) string {
	if p == "http" {
		return sanitize(c.HTTPURL)
	}
	return sanitize(c.WSURL)
}
func (rr *run) work() {
	if rr.cfg.HTTPMode == "interval" {
		rr.httpWG.Add(1)
		go func() { defer rr.httpWG.Done(); rr.httpLoop() }()
	}
	t := time.NewTicker(time.Duration(rr.cfg.DelayMS) * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-rr.ctx.Done():
			rr.mu.Lock()
			for _, c := range rr.sockets {
				_ = c.Close()
			}
			rr.sockets = map[int]*websocket.Conn{}
			rr.mu.Unlock()
			rr.socketWG.Wait()
			rr.httpWG.Wait()
			rr.update("run_stopped", 0, "", "stopped", 0, 0, 0, "", nil)
			logger.Info("run_summary", "run_id", rr.id, "attempts", rr.attempts, "open", 0, "closed", rr.closed, "failed", rr.failed, "http_attempts", rr.httpAttempts)
			runs.Lock()
			delete(runs.m, rr.id)
			runs.Unlock()
			close(rr.done)
			return
		case <-t.C:
			if rr.ctx.Err() != nil {
				continue
			}
			rr.mu.Lock()
			can := len(rr.sockets)+rr.connecting < rr.cfg.Max
			n := rr.attempts
			if can {
				rr.attempts++
				n = rr.attempts
				rr.connecting++
				rr.socketWG.Add(1)
			}
			rr.mu.Unlock()
			if !can {
				continue
			}
			rr.update("websocket_attempt_started", n, "websocket", "started", 0, 0, 0, "", nil)
			go func(attempt int) { defer rr.socketWG.Done(); rr.connect(attempt) }(n)
			if rr.cfg.HTTPMode == "after_each" {
				rr.httpCheck(n)
			}
		}
	}
}
func (rr *run) connect(n int) {
	started := time.Now()
	d := websocket.Dialer{HandshakeTimeout: 8 * time.Second}
	headers := http.Header{"X-Test-Run-ID": []string{rr.id}, "X-Test-Attempt": []string{fmt.Sprint(n)}}
	c, resp, err := d.DialContext(rr.ctx, rr.cfg.WSURL, headers)
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	rr.mu.Lock()
	rr.connecting--
	if rr.ctx.Err() != nil && err == nil {
		rr.mu.Unlock()
		_ = c.Close()
		rr.update("websocket_attempt_completed", n, "websocket", "canceled", time.Since(started), status, 0, "canceled", nil)
		return
	}
	if err != nil {
		rr.failed++
		rr.mu.Unlock()
		rr.update("websocket_attempt_completed", n, "websocket", "failed", time.Since(started), status, 0, concise(err), nil)
		return
	}
	rr.sockets[n] = c
	rr.mu.Unlock()
	rr.update("websocket_open", n, "websocket", "open", time.Since(started), status, 0, "", nil)
	var readErr error
	for {
		_, _, readErr = c.ReadMessage()
		if readErr != nil {
			break
		}
	}
	closeCode := 0
	closeReason := ""
	var ce *websocket.CloseError
	if errors.As(readErr, &ce) {
		closeCode = ce.Code
		closeReason = ce.Text
	}
	_ = c.Close()
	rr.mu.Lock()
	delete(rr.sockets, n)
	rr.closed++
	rr.mu.Unlock()
	if closeReason == "" {
		closeReason = concise(readErr)
	}
	rr.update("websocket_closed", n, "websocket", "closed", time.Since(started), 0, closeCode, closeReason, nil)
}
func concise(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	var networkError net.Error
	if errors.As(err, &networkError) {
		if networkError.Timeout() {
			return "network timeout"
		}
		return "network error"
	}
	return fmt.Sprintf("%T", err)
}
func (rr *run) httpLoop() {
	t := time.NewTicker(time.Duration(rr.cfg.HTTPIntervalMS) * time.Millisecond)
	defer t.Stop()
	var n int
	for {
		select {
		case <-rr.ctx.Done():
			return
		case <-t.C:
			n++
			rr.httpCheck(n)
		}
	}
}
func (rr *run) httpCheck(n int) {
	if rr.ctx.Err() != nil {
		return
	}
	started := time.Now()
	rr.update("http_attempt_started", n, "http", "started", 0, 0, 0, "", nil)
	ctx, cancel := context.WithTimeout(rr.ctx, 10*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", rr.cfg.HTTPURL, nil)
	req.Header.Set("X-Test-Run-ID", rr.id)
	req.Header.Set("X-Test-Attempt", fmt.Sprint(n))
	resp, err := http.DefaultClient.Do(req)
	status := 0
	outcome := "success"
	e := ""
	if err != nil {
		outcome = "failed"
		e = concise(err)
	} else {
		status = resp.StatusCode
		_ = resp.Body.Close()
		if status >= 400 {
			outcome = "failed"
			e = fmt.Sprintf("HTTP status %d", status)
		}
	}
	rr.mu.Lock()
	rr.httpAttempts++
	if outcome == "success" {
		rr.httpSuccess++
	} else {
		rr.httpFailure++
	}
	rr.mu.Unlock()
	rr.update("http_attempt_completed", n, "http", outcome, time.Since(started), status, 0, e, nil)
}
func (rr *run) stream(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", 500)
		return
	}
	ch := make(chan event, 64)
	rr.mu.Lock()
	rr.subscribers[ch] = struct{}{}
	initial := rr.state
	rr.mu.Unlock()
	defer func() { rr.mu.Lock(); delete(rr.subscribers, ch); rr.mu.Unlock() }()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	b, _ := json.Marshal(initial)
	fmt.Fprintf(w, "data: %s\n\n", b)
	fl.Flush()
	for {
		select {
		case <-r.Context().Done():
			return
		case ev := <-ch:
			b, _ := json.Marshal(ev)
			fmt.Fprintf(w, "data: %s\n\n", b)
			fl.Flush()
		}
	}
}
func (rr *run) stop() { rr.cancel(); rr.update("stop_requested", 0, "", "requested", 0, 0, 0, "", nil) }

const page = `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Connection Tester</title><style>
:root{font:15px system-ui;color:#17212b;background:#f3f6f8}body{max-width:1080px;margin:32px auto;padding:0 18px}h1{margin-bottom:4px}p{color:#596a77}.card{background:white;border:1px solid #dce4e8;border-radius:12px;padding:20px;margin:16px 0;box-shadow:0 2px 8px #11223309}.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px}label{display:block;font-weight:600}input,select{box-sizing:border-box;width:100%;margin-top:5px;padding:10px;border:1px solid #bdc9d0;border-radius:7px}button{padding:10px 18px;border:0;border-radius:7px;background:#126b62;color:white;font-weight:700;cursor:pointer;margin:12px 8px 0 0}button.secondary{background:#465565}button:disabled{opacity:.5}.stats{display:flex;flex-wrap:wrap;gap:12px}.stat{background:#f4f8f8;padding:12px 16px;border-radius:8px;min-width:105px}.stat b{display:block;font-size:23px}canvas{display:block;width:100%;height:300px;border:1px solid #e0e7e9;border-radius:8px;background:#fff}.chart-caption{margin:-8px 0 14px;font-size:13px}.chart-meta{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;margin:0 0 10px;font-size:13px;color:#51616d}.legend{display:flex;gap:18px;flex-wrap:wrap}.legend-item{display:inline-flex;align-items:center;gap:7px}.legend-line{display:inline-block;width:20px;height:3px;border-radius:2px;background:#08796c}.legend-limit{display:inline-block;width:20px;border-top:2px dashed #e39b34}#chart-readout{font-weight:650;color:#243640}#events{height:220px;overflow:auto;background:#111b24;color:#c8e5d7;padding:12px;border-radius:8px;font:12px ui-monospace,monospace;white-space:pre-wrap}#runid{font-family:monospace;overflow-wrap:anywhere}.hint{font-size:13px}@media(max-width:680px){.grid{grid-template-columns:1fr}}
</style></head><body><h1>WebSocket and HTTP connection tester</h1><p>WebSocket and HTTP checks run from this browser and are recorded in the backend logs. Heartbeats send JSON ping messages; the target must reply with a matching pong. Cross-origin HTTP targets must allow CORS. Use only targets you are authorized to test.</p><section class="card"><div class="grid"><label>WebSocket target URL<input id="ws"></label><label>Maximum open connections<input id="max" type="number" min="1" max="500" value="5"></label><label>Delay between WebSocket attempts (ms)<input id="delay" type="number" min="100" value="1000"></label><label>Heartbeat interval (seconds; 0 disables)<input id="heartbeat" type="number" min="0" max="300" value="25"></label><label>HTTP check URL<input id="http"></label><label>HTTP check mode<select id="mode"><option value="after_each">After each WebSocket attempt</option><option value="interval">Independent interval</option></select></label><label>HTTP interval (ms)<input id="interval" type="number" min="100" value="2000"></label></div><button id="start">Start run</button><button id="stop" class="secondary" disabled>Stop</button><button id="reset" class="secondary">Reset display</button><p class="hint">Run ID: <span id="runid">—</span> <button class="secondary" id="copy" style="margin:0 0 0 8px;padding:5px 10px">Copy</button></p></section><section class="card"><div class="stats"><div class="stat">Open<b id="open">0</b></div><div class="stat">Connecting<b id="connecting">0</b></div><div class="stat">Closed<b id="closed">0</b></div><div class="stat">Failed<b id="failed">0</b></div><div class="stat">HTTP attempts<b id="ha">0</b></div><div class="stat">HTTP success / failed<b id="hs">0 / 0</b></div><div class="stat">Latest HTTP<b id="latest">—</b></div></div></section><section class="card"><h2>Open WebSocket connections</h2><p class="chart-caption">Connection count over the last 60 seconds. The dashed guide marks your configured maximum.</p><div class="chart-meta"><div class="legend"><span class="legend-item"><i class="legend-line"></i>Open connections</span><span class="legend-item"><i class="legend-limit"></i>Configured maximum</span></div><span id="chart-readout">0 / 5 open · waiting for run</span></div><canvas id="graph" width="1000" height="300" role="img" aria-label="Time series of open WebSocket connections over the last 60 seconds"></canvas></section><section class="card"><h2>Run events</h2><div id="events"></div></section><script>
const $ = id => document.getElementById(id);
const basePath = location.pathname.replace(/\/+$/, '');
$('ws').value = (location.protocol === 'https:' ? 'wss:' : 'ws:') + '//' + location.host + basePath + '/test-target/ws';
$('http').value = location.origin + basePath + '/test-target/health';
let active = false, sockets = new Map(), points = [], latestId = '', configuredMax = 5;
let attemptCount = 0, closedCount = 0, failedCount = 0, httpAttempts = 0, httpSuccess = 0, httpFailure = 0;
let attemptTimer = null, httpTimer = null, stopEventLogged = false, intervalHTTPAttempt = 0;
const counts = () => ({open: [...sockets.values()].filter(s => s.opened && !s.closed).length, connecting: [...sockets.values()].filter(s => !s.opened && !s.closed).length});
function recordPoint(e) { const t = Date.parse(e.timestamp) || Date.now(), v = e.open ?? 0, last = points[points.length - 1]; if (!last || last.v !== v || t - last.t >= 1000) points.push({v,t}); points = points.filter(p => p.t >= t - 60000).slice(-180); }
function publish(type, attempt, protocol, outcome, duration, status, error) {
  const c = counts();
  const e = {timestamp:new Date().toISOString(), run_id:latestId, type, attempt, protocol, outcome, duration_ms:duration || 0, status:status || 0, error:error || '', open:c.open, connecting:c.connecting, closed:closedCount, failed:failedCount, http_attempts:httpAttempts, http_success:httpSuccess, http_failure:httpFailure};
  $('open').textContent=e.open; $('connecting').textContent=e.connecting; $('closed').textContent=e.closed; $('failed').textContent=e.failed;
  $('ha').textContent=httpAttempts; $('hs').textContent=httpSuccess+' / '+httpFailure;
  if (protocol === 'http') $('latest').textContent=(status || error || '—')+' · '+(duration || 0)+' ms';
  recordPoint(e); $('chart-readout').textContent=e.open+' / '+configuredMax+' open · '+(active ? new Date(e.timestamp).toLocaleTimeString() : 'stopped'); draw();
  const line=e.timestamp+'  '+e.run_id+'  '+type+(attempt ? ' #'+attempt : '')+(outcome ? ' · '+outcome : '')+(duration ? ' · '+duration+'ms' : '')+(status ? ' · status '+status : '')+(error ? ' · '+error : '');
  $('events').textContent=line+'\n'+$('events').textContent.slice(0,12000);
  fetch(basePath+'/api/client-events',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({...e,target:protocol==='websocket'?$('ws').value:protocol==='http'?$('http').value:''}),keepalive:true}).catch(()=>{});
}
function finishIfStopped() {
  if (!active && sockets.size === 0) {
    if(latestId && !stopEventLogged) { stopEventLogged=true; publish('run_stopped',0,'','stopped'); }
    $('start').disabled=false; $('stop').disabled=true; $('chart-readout').textContent='0 / '+configuredMax+' open · stopped';
  }
}
function openSocket() {
  if (!active) return;
  const c=counts(); if(c.open+c.connecting>=configuredMax) return;
  const attempt=++attemptCount, started=performance.now();
  let ws;
  try { ws=new WebSocket($('ws').value); }
  catch (err) {
    publish('websocket_attempt_started',attempt,'websocket','connecting');
    if ($('mode').value === 'after_each') checkHTTP(attempt);
    failedCount++; publish('websocket_attempt_failed',attempt,'websocket','failed',performance.now()-started,0,err.message); return;
  }
  const record={ws,opened:false,closed:false,started,heartbeatTimer:null,heartbeatSeq:0,pendingHeartbeats:new Map()}; sockets.set(attempt,record);
  publish('websocket_attempt_started',attempt,'websocket','connecting');
  if ($('mode').value === 'after_each') checkHTTP(attempt);
  ws.onopen=()=>{
    if(record.closed) return; record.opened=true; publish('websocket_open',attempt,'websocket','open',performance.now()-started,101);
    const intervalSeconds=+$('heartbeat').value;
    if(intervalSeconds>0) record.heartbeatTimer=setInterval(()=>{
      if(record.closed || ws.readyState!==WebSocket.OPEN) return;
      const heartbeatId=++record.heartbeatSeq, sentAt=performance.now(); record.pendingHeartbeats.set(heartbeatId,sentAt);
      try { ws.send(JSON.stringify({type:'ping',run_id:latestId,attempt,heartbeat_id:heartbeatId})); publish('websocket_heartbeat_sent',attempt,'websocket','ping'); }
      catch(err) { record.pendingHeartbeats.delete(heartbeatId); publish('websocket_heartbeat_sent',attempt,'websocket','send_failed',0,0,err.message); }
    },intervalSeconds*1000);
  };
  ws.onmessage=ev=>{
    let message; try { message=JSON.parse(ev.data); } catch { return; }
    if(message.type!=='pong' || message.run_id!==latestId || message.attempt!==attempt) return;
    const sentAt=record.pendingHeartbeats.get(message.heartbeat_id); if(sentAt===undefined) return;
    record.pendingHeartbeats.delete(message.heartbeat_id); publish('websocket_heartbeat_received',attempt,'websocket','pong',performance.now()-sentAt);
  };
  ws.onerror=()=>{};
  ws.onclose=ev=>{
    if(record.closed) return; record.closed=true; clearInterval(record.heartbeatTimer); sockets.delete(attempt);
    if(record.opened) { closedCount++; publish('websocket_closed',attempt,'websocket','closed',performance.now()-started,0,ev.reason || 'close code '+ev.code); }
    else { failedCount++; publish('websocket_attempt_failed',attempt,'websocket','failed',performance.now()-started,0,ev.reason || 'close code '+ev.code); }
    finishIfStopped();
  };
}
async function checkHTTP(attempt) {
  if (!active) return;
  const started=performance.now(); httpAttempts++;
  publish('http_attempt_started',attempt,'http','started');
  try {
    const response=await fetch($('http').value,{cache:'no-store'});
    const duration=performance.now()-started;
    if(response.ok) { httpSuccess++; publish('http_attempt_completed',attempt,'http','success',duration,response.status); }
    else { httpFailure++; publish('http_attempt_completed',attempt,'http','failed',duration,response.status,'HTTP status '+response.status); }
  } catch(err) { httpFailure++; publish('http_attempt_completed',attempt,'http','failed',performance.now()-started,0,err.message || 'fetch failed (check target CORS policy)'); }
}
function draw(){const c=$('graph'),x=c.getContext('2d'),w=c.width,h=c.height,L=76,R=24,T=22,B=58,pw=w-L-R,ph=h-T-B,now=Date.now(),start=now-60000;const visible=points.filter(p=>p.t>=start);const top=Math.max(5,configuredMax,...visible.map(p=>p.v));const raw=top/4,mag=Math.pow(10,Math.floor(Math.log10(raw))),step=[1,2,5,10].find(v=>v*mag>=raw)*mag,yMax=Math.ceil(top/step)*step;const px=t=>L+Math.max(0,Math.min(1,(t-start)/60000))*pw,py=v=>T+ph-(v/yMax)*ph;x.clearRect(0,0,w,h);x.fillStyle='#fff';x.fillRect(0,0,w,h);x.font='12px system-ui';x.textBaseline='middle';for(let v=0;v<=yMax;v+=step){const y=py(v);x.strokeStyle=v===0?'#99aab3':'#e7edef';x.lineWidth=1;x.beginPath();x.moveTo(L,y);x.lineTo(w-R,y);x.stroke();x.fillStyle='#5e707b';x.textAlign='right';x.fillText(String(v),L-12,y)}const limitY=py(configuredMax);x.save();x.setLineDash([7,5]);x.strokeStyle='#e39b34';x.lineWidth=2;x.beginPath();x.moveTo(L,limitY);x.lineTo(w-R,limitY);x.stroke();x.restore();for(const sec of [60,45,30,15,0]){const xx=L+(60-sec)/60*pw;x.strokeStyle='#e7edef';x.beginPath();x.moveTo(xx,T);x.lineTo(xx,T+ph);x.stroke();x.fillStyle='#5e707b';x.textAlign='center';x.textBaseline='top';x.fillText(sec===0?'now':'−'+sec+'s',xx,T+ph+9)}x.strokeStyle='#a8b7bf';x.beginPath();x.moveTo(L,T);x.lineTo(L,T+ph);x.lineTo(w-R,T+ph);x.stroke();x.save();x.translate(19,T+ph/2);x.rotate(-Math.PI/2);x.fillStyle='#42545e';x.font='600 12px system-ui';x.textAlign='center';x.textBaseline='middle';x.fillText('Open WebSocket connections',0,0);x.restore();x.fillStyle='#42545e';x.font='600 12px system-ui';x.textAlign='center';x.textBaseline='top';x.fillText('Time (last 60 seconds)',L+pw/2,h-20);if(visible.length){x.beginPath();visible.forEach((p,i)=>{const xx=px(p.t),yy=py(p.v);i?x.lineTo(xx,yy):x.moveTo(xx,yy)});const area=x.createLinearGradient(0,T,0,T+ph);area.addColorStop(0,'rgba(8,121,108,.22)');area.addColorStop(1,'rgba(8,121,108,.015)');x.lineTo(px(visible[visible.length-1].t),T+ph);x.lineTo(px(visible[0].t),T+ph);x.closePath();x.fillStyle=area;x.fill();x.beginPath();visible.forEach((p,i)=>{const xx=px(p.t),yy=py(p.v);i?x.lineTo(xx,yy):x.moveTo(xx,yy)});x.strokeStyle='#08796c';x.lineWidth=3;x.lineJoin='round';x.lineCap='round';x.stroke();const last=visible[visible.length-1];x.beginPath();x.arc(px(last.t),py(last.v),4.5,0,Math.PI*2);x.fillStyle='#08796c';x.fill();x.strokeStyle='#fff';x.lineWidth=2;x.stroke()}}
$('start').onclick=()=>{
  if(active) return;
  latestId=crypto.randomUUID(); $('runid').textContent=latestId; $('events').textContent=''; points=[];
  attemptCount=0; closedCount=0; failedCount=0; httpAttempts=0; httpSuccess=0; httpFailure=0; stopEventLogged=false; intervalHTTPAttempt=0; configuredMax=+$('max').value;
  active=true; $('start').disabled=true; $('stop').disabled=false;
  publish('run_started',0,'','started');
  attemptTimer=setInterval(openSocket,+$('delay').value);
  if($('mode').value==='interval') httpTimer=setInterval(()=>checkHTTP(++intervalHTTPAttempt),+$('interval').value);
  $('chart-readout').textContent='0 / '+configuredMax+' open · running';
};
$('stop').onclick=()=>{
  if(!active) return; active=false; clearInterval(attemptTimer); clearInterval(httpTimer); attemptTimer=null; httpTimer=null;
  publish('run_stopping',0,'','stopping');
  for(const record of sockets.values()) { clearInterval(record.heartbeatTimer); try { record.ws.close(1000,'Test stopped'); } catch {} }
  finishIfStopped();
};
$('reset').onclick=()=>{
  if(active || sockets.size) { alert('Stop the run and wait for open sockets to close before resetting.'); return; }
  $('events').textContent=''; $('runid').textContent='—';
  ['open','connecting','closed','failed','ha'].forEach(id=>$(id).textContent='0'); $('hs').textContent='0 / 0'; $('latest').textContent='—';
  points=[]; $('chart-readout').textContent='0 / '+configuredMax+' open · waiting for run'; draw();
};
$('copy').onclick=()=>latestId&&navigator.clipboard.writeText(latestId);
$('mode').onchange=()=> $('interval').disabled=$('mode').value!=='interval';
$('mode').dispatchEvent(new Event('change')); draw(); setInterval(draw,1000); window.addEventListener('resize',draw);
</script></body></html>`
