package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tiller-router/tiller-router/internal/config"
	"github.com/tiller-router/tiller-router/internal/database/dbtest"
	"github.com/tiller-router/tiller-router/internal/providers/oauth"
)

// followupHarness routes through mock providers named "chat", "responses" and
// "claude" (a Claude subscription), each serving model "m". Every response is
// chosen by the upstream path, for example "/chat/chat/completions".
type followupHarness struct {
	t      *testing.T
	api    *testAPI
	secret string
	ids    map[string]string // provider ID by name
	models map[string]string // model ID by provider name
	client string
	perms  []any
}

func newFollowupHarness(t *testing.T, replies map[string]string) *followupHarness {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reply, ok := replies[r.URL.Path]
		if !ok && strings.HasSuffix(r.URL.Path, "/models") {
			reply, ok = `{"data":[{"id":"m"}]}`, true
		}
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if !strings.HasPrefix(reply, "{") {
			w.Header().Set("Content-Type", "text/event-stream")
		}
		_, _ = io.WriteString(w, reply)
	}))
	t.Cleanup(upstream.Close)
	db, err := dbtest.Open(context.Background(), filepath.Join(t.TempDir(), "router.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	app := newTestServer(t, config.Config{TillerUser: "admin", TillerUserPassword: "correct horse", DataDir: t.TempDir(), ListenAddr: ":8080"}, db)
	router := httptest.NewServer(app.Handler())
	t.Cleanup(router.Close)
	jar, _ := cookiejar.New(nil)
	h := &followupHarness{t: t, ids: map[string]string{}, models: map[string]string{}}
	h.api = &testAPI{t: t, base: router.URL, client: &http.Client{Jar: jar}, server: app}
	h.api.csrf = h.admin(200, "POST", "/session", map[string]any{"username": "admin", "password": "correct horse"})["csrf_token"].(string)
	for _, p := range []map[string]any{
		{"name": "chat", "type": "generic-openai", "credential": "mock-secret"},
		{"name": "responses", "type": "generic-openai", "credential": "mock-secret", "protocols": []any{"responses"}},
		{"name": "claude", "type": "claude-subscription"},
	} {
		name := p["name"].(string)
		p["base_url"] = upstream.URL + "/" + name
		id := h.admin(201, "POST", "/providers", p)["id"].(string)
		h.ids[name] = id
		if name == "claude" {
			expires := time.Now().Add(time.Hour)
			putOAuthToken(t, db, oauth.TokenRecord{ProviderID: id, AccessToken: "a", RefreshToken: "r", TokenType: "Bearer", ExpiresAt: &expires, AuthState: oauth.AuthConnected, CreatedAt: time.Now(), UpdatedAt: time.Now()})
			h.admin(200, "POST", "/providers/"+id+"/refresh", nil)
		}
		h.models[name] = h.model(name)["id"].(string)
		h.perms = append(h.perms, map[string]any{"kind": "real", "model_id": h.models[name], "enabled": true})
	}
	key := h.admin(201, "POST", "/client-keys", map[string]any{"name": "c", "type": "catalogue"})
	h.client, h.secret = key["id"].(string), key["secret"].(string)
	h.permit()
	return h
}

func (h *followupHarness) admin(want int, method, path string, body any) map[string]any {
	h.t.Helper()
	status, payload, _ := h.api.request(method, "/api/admin"+path, body)
	if status != want {
		h.t.Fatalf("%s %s: %d %v", method, path, status, payload)
	}
	return payload
}

func (h *followupHarness) model(provider string) map[string]any {
	h.t.Helper()
	return h.admin(200, "GET", "/providers/"+h.ids[provider]+"/models", nil)["data"].([]any)[0].(map[string]any)
}

func (h *followupHarness) permit() {
	h.t.Helper()
	h.admin(204, "PUT", "/client-keys/"+h.client+"/permissions", map[string]any{"defaults": []any{}, "permissions": h.perms})
}

// fallback creates the ordered-fallback model "v/f" over the named providers.
func (h *followupHarness) fallback(names ...string) {
	h.t.Helper()
	targets := []any{}
	for _, name := range names {
		targets = append(targets, map[string]any{"provider_model_id": h.models[name], "enabled": true})
	}
	group := h.admin(201, "POST", "/virtual-groups", map[string]any{"name": "v"})["id"]
	id := h.admin(201, "POST", "/virtual-models", map[string]any{"group_id": group, "name": "f", "routing_mode": "ordered_fallback", "targets": targets})["id"]
	h.perms = append(h.perms, map[string]any{"kind": "virtual", "model_id": id, "enabled": true})
	h.permit()
}

func (h *followupHarness) post(path, body string) (int, string) {
	h.t.Helper()
	req, _ := http.NewRequest("POST", h.api.base+path, bytes.NewReader([]byte(body)))
	req.Header.Set("Authorization", "Bearer "+h.secret)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(out)
}

const (
	failedResponsesBody = `{"id":"r","object":"response","status":"failed","error":{"code":"server_error","message":"no"},"output":[]}`
	chatErrorBody       = `{"error":{"code":502,"message":"no"}}`
)

func TestFailedNonstreamBodyIsNotAnEmptySuccess(t *testing.T) {
	t.Parallel()
	h := newFollowupHarness(t, map[string]string{
		"/responses/responses":   failedResponsesBody,
		"/chat/chat/completions": chatErrorBody,
	})
	for _, tc := range []struct{ path, body string }{
		{"/v1/chat/completions", `{"model":"responses/m","messages":[{"role":"user","content":"q"}]}`},
		{"/v1/messages", `{"model":"responses/m","max_tokens":9,"messages":[{"role":"user","content":"q"}]}`},
		{"/v1/messages", `{"model":"chat/m","max_tokens":9,"messages":[{"role":"user","content":"q"}]}`},
		{"/v1/responses", `{"model":"chat/m","input":"q"}`},
	} {
		if status, out := h.post(tc.path, tc.body); status != 502 || !strings.Contains(out, "error") {
			t.Errorf("%s %s: %d %s, want a 502 error", tc.path, tc.body, status, out)
		}
	}
	// The failure is recorded, not logged as a success.
	rows := h.admin(200, "GET", "/client-keys/"+h.client+"/activity", nil)["data"].([]any)
	for _, raw := range rows {
		if row := raw.(map[string]any); row["http_status"] != float64(502) || row["error_text"] != "upstream_stream_error" {
			t.Errorf("activity = %v %v, want 502 upstream_stream_error", row["http_status"], row["error_text"])
		}
	}
	if len(rows) != 4 {
		t.Errorf("activity rows = %d, want 4", len(rows))
	}
}

// Probing an empty first target commits the client's stream. A second target
// answering with a failed JSON body must then end that stream with an error.
func TestFailedNonstreamBodyOnCommittedStream(t *testing.T) {
	t.Parallel()
	for path, body := range map[string]string{
		"/v1/chat/completions": `{"model":"v/f","stream":true,"messages":[{"role":"user","content":"q"}]}`,
		"/v1/responses":        `{"model":"v/f","stream":true,"input":"q"}`,
	} {
		// A fresh router each time: the empty target is cooled after one request.
		h := newFollowupHarness(t, map[string]string{
			"/chat/chat/completions": "data: [DONE]\n\n",
			"/responses/responses":   failedResponsesBody,
		})
		h.fallback("chat", "responses")
		_, out := h.post(path, body)
		if !strings.Contains(out, `"code":"upstream_stream_error"`) || strings.Contains(out, "response.completed") || strings.Contains(out, "[DONE]") {
			t.Errorf("%s: stream = %q, want only a failure", path, out)
		}
	}
}

func TestTruncatedStreamIsIncompleteForResponsesClient(t *testing.T) {
	t.Parallel()
	stream := func(finish string) string {
		return `data: {"id":"c","choices":[{"delta":{"content":"x"}}]}` + "\n\n" +
			`data: {"id":"c","choices":[{"delta":{},"finish_reason":"` + finish + `"}]}` + "\n\ndata: [DONE]\n\n"
	}
	for finish, want := range map[string]string{"length": "incomplete", "stop": "completed"} {
		h := newFollowupHarness(t, map[string]string{"/chat/chat/completions": stream(finish)})
		_, out := h.post("/v1/responses", `{"model":"chat/m","stream":true,"input":"q"}`)
		frames := sseFrames(t, out)
		last := frames[len(frames)-1]
		response, _ := last["response"].(map[string]any)
		details, _ := response["incomplete_details"].(map[string]any)
		if last["type"] != "response."+want || response["status"] != want || (details["reason"] == "max_output_tokens") != (want == "incomplete") {
			t.Errorf("finish %s: last frame = %v, want response.%s", finish, last, want)
		}
	}
}

// A request the Claude subscription cannot normalize must move on to the next
// target, as any other incompatible target does.
func TestFallbackContinuesPastIncompatibleClaudeTarget(t *testing.T) {
	t.Parallel()
	h := newFollowupHarness(t, map[string]string{
		"/chat/chat/completions": `{"id":"c","choices":[{"message":{"role":"assistant","content":"served"},"finish_reason":"stop"}]}`,
	})
	h.fallback("claude", "chat")
	const request = `{"model":"%s","max_tokens":9,"system":null,"messages":[{"role":"user","content":"q"}]}`
	if status, out := h.post("/v1/messages", strings.Replace(request, "%s", "v/f", 1)); status != 200 || !strings.Contains(out, "served") {
		t.Errorf("fallback route: %d %s, want the second target's answer", status, out)
	}
	if status, out := h.post("/v1/messages", strings.Replace(request, "%s", "claude/m", 1)); status != 400 || !strings.Contains(out, "could not be normalized") {
		t.Errorf("direct route: %d %s, want the existing 400", status, out)
	}
}

func TestDiscoveryWithoutCatalogueKeepsModels(t *testing.T) {
	t.Parallel()
	replies := map[string]string{}
	h := newFollowupHarness(t, replies)
	replies["/chat/models"] = `{"error":{"message":"temporarily unavailable"}}`
	if status, payload, _ := h.api.request("POST", "/api/admin/providers/"+h.ids["chat"]+"/refresh", nil); status < 400 {
		t.Errorf("refresh with an error body: %d %v, want a failure", status, payload)
	}
	if model := h.model("chat"); model["available"] != true {
		out, _ := json.Marshal(model)
		t.Errorf("model was retired by an error body: %s", out)
	}
	// A real empty list is still an answer.
	replies["/chat/models"] = `{"data":[]}`
	h.admin(200, "POST", "/providers/"+h.ids["chat"]+"/refresh", nil)
	if model := h.model("chat"); model["available"] != false {
		t.Error("model stayed available after an empty catalogue")
	}
}
