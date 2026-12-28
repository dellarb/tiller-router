package server

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/tiller-router/tiller-router/internal/config"
	"github.com/tiller-router/tiller-router/internal/database/dbtest"
	"github.com/tiller-router/tiller-router/internal/providers"
)

func translateForTest(t *testing.T, body string, from, to providers.Protocol) map[string]any {
	t.Helper()
	out, err := translateRequest([]byte(body), from, to, "m")
	if err != nil {
		t.Fatalf("%s -> %s: %v", from, to, err)
	}
	var got map[string]any
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestTranslateStopSequencesAndToolChoice(t *testing.T) {
	t.Parallel()
	chat, messages, responses := providers.ProtocolChat, providers.ProtocolMessages, providers.ProtocolResponses
	for _, tc := range []struct {
		name, body string
		from, to   providers.Protocol
		key        string
		want       any
	}{
		{"stop list", `{"messages":[],"stop":["END"]}`, chat, messages, "stop_sequences", []any{"END"}},
		{"stop string", `{"messages":[],"stop":"END"}`, chat, messages, "stop_sequences", []any{"END"}},
		{"null stop", `{"messages":[],"stop":null}`, chat, messages, "stop_sequences", nil},
		{"stop_sequences", `{"messages":[],"stop_sequences":["END"]}`, messages, chat, "stop", []any{"END"}},
		{"tool choice none", `{"messages":[],"tool_choice":{"type":"none"}}`, messages, chat, "tool_choice", "none"},
		{"named choice to chat", `{"input":"x","tool_choice":{"type":"function","name":"f"}}`, responses, chat, "tool_choice", map[string]any{"type": "function", "function": map[string]any{"name": "f"}}},
		{"named choice to messages", `{"input":"x","tool_choice":{"type":"function","name":"f"}}`, responses, messages, "tool_choice", map[string]any{"type": "tool", "name": "f"}},
	} {
		if got := translateForTest(t, tc.body, tc.from, tc.to)[tc.key]; !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: %s = %#v, want %#v", tc.name, tc.key, got, tc.want)
		}
	}
}

func TestTranslateToolResultTextBlocksToResponses(t *testing.T) {
	t.Parallel()
	request := func(content string) string {
		return `{"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"a"` + content + `}]}]}`
	}
	for content, want := range map[string]string{
		`,"content":[{"type":"text","text":"one"},{"type":"text","text":"two"}]`: "one\ntwo",
		`,"content":"plain"`: "plain",
		``:                   "",
	} {
		got := translateForTest(t, request(content), providers.ProtocolMessages, providers.ProtocolResponses)
		item := got["input"].([]any)[0].(map[string]any)
		if item["type"] != "function_call_output" || item["output"] != want {
			t.Errorf("content %q: item = %v, want output %q", content, item, want)
		}
	}
	// Content that is not text is still refused rather than dropped.
	if _, err := translateRequest([]byte(request(`,"content":[{"type":"image","source":{}}]`)), providers.ProtocolMessages, providers.ProtocolResponses, "m"); err == nil {
		t.Error("image tool result was accepted")
	}
}

func TestNonstreamTruncationIsReported(t *testing.T) {
	t.Parallel()
	fromChat := `{"id":"1","choices":[{"message":{"role":"assistant","content":"x"},"finish_reason":"length"}]}`
	for _, tc := range []struct {
		body             string
		incoming, target providers.Protocol
		want             string
	}{
		{`{"id":"1","content":[{"type":"text","text":"x"}],"stop_reason":"max_tokens"}`, providers.ProtocolChat, providers.ProtocolMessages, `"finish_reason":"length"`},
		{`{"id":"1","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[]}`, providers.ProtocolChat, providers.ProtocolResponses, `"finish_reason":"length"`},
		{fromChat, providers.ProtocolMessages, providers.ProtocolChat, `"stop_reason":"max_tokens"`},
		{fromChat, providers.ProtocolResponses, providers.ProtocolChat, `"incomplete_details":{"reason":"max_output_tokens"}`},
	} {
		out, err := translateNonstreamResponse([]byte(tc.body), tc.incoming, tc.target, "m")
		if err != nil || !strings.Contains(string(out), tc.want) {
			t.Errorf("%s <- %s: %s (err %v), want %s", tc.incoming, tc.target, out, err, tc.want)
		}
	}
}

// Chat upstreams send usage in a chunk after finish_reason, or cumulatively on
// every chunk. Both must reach the client and Activity as the final totals.
func TestTranslatedStreamReportsFinalChatUsage(t *testing.T) {
	t.Parallel()
	text := `data: {"id":"c","choices":[{"delta":{"content":"x"}}]%s}` + "\n\n"
	finish := `data: {"id":"c","choices":[{"delta":{},"finish_reason":"stop"}]%s}` + "\n\n"
	early, final := `,"usage":{"prompt_tokens":10,"completion_tokens":1}`, `,"usage":{"prompt_tokens":10,"completion_tokens":70}`
	fill := func(frame, usage string) string { return strings.Replace(frame, "%s", usage, 1) }
	for name, stream := range map[string]string{
		"trailing":   fill(text, "") + fill(finish, "") + `data: {"id":"c","choices":[]` + final + "}\n\ndata: [DONE]\n\n",
		"cumulative": fill(text, early) + fill(finish, final) + "data: [DONE]\n\n",
	} {
		for _, incoming := range []providers.Protocol{providers.ProtocolMessages, providers.ProtocolResponses} {
			rec, captured := httptest.NewRecorder(), &usageCapture{protocol: providers.ProtocolChat}
			if err := translateSSE(rec, nil, bufio.NewReader(strings.NewReader(stream)), incoming, providers.ProtocolChat, "m", captured); err != nil {
				t.Fatal(err)
			}
			var last map[string]any
			for _, frame := range sseFrames(t, rec.Body.String()) {
				if response, ok := frame["response"].(map[string]any); ok {
					frame = response
				}
				if usage, ok := frame["usage"].(map[string]any); ok {
					last = usage
				}
			}
			if last["input_tokens"] != float64(10) || last["output_tokens"] != float64(70) {
				t.Errorf("%s %s: client usage = %v, want 10/70", name, incoming, last)
			}
			if captured.outputTokens == nil || *captured.outputTokens != 70 {
				t.Errorf("%s %s: captured output tokens are not the final count", name, incoming)
			}
		}
	}
}

// A Responses client on a Chat-only provider must have its string message
// content and parallel tool calls reach the upstream intact.
func TestResponsesRequestReachesChatUpstreamIntact(t *testing.T) {
	t.Parallel()
	seen := make(chan map[string]any, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/models" {
			_, _ = io.WriteString(w, `{"data":[{"id":"model-a"}]}`)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		seen <- body
		_, _ = io.WriteString(w, `{"id":"c","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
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
	api := &testAPI{t: t, base: router.URL, client: &http.Client{Jar: jar}, server: app}
	must := func(want int, method, path string, body any) map[string]any {
		t.Helper()
		status, payload, _ := api.request(method, path, body)
		if status != want {
			t.Fatalf("%s %s: %d %v", method, path, status, payload)
		}
		return payload
	}
	api.csrf = must(200, "POST", "/api/admin/session", map[string]any{"username": "admin", "password": "correct horse"})["csrf_token"].(string)
	providerID := must(201, "POST", "/api/admin/providers", map[string]any{"name": "chat", "type": "generic-openai", "base_url": upstream.URL + "/v1", "credential": "s"})["id"].(string)
	modelID := must(200, "GET", "/api/admin/providers/"+providerID+"/models", nil)["data"].([]any)[0].(map[string]any)["id"].(string)
	key := must(201, "POST", "/api/admin/client-keys", map[string]any{"name": "c", "type": "catalogue"})
	must(204, "PUT", "/api/admin/client-keys/"+key["id"].(string)+"/permissions", map[string]any{"defaults": []any{}, "permissions": []any{map[string]any{"kind": "real", "model_id": modelID, "enabled": true}}})

	call := func(id string) any {
		return map[string]any{"type": "function_call", "call_id": id, "name": "f", "arguments": "{}"}
	}
	result := func(id string) any {
		return map[string]any{"type": "function_call_output", "call_id": id, "output": id}
	}
	resp, body := clientCall(t, router.URL, key["secret"].(string), "/v1/responses", map[string]any{
		"model": "chat/model-a",
		"input": []any{map[string]any{"role": "user", "content": "hello"}, call("a"), call("b"), result("a"), result("b")},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("responses call: %d %v", resp.StatusCode, body)
	}
	messages := (<-seen)["messages"].([]any)
	if len(messages) != 4 {
		t.Fatalf("messages = %v, want user, assistant, tool, tool", messages)
	}
	if got := messages[0].(map[string]any)["content"]; got != "hello" {
		t.Errorf("user content = %#v, want hello", got)
	}
	if calls, _ := messages[1].(map[string]any)["tool_calls"].([]any); len(calls) != 2 {
		t.Errorf("assistant message = %v, want both tool calls", messages[1])
	}
}

// Some Chat providers close the stream after finish_reason without [DONE].
func TestTranslatedChatStreamWithoutDoneCompletes(t *testing.T) {
	t.Parallel()
	text := `data: {"id":"c","choices":[{"delta":{"content":"x"}}]}` + "\n\n"
	finish := `data: {"id":"c","choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n"
	run := func(stream string) (string, error) {
		rec := httptest.NewRecorder()
		err := translateSSE(rec, nil, bufio.NewReader(strings.NewReader(stream)), providers.ProtocolMessages, providers.ProtocolChat, "m", &usageCapture{})
		return rec.Body.String(), err
	}
	if out, err := run(text + finish); err != nil || strings.Count(out, "event: message_stop") != 1 {
		t.Errorf("finished stream: err = %v, output:\n%s", err, out)
	}
	if _, err := run(text); err != errUpstreamStreamEOF {
		t.Errorf("truncated stream error = %v, want %v", err, errUpstreamStreamEOF)
	}
}

// A translated Messages stream ends with a single message_delta carrying the
// provider's final usage. Chat upstreams report usage after finish_reason, so
// an early frame would tell a strict Messages client the totals were zero.
func TestTranslatedMessagesStreamSingleFinalDelta(t *testing.T) {
	t.Parallel()
	text := `data: {"id":"c","choices":[{"delta":{"content":"x"}}]}` + "\n\n"
	finish := `data: {"id":"c","choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n"
	trailing := `data: {"id":"c","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":70}}` + "\n\n"
	cumulative := `data: {"id":"c","choices":[{"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":70}}` + "\n\n"
	early := `data: {"id":"c","choices":[{"delta":{"content":"x"}}],"usage":{"prompt_tokens":10,"completion_tokens":1}}` + "\n\n"
	for name, stream := range map[string]string{
		"trailing":    text + finish + trailing + "data: [DONE]\n\n",
		"cumulative":  text + cumulative + "data: [DONE]\n\n",
		"early":       early + cumulative + "data: [DONE]\n\n",
		"finish-only": text + finish + "data: [DONE]\n\n",
	} {
		rec := httptest.NewRecorder()
		if err := translateSSE(rec, nil, bufio.NewReader(strings.NewReader(stream)), providers.ProtocolMessages, providers.ProtocolChat, "m", &usageCapture{}); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		var deltas []map[string]any
		stop := 0
		for _, frame := range sseFrames(t, rec.Body.String()) {
			if frame["type"] == "message_delta" {
				deltas = append(deltas, frame)
			}
			if frame["type"] == "message_stop" {
				stop++
			}
		}
		if stop != 1 {
			t.Errorf("%s: message_stop frames = %d, want 1", name, stop)
		}
		if len(deltas) != 1 {
			t.Errorf("%s: message_delta frames = %d, want exactly 1: %v", name, len(deltas), deltas)
			continue
		}
		if delta, _ := deltas[0]["delta"].(map[string]any); delta["stop_reason"] != "end_turn" {
			t.Errorf("%s: message_delta stop_reason = %v, want end_turn", name, delta["stop_reason"])
		}
		wantOut, wantIn := float64(0), float64(0)
		if name != "finish-only" {
			wantIn, wantOut = 10, 70
		}
		usage, _ := deltas[0]["usage"].(map[string]any)
		if usage["input_tokens"] != wantIn || usage["output_tokens"] != wantOut {
			t.Errorf("%s: message_delta usage = %v, want input=%v output=%v", name, usage, wantIn, wantOut)
		}
	}
}
