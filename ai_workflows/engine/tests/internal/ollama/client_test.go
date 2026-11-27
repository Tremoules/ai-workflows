package ollama_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"ai_workflows/internal/ollama"
)

// The test server verifies the actual wire contract without loading a model.
func TestGenerateRequest(t *testing.T) {
	schema := json.RawMessage(`{"type":"object"}`)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/api/generate" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("incorrect request")
		}
		var body struct {
			Model   string          `json:"model"`
			Prompt  string          `json:"prompt"`
			Stream  bool            `json:"stream"`
			Format  json.RawMessage `json:"format"`
			Options struct {
				Temperature float64 `json:"temperature"`
				NumCtx      int     `json:"num_ctx"`
				NumPredict  int     `json:"num_predict"`
			} `json:"options"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if body.Model != "test-model" || body.Prompt != "hello" || body.Stream || string(body.Format) != string(schema) || body.Options.NumCtx != 8192 || body.Options.NumPredict != 1024 || body.Options.Temperature != 0 {
			t.Errorf("unexpected body: %+v", body)
		}
		_, _ = w.Write([]byte(`{"response":"answer","done":true,"done_reason":"stop"}`))
	}))
	defer server.Close()
	client, err := ollama.New(server.URL, "test-model", 8192, 1024, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	answer, err := client.Generate(context.Background(), "hello", schema)
	if err != nil || answer != "answer" {
		t.Fatalf("answer=%q error=%v", answer, err)
	}
}

// The think field is omitted by default and sent verbatim when set.
func TestThinkField(t *testing.T) {
	no := false
	for name, think := range map[string]*bool{"omitted": nil, "false": &no} {
		t.Run(name, func(t *testing.T) {
			var field json.RawMessage
			present := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				field, present = body["think"]
				_, _ = w.Write([]byte(`{"response":"answer","done":true,"done_reason":"stop"}`))
			}))
			defer server.Close()
			client, err := ollama.New(server.URL, "test-model", 8192, 1024, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.WithThink(think).Generate(context.Background(), "hello", nil); err != nil {
				t.Fatal(err)
			}
			if think == nil && present {
				t.Fatalf("think sent when unset: %s", field)
			}
			if think != nil && (!present || string(field) != "false") {
				t.Fatalf("think field = %s (present %t), want false", field, present)
			}
		})
	}
}

// Backend errors must not be mistaken for successful summaries.
func TestGenerateFailures(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		body    string
		message string
	}{
		{"HTTP", 503, `busy`, "503"},
		{"JSON", 200, `not json`, "decode"},
		{"backend", 200, `{"error":"out of memory"}`, "out of memory"},
		{"incomplete", 200, `{"response":"partial","done":false}`, "incomplete"},
		{"truncated", 200, `{"response":"partial","done":true,"done_reason":"length"}`, "token limit"},
		{"empty", 200, `{"response":" ","done":true}`, "empty"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			client, err := ollama.New(server.URL, "test", 8192, 1024, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.Generate(context.Background(), "hello", nil); err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("error=%v", err)
			}
		})
	}
}

// Cancellation propagates through the HTTP request rather than waiting for the
// configured request timeout.
func TestCancelledRequest(t *testing.T) {
	client, err := ollama.New("http://localhost:11434", "test", 8192, 1024, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.Generate(ctx, "hello", nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("error=%v", err)
	}
}

// Oversized prompts fail before HTTP: sources are never silently truncated.
func TestPromptBudget(t *testing.T) {
	client, err := ollama.New("http://localhost:11434", "test", 8192, 1024, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Generate(context.Background(), strings.Repeat("x", 8192), nil)
	if err == nil || !strings.Contains(err.Error(), "input budget") {
		t.Fatalf("error=%v", err)
	}
	if _, err := ollama.New("http://localhost:11434", "test", 1024, 1024, time.Second); err == nil {
		t.Fatal("accepted impossible context")
	}
}
