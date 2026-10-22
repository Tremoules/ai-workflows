package ollama_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"ai_workflows/internal/metrics"
	"ai_workflows/internal/ollama"
)

// A rejected input is a logical client call but makes no HTTP attempt. Successful
// HTTP generation can report zero or omit fields; the two cases stay distinct.
func TestRequestObservations(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"response":"answer","done":true,"total_duration":120,"load_duration":0,"prompt_eval_count":10,"eval_count":4}`))
	}))
	defer server.Close()
	client, err := ollama.New(server.URL, "test", 8192, 1024, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	recorder := metrics.New(nil)
	recorder.Begin()
	recorder.Register("summary:d", "inference", nil)
	ctx := metrics.StartTask(metrics.WithRecorder(context.Background(), recorder), "summary:d")
	if _, err = client.Generate(ctx, strings.Repeat("x", 8192), nil); err == nil {
		t.Fatal("expected local rejection")
	}
	if _, err = client.Generate(ctx, "hello", nil); err != nil {
		t.Fatal(err)
	}
	s := recorder.Snapshot()
	if s.LocalRejections != 1 || s.HTTPAttempts != 1 || s.AcceptedResponses != 1 || len(s.Requests) != 2 {
		t.Fatalf("counts: %+v", s)
	}
	if s.Requests[0].HTTPNS != nil || s.Requests[1].HTTPNS == nil || s.Requests[1].TaskID != "summary:d" || *s.Requests[1].Usage.LoadNS != 0 || s.Requests[1].Usage.OutputNS != nil {
		t.Fatal("lost request boundaries/presence")
	}
	if s.BackendTotals["prompt_tokens"].Reported != 1 || s.BackendTotals["prompt_tokens"].Requests != 2 || *s.BackendTotals["prompt_tokens"].Sum != 10 {
		t.Fatal("partial coverage not recorded")
	}
}

// Read-only preflight probes must never generate/load a model. Missing optional
// fields/endpoints do not prevent later workflow execution.
func TestMetadataProbes(t *testing.T) {
	for _, available := range []bool{true, false} {
		t.Run(map[bool]string{true: "available", false: "unavailable"}[available], func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" {
					t.Error("metadata made a mutation request")
				}
				if !available {
					w.WriteHeader(404)
					return
				}
				switch r.URL.Path {
				case "/api/version":
					_, _ = w.Write([]byte(`{"version":"test-version"}`))
				case "/api/tags":
					_, _ = w.Write([]byte(`{"models":[{"name":"test:latest","digest":"sha256:model","details":{"quantization_level":"Q4"}}]}`))
				case "/api/ps":
					_, _ = w.Write([]byte(`{"models":[]}`))
				default:
					t.Error("unexpected metadata endpoint")
					w.WriteHeader(404)
				}
			}))
			defer server.Close()
			client, err := ollama.New(server.URL, "test", 8192, 1024, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			m := client.Metadata(context.Background())
			if available {
				if m.Version == nil || *m.Version != "test-version" || m.Digest == nil || *m.Digest != "sha256:model" || m.Resident == nil || *m.Resident || m.SizeVRAM != nil {
					t.Fatalf("metadata: %+v", m)
				}
			} else {
				if m.Version != nil || m.Digest != nil || m.Resident != nil {
					t.Fatal("unavailable metadata was invented")
				}
			}
			if m.ServerParallelism != nil || m.ServerSettings != nil {
				t.Fatal("client environment became backend configuration")
			}
		})
	}
}
