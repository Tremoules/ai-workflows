package metrics

import (
	"context"
	"time"
)

// BackendUsage preserves presence, including a reported zero. Durations are
// nanoseconds reported by the backend, not client/GPU utilization measurements.
type BackendUsage struct {
	TotalNS            *int64 `json:"total_duration"`
	LoadNS             *int64 `json:"load_duration"`
	PromptTokens       *int64 `json:"prompt_eval_count"`
	CachedPromptTokens *int64 `json:"prompt_eval_cached_count"`
	PromptNS           *int64 `json:"prompt_eval_duration"`
	OutputTokens       *int64 `json:"eval_count"`
	OutputNS           *int64 `json:"eval_duration"`
}

// Request distinguishes local rejection, HTTP attempts, and accepted generation
// responses. A domain task may subsequently reject an accepted classification.
type Request struct {
	ID           int          `json:"id"`
	TaskID       string       `json:"task_id"`
	StartedNS    int64        `json:"started_ns"`
	FinishedNS   int64        `json:"finished_ns"`
	ElapsedNS    int64        `json:"elapsed_ns"`
	HTTPNS       *int64       `json:"http_elapsed_ns"`
	Attempted    bool         `json:"http_attempted"`
	HTTPStatus   *int         `json:"http_status"`
	Accepted     bool         `json:"accepted"`
	Error        *string      `json:"error"`
	PromptSHA256 string       `json:"prompt_sha256"`
	Usage        BackendUsage `json:"backend_usage"`
}

// RequestObservation is local to a single call, and is published once on return.
// Its HTTP start clock is measured separately from request encoding/budget checks.
type RequestObservation struct {
	recorder         *Recorder
	request          Request
	start, httpStart time.Time
	httpStarted      bool
}

// BeginRequest allocates a stable ID and attaches the current task correlation.
func BeginRequest(ctx context.Context, promptSHA256 string) *RequestObservation {
	r := FromContext(ctx)
	observation := &RequestObservation{recorder: r}
	if r == nil {
		return observation
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextRequest++
	observation.start = r.now()
	id, _ := ctx.Value(taskKey{}).(string)
	observation.request = Request{
		ID:           r.nextRequest,
		TaskID:       id,
		StartedNS:    observation.start.Sub(r.origin).Nanoseconds(),
		PromptSHA256: promptSHA256,
	}
	return observation
}

// Attempt marks invocation of the HTTP transport, not proof of server delivery.
func (o *RequestObservation) Attempt() {
	if o == nil || o.recorder == nil {
		return
	}
	o.recorder.mu.Lock()
	defer o.recorder.mu.Unlock()
	o.request.Attempted = true
	o.httpStarted = true
	o.httpStart = o.recorder.now()
}

// Response records the observed HTTP status, even when generation later fails.
func (o *RequestObservation) Response(status int) {
	if o != nil {
		o.request.HTTPStatus = &status
	}
}

// Usage attaches decoded optional backend values; End takes an owned copy.
func (o *RequestObservation) Usage(usage BackendUsage) {
	if o != nil {
		o.request.Usage = usage
	}
}

// End includes HTTP response reading/validation, but not domain validation.
func (o *RequestObservation) End(err error) {
	r := o.recorder
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	end := r.now()
	o.request.FinishedNS = end.Sub(r.origin).Nanoseconds()
	o.request.ElapsedNS = end.Sub(o.start).Nanoseconds()
	if o.httpStarted {
		o.request.HTTPNS = number(end.Sub(o.httpStart).Nanoseconds())
	}
	o.request.Accepted = err == nil
	if err != nil {
		message := err.Error()
		o.request.Error = &message
	}
	o.request.Usage = copyUsage(o.request.Usage)
	r.requests = append(r.requests, o.request)
}
