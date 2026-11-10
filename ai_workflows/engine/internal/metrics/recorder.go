// Package metrics collects executor-independent wall-clock observations. It knows
// nothing about document analysis, Ollama transport, or filesystem persistence.
package metrics

import (
	"context"
	"errors"
	"sync"
	"time"
)

type contextKey struct{}

type taskKey struct{}

// Task records registration, Run boundaries, and coordinator publication. Offsets
// are relative to workflow start; absent events are null, including pending tasks.
type Task struct {
	StageID         *int     `json:"stage_id"`
	MapReduceKey    *string  `json:"map_reduce_key"`
	RegionID        *int     `json:"region_id"`
	PartitionID     *int     `json:"partition_id"`
	ReadyNS         *int64   `json:"ready_ns"`
	DispatchedNS    *int64   `json:"dispatched_ns"`
	WorkerID        *int     `json:"worker_id"`
	AdmissionWaitNS *int64   `json:"inference_capacity_wait_ns"`
	ID              string   `json:"id"`
	Resource        string   `json:"resource"`
	Dependencies    []string `json:"depends_on"`
	RegisteredNS    int64    `json:"registered_ns"`
	StartedNS       *int64   `json:"started_ns"`
	RunFinishedNS   *int64   `json:"run_finished_ns"`
	FinishedNS      *int64   `json:"finished_ns"`
	RunNS           *int64   `json:"run_ns"`
	Status          string   `json:"status"`
	Error           *string  `json:"error"`
}

// Recorder owns observation state behind one mutex. Future workers may record
// concurrently; this does not give them access to the coordinator's result map.
// A supplied clock makes boundary tests deterministic; nil uses time.Now.
type Recorder struct {
	stages            []StageEvent
	shuffles          []ShuffleEvent
	regions           []RegionEvent
	joined            *int64
	rankUpdates       []RankUpdate
	mu                sync.Mutex
	now               func() time.Time
	origin            time.Time
	started           bool
	finished          bool
	tasks             []Task
	indices           map[string]int
	requests          []Request
	nextRequest       int
	makespan, failure *int64
	terminal          string
	milestones        map[string][]string
	canceled          bool
	blocked           map[string]int64
}

// New creates one run's collector; nil selects the monotonic-capable real clock.
func New(now func() time.Time) *Recorder {
	if now == nil {
		now = time.Now
	}
	return &Recorder{now: now, indices: map[string]int{}, tasks: []Task{}, requests: []Request{}}
}

// WithRecorder attaches optional instrumentation without changing task signatures.
func WithRecorder(ctx context.Context, recorder *Recorder) context.Context {
	return context.WithValue(ctx, contextKey{}, recorder)
}

// FromContext returns nil when instrumentation is absent. Lifecycle hooks support
// nil receivers so existing API callers need not construct a recorder.
func FromContext(ctx context.Context) *Recorder {
	r, _ := ctx.Value(contextKey{}).(*Recorder)
	return r
}

// Begin starts before graph construction/validation. A recorder belongs to one run.
func (r *Recorder) Begin() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.started {
		r.origin = r.now()
		r.started = true
	}
}

// Configure identifies the terminal task and optional named joins without baking
// application task names into metrics. The domain supplies expected milestone IDs
// before execution, so an unregistered/unfinished branch cannot look complete.
func (r *Recorder) Configure(terminal string, milestones map[string][]string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.terminal = terminal
	r.milestones = map[string][]string{}
	for name, ids := range milestones {
		r.milestones[name] = append([]string{}, ids...)
	}
}

func (r *Recorder) offset() int64 { return r.now().Sub(r.origin).Nanoseconds() }

func number(n int64) *int64 { return &n }

// Register is called only after the entire registration batch passes validation.
func (r *Recorder) Register(id, resource string, dependencies []string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.indices[id] = len(r.tasks)
	r.tasks = append(r.tasks, Task{
		ID:           id,
		Resource:     resource,
		Dependencies: append([]string{}, dependencies...),
		RegisteredNS: r.offset(),
		Status:       "pending",
	})
}

// StartTask sets request correlation on the context passed into Run. Progress
// printing occurs before this hook, so it is in makespan but outside task Run.
func StartTask(ctx context.Context, id string) context.Context {
	r := FromContext(ctx)
	if r != nil {
		r.mu.Lock()
		if index, ok := r.indices[id]; ok {
			r.tasks[index].StartedNS = number(r.offset())
			r.tasks[index].Status = "running"
		}
		r.mu.Unlock()
	}
	return context.WithValue(ctx, taskKey{}, id)
}

// Ready records first dependency readiness at the coordinator, not worker start.
func (r *Recorder) Ready(id string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if i, ok := r.indices[id]; ok && r.tasks[i].ReadyNS == nil {
		r.tasks[i].ReadyNS = number(r.offset())
		if r.tasks[i].Resource == "inference" {
			r.tasks[i].AdmissionWaitNS = number(0)
		}
	}
}

// Capacity records intervals during which a ready inference task is blocked by
// the application limit. This can overlap worker scarcity; it is not backend time.
func (r *Recorder) Capacity(id string, blocked bool) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.blocked == nil {
		r.blocked = map[string]int64{}
	}
	start, exists := r.blocked[id]
	if blocked && !exists {
		r.blocked[id] = r.offset()
	}
	if !blocked && exists {
		if i, ok := r.indices[id]; ok {
			total := int64(0)
			if r.tasks[i].AdmissionWaitNS != nil {
				total = *r.tasks[i].AdmissionWaitNS
			}
			r.tasks[i].AdmissionWaitNS = number(total + r.offset() - start)
		}
		delete(r.blocked, id)
	}
}

// Dispatch records handing an admitted task to an idle worker.
func (r *Recorder) Dispatch(id string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if i, ok := r.indices[id]; ok {
		r.tasks[i].DispatchedNS = number(r.offset())
	}
}

// StartWorkerTask correlates task execution with a one-based persistent pool slot.
func StartWorkerTask(ctx context.Context, id string, worker int) context.Context {
	ctx = StartTask(ctx, id)
	r := FromContext(ctx)
	if r != nil {
		r.mu.Lock()
		if i, ok := r.indices[id]; ok {
			r.tasks[i].WorkerID = &worker
		}
		r.mu.Unlock()
	}
	return ctx
}

// RunFinished excludes coordinator expansion/validation from the task Run span.
func RunFinished(ctx context.Context) {
	r := FromContext(ctx)
	if r == nil {
		return
	}
	id, _ := ctx.Value(taskKey{}).(string)
	r.mu.Lock()
	defer r.mu.Unlock()
	if index, ok := r.indices[id]; ok {
		t := &r.tasks[index]
		t.RunFinishedNS = number(r.offset())
		if t.StartedNS != nil {
			t.RunNS = number(*t.RunFinishedNS - *t.StartedNS)
		}
	}
}

// TaskFinished records successful publication, or failure including an expansion
// failure after Run returned. Pending tasks remain pending on workflow failure.
func TaskFinished(ctx context.Context, err error) {
	r := FromContext(ctx)
	if r == nil {
		return
	}
	id, _ := ctx.Value(taskKey{}).(string)
	r.mu.Lock()
	defer r.mu.Unlock()
	if index, ok := r.indices[id]; ok {
		t := &r.tasks[index]
		t.FinishedNS = number(r.offset())
		t.Status = "completed"
		if err != nil {
			message := err.Error()
			t.Error = &message
			t.Status = "failed"
			if errors.Is(err, context.Canceled) || (ctx.Err() != nil && errors.Is(err, ctx.Err())) {
				t.Status = "canceled"
			}
		}
	}
}

// Finish ends successful makespan at Joined when supplied, otherwise terminal
// publication, excluding result collection/serialization. Failures include shutdown.
func (r *Recorder) Finish(ctx context.Context, err error) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finished {
		return
	}
	r.finished = true
	end := r.offset()
	for id, start := range r.blocked {
		if i, ok := r.indices[id]; ok {
			total := int64(0)
			if r.tasks[i].AdmissionWaitNS != nil {
				total = *r.tasks[i].AdmissionWaitNS
			}
			r.tasks[i].AdmissionWaitNS = number(total + end - start)
		}
	}
	r.blocked = nil
	if err != nil {
		r.failure = number(end)
		r.canceled = errors.Is(err, context.Canceled) || (ctx.Err() != nil && errors.Is(err, ctx.Err()))
		return
	}
	if index, ok := r.indices[r.terminal]; ok && r.tasks[index].FinishedNS != nil {
		end = *r.tasks[index].FinishedNS
	}
	if r.joined != nil {
		end = *r.joined
	}
	r.makespan = number(end)
}
