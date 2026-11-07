// Package metrics collects executor-independent wall-clock observations. It knows
// nothing about document analysis, Ollama transport, or filesystem persistence.
package metrics

import (
	"context"
	"errors"
	"sort"
	"strings"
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

// Aggregate supplies an observed sum and its coverage. A null sum means that no
// response supplied the field, rather than an invented zero-token measurement.
type Aggregate struct {
	Sum      *int64 `json:"observed_sum"`
	Reported int    `json:"reported_requests"`
	Requests int    `json:"total_requests"`
}

// Snapshot is an owned, serializable view. Task wall times can overlap across
// concurrent tasks: their sums must never be interpreted as makespan or CPU utilization.
type Snapshot struct {
	Stages             []StageEvent         `json:"stages"`
	Shuffles           []ShuffleEvent       `json:"shuffles"`
	Regions            []RegionEvent        `json:"regions"`
	WorkersJoinedNS    *int64               `json:"workers_joined_ns"`
	RankUpdates        []RankUpdate         `json:"rank_updates"`
	WorkflowMakespanNS *int64               `json:"workflow_makespan_ns"`
	TimeToFailureNS    *int64               `json:"time_to_failure_ns"`
	MilestonesNS       map[string]*int64    `json:"milestones_ns"`
	WorkflowCanceled   bool                 `json:"workflow_canceled"`
	FailedTask         *string              `json:"failed_task"`
	Registered         int                  `json:"registered_tasks"`
	Completed          int                  `json:"completed_tasks"`
	Failed             int                  `json:"failed_tasks"`
	Canceled           int                  `json:"canceled_tasks"`
	ByResource         map[string]int       `json:"registered_by_resource"`
	ByFamily           map[string]int       `json:"registered_by_family"`
	RunNSByResource    map[string]int64     `json:"task_wall_ns_by_resource"`
	HTTPAttempts       int                  `json:"http_attempts"`
	AcceptedResponses  int                  `json:"accepted_responses"`
	LocalRejections    int                  `json:"local_request_rejections"`
	BackendTotals      map[string]Aggregate `json:"backend_totals"`
	Tasks              []Task               `json:"tasks"`
	Requests           []Request            `json:"requests"`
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
func number(n int64) *int64       { return &n }

// Register is called only after the entire registration batch passes validation.
func (r *Recorder) Register(id, resource string, dependencies []string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.indices[id] = len(r.tasks)
	r.tasks = append(r.tasks, Task{ID: id, Resource: resource, Dependencies: append([]string{}, dependencies...), RegisteredNS: r.offset(), Status: "pending"})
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
	observation.request = Request{ID: r.nextRequest, TaskID: id, StartedNS: observation.start.Sub(r.origin).Nanoseconds(), PromptSHA256: promptSHA256}
	return observation
}

// Attempt marks invocation of the HTTP transport, not proof of server delivery.
func (o *RequestObservation) Attempt() {
	if o.recorder == nil {
		return
	}
	o.recorder.mu.Lock()
	defer o.recorder.mu.Unlock()
	o.request.Attempted = true
	o.httpStarted = true
	o.httpStart = o.recorder.now()
}

// Response records the observed HTTP status, even when generation later fails.
func (o *RequestObservation) Response(status int) { o.request.HTTPStatus = &status }

// Usage attaches decoded optional backend values; End takes an owned copy.
func (o *RequestObservation) Usage(usage BackendUsage) { o.request.Usage = usage }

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

// Snapshot clones mutable collections; published numeric/string pointers are
// immutable. Aggregates include coverage so missing backend fields stay explicit.
func (r *Recorder) Snapshot() Snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := Snapshot{WorkflowMakespanNS: r.makespan, TimeToFailureNS: r.failure, WorkflowCanceled: r.canceled, MilestonesNS: map[string]*int64{},
		ByResource: map[string]int{}, ByFamily: map[string]int{}, RunNSByResource: map[string]int64{}, BackendTotals: map[string]Aggregate{},
		Tasks: append([]Task{}, r.tasks...), Requests: append([]Request{}, r.requests...), Registered: len(r.tasks)}
	s.RankUpdates = []RankUpdate{}
	for _, update := range r.rankUpdates {
		s.RankUpdates = append(s.RankUpdates, RankUpdate{AtNS: update.AtNS, Ranks: copyRanks(update.Ranks), FutureTails: copyRanks(update.FutureTails)})
	}
	var firstFailure *int64
	s.Stages = append([]StageEvent{}, r.stages...)
	for i := range s.Stages {
		s.Stages[i].FinishedNS = copyPointer(s.Stages[i].FinishedNS)
		s.Stages[i].Error = copyPointer(s.Stages[i].Error)
	}
	s.Shuffles = append([]ShuffleEvent{}, r.shuffles...)
	for i := range s.Shuffles {
		s.Shuffles[i].Groups = append([]ShuffleGroup{}, s.Shuffles[i].Groups...)
		for j := range s.Shuffles[i].Groups {
			s.Shuffles[i].Groups[j].Inputs = append([]string{}, s.Shuffles[i].Groups[j].Inputs...)
		}
	}
	s.WorkersJoinedNS = copyPointer(r.joined)
	s.Regions = append([]RegionEvent{}, r.regions...)
	for i := range s.Regions {
		s.Regions[i].FinishedNS = copyPointer(s.Regions[i].FinishedNS)
		s.Regions[i].Error = copyPointer(s.Regions[i].Error)
	}
	for i := range s.Tasks {
		t := &s.Tasks[i]
		t.Dependencies = append([]string{}, t.Dependencies...)
		t.StartedNS = copyPointer(t.StartedNS)
		t.StageID = copyPointer(t.StageID)
		t.MapReduceKey = copyPointer(t.MapReduceKey)
		t.RegionID = copyPointer(t.RegionID)
		t.PartitionID = copyPointer(t.PartitionID)
		t.ReadyNS = copyPointer(t.ReadyNS)
		t.DispatchedNS = copyPointer(t.DispatchedNS)
		t.WorkerID = copyPointer(t.WorkerID)
		t.AdmissionWaitNS = copyPointer(t.AdmissionWaitNS)
		t.RunFinishedNS = copyPointer(t.RunFinishedNS)
		t.FinishedNS = copyPointer(t.FinishedNS)
		t.RunNS = copyPointer(t.RunNS)
		t.Error = copyPointer(t.Error)
		s.ByResource[t.Resource]++
		family, _, _ := strings.Cut(t.ID, ":")
		s.ByFamily[family]++
		if t.RunNS != nil {
			s.RunNSByResource[t.Resource] += *t.RunNS
		}
		switch t.Status {
		case "completed":
			s.Completed++
		case "failed":
			s.Failed++
			if firstFailure == nil || *t.FinishedNS < *firstFailure {
				s.FailedTask = &t.ID
				firstFailure = t.FinishedNS
			}
		case "canceled":
			s.Canceled++
			if s.FailedTask == nil {
				s.FailedTask = &t.ID
			}
		}
	}
	s.WorkflowMakespanNS = copyPointer(s.WorkflowMakespanNS)
	s.TimeToFailureNS = copyPointer(s.TimeToFailureNS)
	for i := range s.Requests {
		request := &s.Requests[i]
		request.HTTPNS = copyPointer(request.HTTPNS)
		request.HTTPStatus = copyPointer(request.HTTPStatus)
		request.Error = copyPointer(request.Error)
		request.Usage = copyUsage(request.Usage)
	}
	sort.Slice(s.Requests, func(i, j int) bool { return s.Requests[i].ID < s.Requests[j].ID })
	for name, ids := range r.milestones {
		complete := len(ids) > 0
		var last int64
		for _, id := range ids {
			index, ok := r.indices[id]
			if !ok || r.tasks[index].Status != "completed" {
				complete = false
				break
			}
			if *r.tasks[index].FinishedNS > last {
				last = *r.tasks[index].FinishedNS
			}
		}
		s.MilestonesNS[name] = nil
		if complete {
			s.MilestonesNS[name] = number(last)
		}
	}
	fields := map[string]func(BackendUsage) *int64{
		"total_duration_ns": func(u BackendUsage) *int64 { return u.TotalNS }, "load_duration_ns": func(u BackendUsage) *int64 { return u.LoadNS },
		"prompt_tokens": func(u BackendUsage) *int64 { return u.PromptTokens }, "cached_prompt_tokens": func(u BackendUsage) *int64 { return u.CachedPromptTokens },
		"prompt_duration_ns": func(u BackendUsage) *int64 { return u.PromptNS }, "output_tokens": func(u BackendUsage) *int64 { return u.OutputTokens }, "output_duration_ns": func(u BackendUsage) *int64 { return u.OutputNS },
	}
	for _, request := range s.Requests {
		if request.Attempted {
			s.HTTPAttempts++
		} else {
			s.LocalRejections++
		}
		if request.Accepted {
			s.AcceptedResponses++
		}
	}
	for name, field := range fields {
		a := Aggregate{Requests: len(s.Requests)}
		var sum int64
		for _, request := range s.Requests {
			if value := field(request.Usage); value != nil {
				a.Reported++
				sum += *value
			}
		}
		if a.Reported > 0 {
			a.Sum = number(sum)
		}
		s.BackendTotals[name] = a
	}
	return s
}

// RankUpdate audits coordinator recomputation, including hypothetical future tails.
type RankUpdate struct {
	AtNS        int64            `json:"at_ns"`
	Ranks       map[string]int64 `json:"ranks_ns"`
	FutureTails map[string]int64 `json:"future_tails_ns"`
}

func copyRanks(source map[string]int64) map[string]int64 {
	out := map[string]int64{}
	for id, value := range source {
		out[id] = value
	}
	return out
}
func (r *Recorder) Priorities(ranks, tails map[string]int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rankUpdates = append(r.rankUpdates, RankUpdate{AtNS: r.offset(), Ranks: copyRanks(ranks), FutureTails: copyRanks(tails)})
}

// ScopeEvent is the common wall-span shape for regional forks and bulk stages.
type ScopeEvent struct {
	ID         int     `json:"id"`
	Name       string  `json:"name"`
	Workers    int     `json:"workers"`
	StartedNS  int64   `json:"started_ns"`
	FinishedNS *int64  `json:"finished_ns"`
	Status     string  `json:"status"`
	Error      *string `json:"error"`
}

// RegionEvent preserves the existing name for observed fork/join regions.
type RegionEvent = ScopeEvent

// StageEvent records a MapReduce barrier span. Phase/round are plan coordinates;
// ID is the one-based observed stage ordinal. Workers persist across stages.
type StageEvent struct {
	ScopeEvent
	Kind  string `json:"kind"`
	Phase int    `json:"phase"`
	Round int    `json:"round"`
}

// ShuffleGroup records canonical value references for one reduce key.
type ShuffleGroup struct {
	Key    string   `json:"key"`
	Inputs []string `json:"inputs"`
}

// ShuffleEvent is a successful atomic publication, not an exact shuffle-duration
// measurement. Its work is included in the producer stage and workflow span.
type ShuffleEvent struct {
	AtNS       int64          `json:"at_ns"`
	Producer   string         `json:"producer"`
	StageID    int            `json:"stage_id"`
	InputCount int            `json:"input_count"`
	Groups     []ShuffleGroup `json:"groups"`
}

// Placement records one-based fixed region and lane IDs, separate from readiness.
func (r *Recorder) Placement(id string, region, partition int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if i, ok := r.indices[id]; ok {
		r.tasks[i].RegionID = &region
		r.tasks[i].PartitionID = &partition
	}
}

// RegionStart precedes the fork, so its span includes worker creation and joining.
func (r *Recorder) RegionStart(id int, name string, workers int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.regions = append(r.regions, RegionEvent{ID: id, Name: name, Workers: workers, StartedNS: r.offset(), Status: "running"})
}

// RegionEnd records termination only after all regional workers have stopped.
func (r *Recorder) RegionEnd(id int, ctx context.Context, err error) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.regions {
		event := &r.regions[i]
		if event.ID != id {
			continue
		}
		event.FinishedNS = number(r.offset())
		event.Status = "completed"
		if err != nil {
			message := err.Error()
			event.Error = &message
			event.Status = "failed"
			if errors.Is(err, context.Canceled) || (ctx.Err() != nil && errors.Is(err, ctx.Err())) {
				event.Status = "canceled"
			}
		}
		break
	}
}

// Joined captures successful executor shutdown before domain result collection.
func (r *Recorder) Joined() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.joined = number(r.offset())
}

func copyPointer[T any](value *T) *T {
	if value == nil {
		return nil
	}
	owned := *value
	return &owned
}

func copyUsage(u BackendUsage) BackendUsage {
	u.TotalNS = copyPointer(u.TotalNS)
	u.LoadNS = copyPointer(u.LoadNS)
	u.PromptTokens = copyPointer(u.PromptTokens)
	u.CachedPromptTokens = copyPointer(u.CachedPromptTokens)
	u.PromptNS = copyPointer(u.PromptNS)
	u.OutputTokens = copyPointer(u.OutputTokens)
	u.OutputNS = copyPointer(u.OutputNS)
	return u
}

// MapKey records a logical key independently of dynamic worker assignment.
func (r *Recorder) MapKey(id, key string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if i, ok := r.indices[id]; ok {
		value := key
		r.tasks[i].MapReduceKey = &value
	}
}

// TaskStage attaches an activated stage to a registered task.
func (r *Recorder) TaskStage(id string, stage int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if i, ok := r.indices[id]; ok {
		r.tasks[i].StageID = &stage
	}
}

// StageStart precedes dispatch in a new bulk stage.
func (r *Recorder) StageStart(id int, name, kind string, phase, round, workers int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stages = append(r.stages, StageEvent{ScopeEvent: ScopeEvent{ID: id, Name: name, Workers: workers, StartedNS: r.offset(), Status: "running"}, Kind: kind, Phase: phase, Round: round})
}

// StageEnd follows all stage publications, or joined shutdown on failure.
func (r *Recorder) StageEnd(id int, ctx context.Context, err error) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.stages {
		event := &r.stages[i]
		if event.ID != id {
			continue
		}
		event.FinishedNS = number(r.offset())
		event.Status = "completed"
		if err != nil {
			message := err.Error()
			event.Error = &message
			event.Status = "failed"
			if errors.Is(err, context.Canceled) || (ctx.Err() != nil && errors.Is(err, ctx.Err())) {
				event.Status = "canceled"
			}
		}
		break
	}
}

// Shuffled copies an accepted index so later snapshots never alias executor maps.
func (r *Recorder) Shuffled(producer string, stage int, groups []ShuffleGroup) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	event := ShuffleEvent{AtNS: r.offset(), Producer: producer, StageID: stage, Groups: []ShuffleGroup{}}
	for _, group := range groups {
		inputs := append([]string{}, group.Inputs...)
		event.Groups = append(event.Groups, ShuffleGroup{Key: group.Key, Inputs: inputs})
		event.InputCount += len(inputs)
	}
	r.shuffles = append(r.shuffles, event)
}
