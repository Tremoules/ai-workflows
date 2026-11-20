package metrics

import (
	"sort"
	"strings"
)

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
	Spans              []Span               `json:"spans"`
}

// Snapshot clones mutable collections; published numeric/string pointers are
// immutable. Aggregates include coverage so missing backend fields stay explicit.
func (r *Recorder) Snapshot() Snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := Snapshot{
		WorkflowMakespanNS: r.makespan,
		TimeToFailureNS:    r.failure,
		WorkflowCanceled:   r.canceled,
		MilestonesNS:       map[string]*int64{},
		ByResource:         map[string]int{},
		ByFamily:           map[string]int{},
		RunNSByResource:    map[string]int64{},
		BackendTotals:      map[string]Aggregate{},
		Tasks:              append([]Task{}, r.tasks...),
		Requests:           append([]Request{}, r.requests...),
		Spans:              append([]Span{}, r.spans...),
		Registered:         len(r.tasks),
	}
	s.RankUpdates = []RankUpdate{}
	for _, update := range r.rankUpdates {
		s.RankUpdates = append(s.RankUpdates, RankUpdate{
			AtNS:        update.AtNS,
			Ranks:       copyRanks(update.Ranks),
			FutureTails: copyRanks(update.FutureTails),
		})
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
