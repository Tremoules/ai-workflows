package metrics

import (
	"slices"
	"strings"
)

// Distribution summarizes observed integer nanosecond samples. Percentiles use
// the nearest-rank rule: rank = ceil(p*n/100), value = sorted[rank-1]. With no
// samples every value is null; an observed zero stays a reported zero.
type Distribution struct {
	Samples int    `json:"samples"`
	SumNS   *int64 `json:"sum_ns"`
	P50NS   *int64 `json:"p50_ns"`
	P95NS   *int64 `json:"p95_ns"`
}

// Summarize copies and sorts its input; callers keep ownership of samples.
func Summarize(samples []int64) Distribution {
	d := Distribution{Samples: len(samples)}
	if len(samples) == 0 {
		return d
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	var sum int64
	for _, value := range sorted {
		sum += value
	}
	d.SumNS = number(sum)
	d.P50NS = number(sorted[nearestRank(len(sorted), 50)-1])
	d.P95NS = number(sorted[nearestRank(len(sorted), 95)-1])
	return d
}

// nearestRank is ceil(p*n/100) in integer arithmetic, clamped to [1, n].
func nearestRank(n, percentile int) int {
	rank := (percentile*n + 99) / 100
	return max(1, min(rank, n))
}

// Interval is half-open: [StartNS, EndNS). Adjacent intervals leave no gap and
// never overlap; a zero-length interval covers no time and no concurrency.
type Interval struct {
	StartNS int64
	EndNS   int64
}

// IntervalStats describes a set of observed intervals. ActiveWallNS is the
// length of their union, so nested or duplicate intervals do not inflate it.
// SpanNS = LastEndNS - FirstStartNS and includes gaps between intervals.
type IntervalStats struct {
	Intervals      int    `json:"intervals"`
	ActiveWallNS   *int64 `json:"active_wall_ns"`
	FirstStartNS   *int64 `json:"first_start_ns"`
	LastEndNS      *int64 `json:"last_end_ns"`
	SpanNS         *int64 `json:"span_ns"`
	PeakConcurrent int    `json:"peak_concurrent"`
}

// Intervals aggregates owned copies; all values are null with zero intervals.
func Intervals(intervals []Interval) IntervalStats {
	stats := IntervalStats{Intervals: len(intervals)}
	if len(intervals) == 0 {
		return stats
	}
	sorted := slices.Clone(intervals)
	slices.SortFunc(sorted, func(a, b Interval) int {
		if a.StartNS != b.StartNS {
			return compare(a.StartNS, b.StartNS)
		}
		return compare(a.EndNS, b.EndNS)
	})
	first, last := sorted[0].StartNS, sorted[0].EndNS
	var active int64
	current := sorted[0]
	for _, next := range sorted[1:] {
		last = max(last, next.EndNS)
		if next.StartNS <= current.EndNS {
			current.EndNS = max(current.EndNS, next.EndNS)
			continue
		}
		active += current.EndNS - current.StartNS
		current = next
	}
	active += current.EndNS - current.StartNS
	stats.ActiveWallNS = number(active)
	stats.FirstStartNS = number(first)
	stats.LastEndNS = number(last)
	stats.SpanNS = number(last - first)

	// Sweep: ends sort before starts at equal timestamps, so a finish and a
	// start at the same instant never count as concurrent.
	type event struct {
		at    int64
		delta int
	}
	events := make([]event, 0, 2*len(sorted))
	for _, interval := range sorted {
		if interval.EndNS > interval.StartNS {
			events = append(events, event{interval.StartNS, 1}, event{interval.EndNS, -1})
		}
	}
	slices.SortFunc(events, func(a, b event) int {
		if a.at != b.at {
			return compare(a.at, b.at)
		}
		return a.delta - b.delta
	})
	running := 0
	for _, e := range events {
		running += e.delta
		stats.PeakConcurrent = max(stats.PeakConcurrent, running)
	}
	return stats
}

func compare(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// Family is the task ID prefix before ':' (the same rule as registered_by_family).
func Family(id string) string {
	family, _, _ := strings.Cut(id, ":")
	return family
}

// TaskGroup counts task outcomes and summarizes timing pairs. Timing samples
// include executed tasks that later failed or were canceled; their status is in
// the raw trace. A latency sample exists only when both timestamps were observed.
type TaskGroup struct {
	Registered            int           `json:"registered"`
	Completed             int           `json:"completed"`
	Failed                int           `json:"failed"`
	Canceled              int           `json:"canceled"`
	Unfinished            int           `json:"unfinished"`
	RunNS                 Distribution  `json:"run_ns"`
	ReadyToDispatchNS     Distribution  `json:"ready_to_dispatch_ns"`
	DispatchToStartNS     Distribution  `json:"dispatch_to_start_ns"`
	RunFinishToTerminalNS Distribution  `json:"run_finish_to_terminal_ns"`
	CapacityWaitNS        *Distribution `json:"inference_capacity_wait_ns,omitempty"`
}

// TaskSummary groups selected tasks by family, plus an all-family total.
type TaskSummary struct {
	Total    TaskGroup            `json:"total"`
	ByFamily map[string]TaskGroup `json:"by_family"`
}

type taskSamples struct {
	group                                  TaskGroup
	run, ready, dispatch, terminal, waited []int64
}

func (s *taskSamples) add(t Task, capacity bool) {
	s.group.Registered++
	switch t.Status {
	case "completed":
		s.group.Completed++
	case "failed":
		s.group.Failed++
	case "canceled":
		s.group.Canceled++
	default:
		s.group.Unfinished++
	}
	if t.RunNS != nil {
		s.run = append(s.run, *t.RunNS)
	}
	if t.ReadyNS != nil && t.DispatchedNS != nil {
		s.ready = append(s.ready, *t.DispatchedNS-*t.ReadyNS)
	}
	if t.DispatchedNS != nil && t.StartedNS != nil {
		s.dispatch = append(s.dispatch, *t.StartedNS-*t.DispatchedNS)
	}
	if t.RunFinishedNS != nil && t.FinishedNS != nil {
		s.terminal = append(s.terminal, *t.FinishedNS-*t.RunFinishedNS)
	}
	if capacity && t.AdmissionWaitNS != nil {
		s.waited = append(s.waited, *t.AdmissionWaitNS)
	}
}

func (s *taskSamples) finish(capacity bool) TaskGroup {
	g := s.group
	g.RunNS = Summarize(s.run)
	g.ReadyToDispatchNS = Summarize(s.ready)
	g.DispatchToStartNS = Summarize(s.dispatch)
	g.RunFinishToTerminalNS = Summarize(s.terminal)
	if capacity {
		waited := Summarize(s.waited)
		g.CapacityWaitNS = &waited
	}
	return g
}

// SummarizeTasks selects tasks with include. capacity adds the recorded
// application inference-capacity wait, which can overlap other constraints.
func SummarizeTasks(tasks []Task, include func(Task) bool, capacity bool) TaskSummary {
	total := &taskSamples{}
	families := map[string]*taskSamples{}
	for _, t := range tasks {
		if !include(t) {
			continue
		}
		family := Family(t.ID)
		if families[family] == nil {
			families[family] = &taskSamples{}
		}
		families[family].add(t, capacity)
		total.add(t, capacity)
	}
	summary := TaskSummary{Total: total.finish(capacity), ByFamily: map[string]TaskGroup{}}
	for family, samples := range families {
		summary.ByFamily[family] = samples.finish(capacity)
	}
	return summary
}

// TaskRunIntervals returns [started, run_finished) for selected executed tasks.
func TaskRunIntervals(tasks []Task, include func(Task) bool) []Interval {
	intervals := []Interval{}
	for _, t := range tasks {
		if include(t) && t.StartedNS != nil && t.RunFinishedNS != nil {
			intervals = append(intervals, Interval{*t.StartedNS, *t.RunFinishedNS})
		}
	}
	return intervals
}

// Unattributed groups requests with no correlated task context.
const Unattributed = "unattributed"

// RequestGroup separates client calls, local rejections, HTTP attempts, and
// accepted responses. Accepted responses can still fail domain validation.
type RequestGroup struct {
	Calls                int          `json:"calls"`
	HTTPAttempts         int          `json:"http_attempts"`
	LocalRejections      int          `json:"local_rejections"`
	AcceptedResponses    int          `json:"accepted_responses"`
	UnsuccessfulAttempts int          `json:"unsuccessful_attempts"`
	ClientElapsedNS      Distribution `json:"client_elapsed_ns"`
	HTTPElapsedNS        Distribution `json:"http_elapsed_ns"`
}

// RequestSummary also derives HTTP intervals [finished - http_elapsed, finished)
// for attempted calls with an observed HTTP duration, excluding local rejections.
type RequestSummary struct {
	Total        RequestGroup            `json:"total"`
	ByTaskFamily map[string]RequestGroup `json:"by_task_family"`
	HTTP         IntervalStats           `json:"http_intervals"`
}

type requestSamples struct {
	group               RequestGroup
	client, httpSamples []int64
}

func (s *requestSamples) add(r Request) {
	s.group.Calls++
	s.client = append(s.client, r.ElapsedNS)
	if !r.Attempted {
		s.group.LocalRejections++
		return
	}
	s.group.HTTPAttempts++
	if r.Accepted {
		s.group.AcceptedResponses++
	} else {
		s.group.UnsuccessfulAttempts++
	}
	if r.HTTPNS != nil {
		s.httpSamples = append(s.httpSamples, *r.HTTPNS)
	}
}

func (s *requestSamples) finish() RequestGroup {
	g := s.group
	g.ClientElapsedNS = Summarize(s.client)
	g.HTTPElapsedNS = Summarize(s.httpSamples)
	return g
}

// SummarizeRequests groups by the correlated task family.
func SummarizeRequests(requests []Request) RequestSummary {
	total := &requestSamples{}
	families := map[string]*requestSamples{}
	intervals := []Interval{}
	for _, r := range requests {
		family := Unattributed
		if r.TaskID != "" {
			family = Family(r.TaskID)
		}
		if families[family] == nil {
			families[family] = &requestSamples{}
		}
		families[family].add(r)
		total.add(r)
		if r.Attempted && r.HTTPNS != nil {
			intervals = append(intervals, Interval{r.FinishedNS - *r.HTTPNS, r.FinishedNS})
		}
	}
	summary := RequestSummary{Total: total.finish(), ByTaskFamily: map[string]RequestGroup{}, HTTP: Intervals(intervals)}
	for family, samples := range families {
		summary.ByTaskFamily[family] = samples.finish()
	}
	return summary
}

// SpanGroup summarizes named sub-task spans; they are detail beneath their
// enclosing task and never added to task sums or interval unions.
type SpanGroup struct {
	ElapsedNS Distribution   `json:"elapsed_ns"`
	ByStatus  map[string]int `json:"by_status"`
	Tasks     int            `json:"tasks"`
}

// SummarizeSpans groups spans by name. Tasks counts distinct enclosing task IDs.
func SummarizeSpans(spans []Span) map[string]SpanGroup {
	samples := map[string][]int64{}
	statuses := map[string]map[string]int{}
	tasks := map[string]map[string]bool{}
	for _, span := range spans {
		samples[span.Name] = append(samples[span.Name], span.ElapsedNS)
		if statuses[span.Name] == nil {
			statuses[span.Name] = map[string]int{}
			tasks[span.Name] = map[string]bool{}
		}
		statuses[span.Name][span.Status]++
		tasks[span.Name][span.TaskID] = true
	}
	out := map[string]SpanGroup{}
	for name, values := range samples {
		out[name] = SpanGroup{ElapsedNS: Summarize(values), ByStatus: statuses[name], Tasks: len(tasks[name])}
	}
	return out
}
