package metrics_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"ai_workflows/internal/metrics"
)

func ns(value int64) *int64 { return &value }

func iv(start, end int64) metrics.Interval {
	return metrics.Interval{StartNS: start, EndNS: end}
}

func equal(a, b *int64) bool { return (a == nil) == (b == nil) && (a == nil || *a == *b) }

// Nanosecond samples stay exact; nearest-rank percentiles never interpolate.
func TestSummarizeNearestRank(t *testing.T) {
	cases := []struct {
		name          string
		samples       []int64
		sum, p50, p95 *int64
	}{
		{"missing", nil, nil, nil, nil},
		{"observed zero", []int64{0}, ns(0), ns(0), ns(0)},
		{"100 and 200", []int64{200, 100}, ns(300), ns(100), ns(200)},
		{"twenty", func() []int64 {
			values := []int64{}
			for i := int64(20); i >= 1; i-- {
				values = append(values, i*100)
			}
			return values
		}(), ns(21000), ns(1000), ns(1900)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			input := append([]int64{}, c.samples...)
			d := metrics.Summarize(input)
			if d.Samples != len(c.samples) || !equal(d.SumNS, c.sum) || !equal(d.P50NS, c.p50) || !equal(d.P95NS, c.p95) {
				t.Fatalf("got %+v", d)
			}
			for i := range input {
				if input[i] != c.samples[i] {
					t.Fatal("Summarize reordered the caller's samples")
				}
			}
		})
	}
}

// Half-open intervals: adjacency is not overlap, unions ignore nesting and
// duplicates, and an empty interval covers neither time nor concurrency.
func TestIntervals(t *testing.T) {
	cases := []struct {
		name         string
		intervals    []metrics.Interval
		active, span *int64
		peak         int
	}{
		{"none", nil, nil, nil, 0},
		{"observed zero", []metrics.Interval{iv(50, 50)}, ns(0), ns(0), 0},
		{"adjacent", []metrics.Interval{iv(100, 200), iv(200, 400)}, ns(300), ns(300), 1},
		{"tie at many boundaries", []metrics.Interval{iv(0, 100), iv(100, 200), iv(100, 200), iv(200, 300)}, ns(300), ns(300), 2},
		{"overlap", []metrics.Interval{iv(0, 200), iv(100, 300)}, ns(300), ns(300), 2},
		{"nested and duplicate", []metrics.Interval{iv(0, 1000), iv(100, 200), iv(100, 200)}, ns(1000), ns(1000), 3},
		{"gap", []metrics.Interval{iv(0, 100), iv(300, 500)}, ns(300), ns(500), 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := metrics.Intervals(c.intervals)
			if s.Intervals != len(c.intervals) || !equal(s.ActiveWallNS, c.active) || !equal(s.SpanNS, c.span) || s.PeakConcurrent != c.peak {
				t.Fatalf("got %+v", s)
			}
		})
	}
}

// Task groups keep failed/canceled timing samples and leave absent pairs null.
func TestSummarizeTasks(t *testing.T) {
	tasks := []metrics.Task{
		{ID: "prepare:a", Resource: "cpu", Status: "completed", ReadyNS: ns(0), DispatchedNS: ns(10), StartedNS: ns(15), RunFinishedNS: ns(115), FinishedNS: ns(120), RunNS: ns(100)},
		{ID: "prepare:b", Resource: "cpu", Status: "failed", StartedNS: ns(100), RunFinishedNS: ns(300), FinishedNS: ns(300), RunNS: ns(200)},
		{ID: "corpus", Resource: "cpu", Status: "pending"},
		{ID: "classify:a", Resource: "inference", Status: "canceled", ReadyNS: ns(0), AdmissionWaitNS: ns(0)},
	}
	cpu := metrics.SummarizeTasks(tasks, func(t metrics.Task) bool { return t.Resource == "cpu" }, false)
	total := cpu.Total
	if total.Registered != 3 || total.Completed != 1 || total.Failed != 1 || total.Unfinished != 1 || *total.RunNS.SumNS != 300 || total.CapacityWaitNS != nil {
		t.Fatalf("cpu total: %+v", total)
	}
	if total.ReadyToDispatchNS.Samples != 1 || *total.DispatchToStartNS.P50NS != 5 || *total.RunFinishToTerminalNS.P95NS != 5 {
		t.Fatalf("latency pairs: %+v", total)
	}
	if cpu.ByFamily["prepare"].Registered != 2 || cpu.ByFamily["corpus"].RunNS.SumNS != nil {
		t.Fatalf("families: %+v", cpu.ByFamily)
	}
	inference := metrics.SummarizeTasks(tasks, func(t metrics.Task) bool { return t.Resource == "inference" }, true)
	if inference.Total.Canceled != 1 || inference.Total.CapacityWaitNS == nil || !equal(inference.Total.CapacityWaitNS.SumNS, ns(0)) {
		t.Fatalf("inference: %+v", inference.Total)
	}
	intervals := metrics.Intervals(metrics.TaskRunIntervals(tasks, func(t metrics.Task) bool { return t.Resource == "cpu" }))
	if *intervals.ActiveWallNS != 285 || *intervals.FirstStartNS != 15 || *intervals.LastEndNS != 300 || intervals.PeakConcurrent != 2 {
		t.Fatalf("run intervals: %+v", intervals)
	}
}

// Local rejections are client calls without HTTP intervals; failed attempts
// with observed durations stay in HTTP intervals; uncorrelated calls are kept.
func TestSummarizeRequests(t *testing.T) {
	requests := []metrics.Request{
		{ID: 1, TaskID: "classify:a", FinishedNS: 300, ElapsedNS: 210, HTTPNS: ns(200), Attempted: true, Accepted: true},
		{ID: 2, TaskID: "classify:b", FinishedNS: 300, ElapsedNS: 100, HTTPNS: ns(100), Attempted: true},
		{ID: 3, TaskID: "summarize:a", FinishedNS: 50, ElapsedNS: 5},
		{ID: 4, FinishedNS: 500, ElapsedNS: 100, HTTPNS: ns(100), Attempted: true, Accepted: true},
	}
	s := metrics.SummarizeRequests(requests)
	if s.Total.Calls != 4 || s.Total.HTTPAttempts != 3 || s.Total.LocalRejections != 1 || s.Total.AcceptedResponses != 2 || s.Total.UnsuccessfulAttempts != 1 {
		t.Fatalf("counts: %+v", s.Total)
	}
	if *s.Total.ClientElapsedNS.SumNS != 415 || *s.Total.HTTPElapsedNS.SumNS != 400 || s.Total.HTTPElapsedNS.Samples != 3 {
		t.Fatalf("durations: %+v", s.Total)
	}
	// [100,300) and [200,300) overlap; [400,500) follows a gap.
	if s.HTTP.Intervals != 3 || *s.HTTP.ActiveWallNS != 300 || s.HTTP.PeakConcurrent != 2 || *s.HTTP.SpanNS != 400 {
		t.Fatalf("http intervals: %+v", s.HTTP)
	}
	if s.ByTaskFamily["classify"].Calls != 2 || s.ByTaskFamily[metrics.Unattributed].Calls != 1 || s.ByTaskFamily["summarize"].HTTPElapsedNS.SumNS != nil {
		t.Fatalf("families: %+v", s.ByTaskFamily)
	}
}

// Spans use the injected clock, keep task IDs and outcomes, and are detail:
// they never alter the enclosing task's Run time.
func TestSpans(t *testing.T) {
	elapsed := int64(0)
	r := metrics.New(func() time.Time { return time.Unix(0, elapsed) })
	ctx := metrics.WithRecorder(context.Background(), r)
	r.Begin()
	r.Register("prepare:a", "cpu", nil)
	taskContext := metrics.StartTask(ctx, "prepare:a")
	end := metrics.StartSpan(taskContext, "lexical_prepare")
	elapsed += 100
	end(nil)
	outer := metrics.StartSpan(taskContext, "t2_document_plan")
	inner := metrics.StartSpan(taskContext, "t2_document_plan")
	elapsed += 200
	inner(errors.New("bad plan"))
	outer(context.Canceled)
	metrics.RunFinished(taskContext)
	metrics.TaskFinished(taskContext, nil)
	s := r.Snapshot()
	if len(s.Spans) != 3 || s.Spans[0].TaskID != "prepare:a" || s.Spans[0].ElapsedNS != 100 || *s.Tasks[0].RunNS != 300 {
		t.Fatalf("spans: %+v tasks: %+v", s.Spans, s.Tasks)
	}
	groups := metrics.SummarizeSpans(s.Spans)
	plan := groups["t2_document_plan"]
	if plan.ElapsedNS.Samples != 2 || plan.Tasks != 1 || plan.ByStatus["failed"] != 1 || plan.ByStatus["canceled"] != 1 || *groups["lexical_prepare"].ElapsedNS.SumNS != 100 {
		t.Fatalf("groups: %+v", groups)
	}
	s.Spans[0].ElapsedNS = -1
	if r.Snapshot().Spans[0].ElapsedNS != 100 {
		t.Fatal("snapshot aliases spans")
	}
}

// Disabled metrics must add no clock reads and no allocations to task paths.
func TestDisabledSpanAllocations(t *testing.T) {
	ctx := context.Background()
	allocations := testing.AllocsPerRun(1000, func() {
		end := metrics.StartSpan(ctx, "lexical_prepare")
		end(nil)
	})
	if allocations != 0 {
		t.Fatalf("disabled span allocated %.1f times", allocations)
	}
}
