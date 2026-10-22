package workflow_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"ai_workflows/internal/workflow"
)

// TestDependencyOrder also checks that a task can see only declared inputs,
// even when unrelated tasks have already completed.
func TestDependencyOrder(t *testing.T) {
	var order []string
	tasks := []workflow.Task[string]{
		{ID: "join", DependsOn: []string{"a", "b"}, Run: func(_ context.Context, inputs workflow.Results[string]) (string, error) {
			if !reflect.DeepEqual(inputs, workflow.Results[string]{"a": "A", "b": "B"}) {
				t.Fatalf("join inputs: %v", inputs)
			}
			return inputs["a"] + inputs["b"], nil
		}},
		{ID: "a", Run: func(_ context.Context, inputs workflow.Results[string]) (string, error) {
			if len(inputs) != 0 {
				t.Fatal("unexpected inputs")
			}
			return "A", nil
		}},
		{ID: "b", Run: func(_ context.Context, inputs workflow.Results[string]) (string, error) {
			if len(inputs) != 0 {
				t.Fatal("undeclared inputs leaked")
			}
			return "B", nil
		}},
	}
	results, err := workflow.Execute(context.Background(), tasks, func(task workflow.Descriptor) { order = append(order, task.ID) })
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(order, []string{"a", "b", "join"}) || results["join"] != "AB" {
		t.Fatalf("order=%v results=%v", order, results)
	}
}

// Invalid graphs must fail before any task is executed, including cycles that
// coexist with otherwise runnable independent tasks.
func TestInvalidGraphsHaveNoSideEffects(t *testing.T) {
	calls := 0
	work := func(context.Context, workflow.Results[string]) (string, error) { calls++; return "ok", nil }
	cases := map[string][]workflow.Task[string]{
		"empty ID":                    {{ID: "", Run: work}},
		"duplicate":                   {{ID: "a", Run: work}, {ID: "a", Run: work}},
		"missing function":            {{ID: "a"}},
		"missing dependency":          {{ID: "a", DependsOn: []string{"missing"}, Run: work}},
		"duplicate dependency":        {{ID: "a", Run: work}, {ID: "b", DependsOn: []string{"a", "a"}, Run: work}},
		"self cycle":                  {{ID: "a", DependsOn: []string{"a"}, Run: work}},
		"cycle with independent task": {{ID: "free", Run: work}, {ID: "a", DependsOn: []string{"b"}, Run: work}, {ID: "b", DependsOn: []string{"a"}, Run: work}},
	}
	for name, tasks := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := workflow.Execute(context.Background(), tasks, nil); err == nil {
				t.Fatal("accepted invalid graph")
			}
			if calls != 0 {
				t.Fatal("executed work before validation")
			}
		})
	}
}

// Failure and cancellation stop later work while preserving completed outputs.
func TestStopsOnFailureAndCancellation(t *testing.T) {
	failure := errors.New("model unavailable")
	later := false
	tasks := []workflow.Task[string]{
		{ID: "a", Run: func(context.Context, workflow.Results[string]) (string, error) { return "done", nil }},
		{ID: "b", Run: func(context.Context, workflow.Results[string]) (string, error) { return "", failure }},
		{ID: "c", Run: func(context.Context, workflow.Results[string]) (string, error) { later = true; return "", nil }},
	}
	results, err := workflow.Execute(context.Background(), tasks, nil)
	if !errors.Is(err, failure) || later || len(results) != 1 || results["a"] != "done" {
		t.Fatalf("results=%v error=%v later=%v", results, err, later)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := workflow.Execute(ctx, tasks, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}

// Late-bound graph registration permits a topic join to reference earlier tasks
// and siblings in one batch, while preserving the same dependency isolation.
func TestDynamicRegistration(t *testing.T) {
	tasks := []workflow.Task[string]{{ID: "route", Resource: workflow.Coordination, Run: func(context.Context, workflow.Results[string]) (string, error) { return "A", nil }, Expand: func(value string) ([]workflow.Task[string], error) {
		return []workflow.Task[string]{
			{ID: "report", DependsOn: []string{"summary"}, Run: func(_ context.Context, in workflow.Results[string]) (string, error) { return in["summary"], nil }},
			{ID: "summary", DependsOn: []string{"route"}, Run: func(_ context.Context, in workflow.Results[string]) (string, error) {
				return in["route"] + " summary", nil
			}},
		}, nil
	}}}
	result, err := workflow.Execute(context.Background(), tasks, nil)
	if err != nil || result["report"] != "A summary" {
		t.Fatalf("result=%v err=%v", result, err)
	}
}

// A bad expansion is rejected as a whole before any of its new tasks execute.
func TestInvalidExpansion(t *testing.T) {
	work := func(context.Context, workflow.Results[string]) (string, error) { return "ok", nil }
	cases := map[string][]workflow.Task[string]{
		"existing ID":       {{ID: "route", Run: work}},
		"future dependency": {{ID: "new", DependsOn: []string{"missing"}, Run: work}},
		"cycle":             {{ID: "a", DependsOn: []string{"b"}, Run: work}, {ID: "b", DependsOn: []string{"a"}, Run: work}},
	}
	for name, additions := range cases {
		t.Run(name, func(t *testing.T) {
			starts := 0
			tasks := []workflow.Task[string]{{ID: "route", Run: work, Expand: func(string) ([]workflow.Task[string], error) { return additions, nil }}}
			_, err := workflow.Execute(context.Background(), tasks, func(workflow.Descriptor) { starts++ })
			if err == nil || starts != 1 {
				t.Fatalf("starts=%d err=%v", starts, err)
			}
		})
	}
}

// Cancellation requested by a running task prevents expansion and later work.
func TestCancellationAfterTask(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	expanded := false
	tasks := []workflow.Task[string]{{ID: "cancel", Run: func(context.Context, workflow.Results[string]) (string, error) { cancel(); return "done", nil }, Expand: func(string) ([]workflow.Task[string], error) { expanded = true; return nil, nil }}}
	_, err := workflow.Execute(ctx, tasks, nil)
	if !errors.Is(err, context.Canceled) || expanded {
		t.Fatalf("expanded=%v err=%v", expanded, err)
	}
}

// Expanded children enter definition order immediately after their producer,
// allowing a ready child to advance before an unrelated initial root.
func TestExpansionPreservesEarlyBranchProgress(t *testing.T) {
	work := func(context.Context, workflow.Results[string]) (string, error) { return "ok", nil }
	tasks := []workflow.Task[string]{
		{ID: "prepare", Run: work, Expand: func(string) ([]workflow.Task[string], error) {
			return []workflow.Task[string]{{ID: "child", DependsOn: []string{"prepare"}, Run: work}}, nil
		}},
		{ID: "unrelated", Run: work},
	}
	order := []string{}
	_, err := workflow.Execute(context.Background(), tasks, func(node workflow.Descriptor) { order = append(order, node.ID) })
	if err != nil || !reflect.DeepEqual(order, []string{"prepare", "child", "unrelated"}) {
		t.Fatalf("order=%v error=%v", order, err)
	}
}
