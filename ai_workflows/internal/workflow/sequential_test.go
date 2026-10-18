package workflow

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

// TestDependencyOrder also checks that a task can see only declared inputs,
// even when unrelated tasks have already completed.
func TestDependencyOrder(t *testing.T) {
	var order []string
	tasks := []Task{
		{ID: "join", DependsOn: []string{"a", "b"}, Run: func(_ context.Context, inputs Results) (string, error) {
			if !reflect.DeepEqual(inputs, Results{"a": "A", "b": "B"}) {
				t.Fatalf("join inputs: %v", inputs)
			}
			return inputs["a"] + inputs["b"], nil
		}},
		{ID: "a", Run: func(_ context.Context, inputs Results) (string, error) {
			if len(inputs) != 0 {
				t.Fatal("unexpected inputs")
			}
			return "A", nil
		}},
		{ID: "b", Run: func(_ context.Context, inputs Results) (string, error) {
			if len(inputs) != 0 {
				t.Fatal("undeclared inputs leaked")
			}
			return "B", nil
		}},
	}
	results, err := Execute(context.Background(), tasks, func(id string) { order = append(order, id) })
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
	work := func(context.Context, Results) (string, error) { calls++; return "ok", nil }
	cases := map[string][]Task{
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
			if _, err := Execute(context.Background(), tasks, nil); err == nil {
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
	tasks := []Task{
		{ID: "a", Run: func(context.Context, Results) (string, error) { return "done", nil }},
		{ID: "b", Run: func(context.Context, Results) (string, error) { return "", failure }},
		{ID: "c", Run: func(context.Context, Results) (string, error) { later = true; return "", nil }},
	}
	results, err := Execute(context.Background(), tasks, nil)
	if !errors.Is(err, failure) || later || len(results) != 1 || results["a"] != "done" {
		t.Fatalf("results=%v error=%v later=%v", results, err, later)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Execute(ctx, tasks, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}
