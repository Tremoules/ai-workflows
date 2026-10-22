package lexical_test

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"

	"ai_workflows/internal/lexical"
)

// Known tokens test fixed stop words, Unicode behavior, model-input preservation,
// line-ending normalization, repeated terms, and discarded one-character tokens.
func TestPrepare(t *testing.T) {
	f, err := lexical.Prepare(context.Background(), "\ufeffThe SOLAR solar, café!\r\n42 x and is.")
	if err != nil {
		t.Fatal(err)
	}
	if f.Text != "The SOLAR solar, café!\n42 x and is." || f.Tokens != 4 || !reflect.DeepEqual(f.Counts, map[string]int{"solar": 2, "café": 1, "42": 1}) {
		t.Fatalf("features=%+v", f)
	}
}

// An analytically computed fixture verifies the IDF formula and normalization.
func TestTFIDFAndCosine(t *testing.T) {
	ctx := context.Background()
	a, _ := lexical.Prepare(ctx, "apple apple banana")
	b, _ := lexical.Prepare(ctx, "banana cherry")
	empty, _ := lexical.Prepare(ctx, "the and is")
	corpus, err := lexical.Statistics(ctx, []lexical.Features{a, b, empty})
	if err != nil {
		t.Fatal(err)
	}
	if corpus.Documents != 3 || corpus.Frequencies["banana"] != 2 || corpus.Frequencies["apple"] != 1 {
		t.Fatalf("corpus=%+v", corpus)
	}
	av, err := lexical.BuildVector(ctx, a, corpus)
	if err != nil {
		t.Fatal(err)
	}
	bv, _ := lexical.BuildVector(ctx, b, corpus)
	zero, _ := lexical.BuildVector(ctx, empty, corpus)
	apple := 2 * (math.Log(4.0/2) + 1)
	banana := math.Log(4.0/3) + 1
	norm := math.Sqrt(apple*apple + banana*banana)
	if len(av.Weights) != 2 || av.Weights[0].Term != "apple" || math.Abs(av.Weights[0].Score-apple/norm) > 1e-12 {
		t.Fatalf("vector=%+v", av)
	}
	identical, _ := lexical.Cosine(ctx, av, av)
	different, _ := lexical.Cosine(ctx, av, bv)
	emptyScore, _ := lexical.Cosine(ctx, av, zero)
	if math.Abs(identical-1) > 1e-12 || different <= 0 || different >= 1 || emptyScore != 0 || len(zero.Weights) != 0 {
		t.Fatalf("scores=%v %v %v", identical, different, emptyScore)
	}
	terms, err := lexical.ImportantTerms(ctx, []lexical.Vector{{Weights: []lexical.Weight{{Term: "z", Score: 1}, {Term: "a", Score: 1}}}}, 1)
	if err != nil || len(terms) != 1 || terms[0].Term != "a" {
		t.Fatalf("term ties=%v err=%v", terms, err)
	}
}

// Every unordered pair is generated once, including the short final batch.
func TestPairCoverageAndBoundedMerging(t *testing.T) {
	ids := []string{"a", "b", "c", "d", "e"}
	batches := lexical.PairBatches(ids, 3)
	seen := map[lexical.Pair]bool{}
	for _, batch := range batches {
		if len(batch) > 3 {
			t.Fatal("batch too large")
		}
		for _, pair := range batch {
			if pair.Left >= pair.Right || seen[pair] {
				t.Fatal("duplicate/self/noncanonical pair")
			}
			seen[pair] = true
		}
	}
	if len(seen) != 10 || len(batches) != 4 {
		t.Fatalf("pairs=%d batches=%d", len(seen), len(batches))
	}
	vectors := map[string]lexical.Vector{}
	for _, id := range ids {
		vectors[id] = lexical.Vector{Weights: []lexical.Weight{{Term: "same", Score: 1}}}
	}
	config := lexical.DefaultConfig()
	config.MaxReportedPairs = 2
	outputs := []lexical.PairBatch{}
	for _, batch := range batches {
		result, err := lexical.Compare(context.Background(), batch, vectors, config)
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Pairs) > 2 {
			t.Fatal("unbounded output")
		}
		outputs = append(outputs, result)
	}
	merged, err := lexical.Merge(context.Background(), outputs, config)
	if err != nil {
		t.Fatal(err)
	}
	if merged.Compared != 10 || merged.OverlapCount != 10 || merged.DuplicateCount != 10 || len(merged.Pairs) != 2 {
		t.Fatalf("merged=%+v", merged)
	}
	if merged.Pairs[0].Pair != (lexical.Pair{Left: "a", Right: "b"}) || merged.Pairs[1].Pair != (lexical.Pair{Left: "a", Right: "c"}) {
		t.Fatal("unstable score ties")
	}
}

// Config failures happen before work; cancellation reaches every CPU task family.
func TestValidationAndCancellation(t *testing.T) {
	cases := []lexical.Config{
		{TopTerms: 0, OverlapThreshold: 0.3, DuplicateThreshold: 0.9, PairBatchSize: 1, MaxReportedPairs: 1},
		{TopTerms: 1, OverlapThreshold: 0.9, DuplicateThreshold: 0.3, PairBatchSize: 1, MaxReportedPairs: 1},
		{TopTerms: 1, OverlapThreshold: math.NaN(), DuplicateThreshold: 0.9, PairBatchSize: 1, MaxReportedPairs: 1},
	}
	for _, config := range cases {
		if config.Validate() == nil {
			t.Fatal("accepted invalid settings")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := lexical.Prepare(ctx, "solar panels"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := lexical.Statistics(ctx, []lexical.Features{{Counts: map[string]int{"solar": 1}}}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := lexical.BuildVector(ctx, lexical.Features{Counts: map[string]int{"solar": 1}}, lexical.Corpus{Documents: 1, Frequencies: map[string]int{"solar": 1}}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := lexical.Compare(ctx, []lexical.Pair{{Left: "a", Right: "b"}}, nil, lexical.DefaultConfig()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := lexical.Merge(ctx, []lexical.PairBatch{{}}, lexical.DefaultConfig()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
