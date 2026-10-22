# Lexical analysis: english-tfidf-v1

CPU-only algorithms for original source documents, independent of model outputs.
The implementation uses Go's standard library. No embeddings or extra AI calls
are used, and findings do not remove documents from inference.

## Features and weighting

1. Remove a leading BOM, normalize CRLF/CR to LF, and trim surrounding whitespace.
   Keep case and punctuation in the separate model-readable text.
2. Split lexical tokens at anything other than Unicode letters/numbers; lowercase,
   discard tokens shorter than two Unicode runes, and filter the fixed English
   stop-word set in `features.go`. There is no stemming, accent folding, Unicode
   normalization, or language detection. Filtering is never applied to model text.
3. For each source document, count retained terms. Corpus document frequency counts
   each term once per document, and N includes documents with zero retained terms.
4. Weight each term with raw count times smoothed inverse document frequency:

```text
idf(term) = ln((N + 1) / (df(term) + 1)) + 1
weight(term, document) = count(term, document) * idf(term)
```

L2-normalize each document vector. Store only nonzero terms in lexicographic order.
An empty vocabulary yields an empty vector. Cosine similarity is the merge dot
product of normalized sparse vectors; a zero vector scores zero against all
vectors. Scores are clamped to [0,1] for floating-point rounding.

Topic keywords sum normalized document-vector weights in stable document-ID order.
Sort by descending total weight and then term text. This is a lexical importance
ranking, not a probability or model-confidence measure. English stop words and
lack of stemming limit interpretation on multilingual/inflected text.

## Comparisons and bounded results

Enumerate canonical document IDs with i < j. Each pair is compared once, including
cross-topic pairs; no self-pairs or completion-order-dependent grouping occur.
Consecutive pairs form fixed-size batches, with a shorter final batch as needed.
With one document there are no comparison tasks, and overlap merging returns zero.

Each batch records all comparison/threshold counts and retains only the highest
`max-pairs` overlap scores. Merge in batch order and retain global top-K. Keeping
per-batch top-K is sufficient for global top-K; sort score ties by left/right ID.
Duplicate candidates are retained overlap pairs at or above the higher duplicate
threshold. Total candidate counts may exceed displayed counts.

Default settings are top-terms 10, overlap 0.3, duplicate candidates 0.9, batch size
64, and report cap 20. These are configurable development defaults, not calibrated
experimental conclusions. Threshold equality is inclusive. A threshold of zero
can intentionally include zero-similarity pairs.

No dense matrix is saved, but the workload planner still materializes pair batches
and task descriptors in O(D squared) space. This is suitable for the planned small
corpora, not an unbounded streaming comparison engine. Profile actual CPU cost
rather than padding computations with artificial repeated work.

## Determinism, cancellation, and ownership

Sort terms before floating-point accumulation; use stable document/batch order and
explicit rank tie-breaks. Features, vectors, and statistics are treated as immutable
once published. Task-local outputs are merged by the coordinator. CPU functions
check the supplied context; no goroutines or shared mutable result maps are used.

See [lexical tests](../../tests/internal/lexical/lexical_test.go) for numerical fixtures, Unicode/stop-word behavior, empty
vectors, pair coverage, deterministic top-K, invalid configuration, and cancellation.

`NormalizeText` exposes the existing BOM/line-ending/edge-whitespace rule with its
own `NormalizationVersion`. Run identity reuses it for source hashes without doing
tokenization or TF-IDF outside the scheduled CPU work. This does not change the
lexical algorithm or feature-preparation workload.
