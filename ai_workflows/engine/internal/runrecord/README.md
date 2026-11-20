# Run record lifecycle

This package combines a resolved configuration snapshot, input/software/environment
identity, backend observations, and a completed metrics snapshot into schema-1
`run.json`. It depends on domain/configuration types; the separate metrics collector
remains independent of those types and of persistence.

1. `Resolve` records explicit/default settings, implicit constants, absolute paths,
   and invocation arguments. `Fingerprint` identifies the exact loaded corpus.
2. `LocalMetadata` captures best-effort client/build/checkout information outside
   workflow timing. The Ollama adapter supplies its own read-only backend snapshot.
3. `Create` reserves a fresh directory and writes an initial running manifest after
   CLI/input preflight. No worker ever writes this file.
4. Execute the workflow using a context with the metrics recorder attached.
5. `Finalize` records success/failure/cancellation, saves successful domain outputs
   with `analysis.SaveTo`, and updates `run.json`. It checks workflow/lexical
   configuration agreement and assigns the recorded inference settings to results.

When metrics are enabled, `Finalize` also derives `metrics.breakdown`
(`BuildBreakdown`) after the artifact save: CPU/lexical, Ollama, and global views
over the same snapshot, including partial observations from failed runs. It stays
null on the initial manifest and when metrics are disabled.

Finalization is once per writer. Workflow and persistence errors are joined so
neither cause is lost. Partial artifacts can remain on a filesystem error; their
availability and the persistence failure are explicit. Initial/final manifest writes
are outside makespan. Updates use a synced temporary sibling and rename, leaving
the older record if replacement fails; callers must surface the error. This does
not guarantee recovery from forced termination or power failure.

Unknown metadata stays null with provenance/reasons. Current records are development
runs with uncontrolled model residency and unevaluated semantic quality. No benchmark
statistics or inferred CPU/GPU utilization are invented.

See the [schema and timing specification](../../../docs/run-records.md),
[persistence/identity tests](../../tests/internal/runrecord/record_test.go), and
[CLI integration tests](../../tests/cmd/ai-workflows/cli_test.go).

Concurrent records include the effective policy/admission settings. Fixed fork-join
also records its frozen partition rule and task/region observations. The additive
`fixed.timing_boundary` identifies report-publication timing for sequential and
joined-worker timing for current concurrent runs. See the
[fork-join guide](../../../docs/engine/fixed-fork-join.md) for placement and barriers.


MapReduce adds `fixed.stage_plan=keyed-bulk-stages-v1`, a keyed grouping rule and
stage-scoped FIFO/critical-path scheduler identity. Its task keys, stage spans
and successful shuffle references/counts are additive metrics fields. All
concurrent runs retain joined-worker timing. See the
[MapReduce guide](../../../docs/engine/map-reduce.md).
