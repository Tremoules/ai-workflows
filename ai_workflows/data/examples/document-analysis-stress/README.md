# Document analysis stress fixture

This synthetic fixture extends the [20-document example](../document-analysis-large/)
with `doc21.txt`, a 100,704-byte public transit report covering 35 operating
studies. The 21 documents span five topics and total 187,224 source bytes.
The original 20 documents and topic definitions are copied byte for byte.
`expected_assignments.json` includes the new report under public transit.

Use T2 for this fixture. The report exceeds T1's full-prompt input budget.
T2 classifies a bounded head/middle/tail sample and summarizes the entire
report through chunks. Lexical analysis uses the full source text.

Run the pilot from the directory containing `engine/` and `scripts/`:

```sh
python3 scripts/pilot-benchmark.py \
  --dataset data/examples/document-analysis-stress \
  --output output/pilots/stress-t2 \
  --topology T2 --chunk-bytes 5800 --group-size 4 --workers 10 \
  --rounds 1 --expect-residency resident
```

Before collecting timings, run the full workload once with the same model,
topology, and chunk settings. The pilot checks residency. Compare cached
prompt-token coverage and generated token counts separately before
interpreting executor timing differences.
