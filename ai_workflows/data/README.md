# Input data

Keep workflow inputs here, separate from implementation and generated output.

The [example document-analysis corpus](examples/document-analysis/README.md)
contains six synthetic documents, three topic definitions, and a test-only answer
key. From `../engine/`, the CLI selects this corpus by default.

Later corpora can use their own subdirectories. Each selected dataset must provide
`topics.json` and direct UTF-8 `.txt` children under `documents/`, as described in
the [executor README](../README.md). Generated reports belong in `../output/runs/`.
