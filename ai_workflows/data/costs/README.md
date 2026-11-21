# Frozen task-cost profiles

`development.json` contains **illustrative, unmeasured estimates**, not pilot data:
one second per inference family and one millisecond per CPU/coordination family.
It exists to exercise the policy without inventing hidden defaults. Do not use
it to claim a calibrated critical-path performance advantage.

A profile supplies `name`, `units: "ns"`, and every family listed in the example.
Each cost is a positive integer at most 1,000,000,000,000 estimated nanoseconds.
Unknown JSON fields, missing costs, invalid units, and trailing data are rejected.
Future pilots should freeze model/workload-specific estimates in separate named
files before measured runs. Costs are task-family averages/estimates, including
singleton/empty reductions, not guaranteed exact durations of every task instance.

The run record preserves all values, the absolute source path, and SHA-256 of the
original bytes. No observed duration from the same execution updates the profile.
See the [policy guide](../../docs/engine/critical-path.md).

## Measured profiles

`scripts/calibrate-cost-profile.py --campaign output/benchmarks/<pilot-id>` derives
a profile from the usable sequential runs of a pilot campaign. It writes two files:

- `<name>.json`: the strict profile that Go loads.
- `<name>.calibration.json`: provenance, per-family statistics, and a sensitivity
  check.

The provenance covers the dataset and model fingerprints, generation, lexical and T2
settings, the binary, and the source runs. The default name is
`<model>-<dataset>-sequential-v1`.

- **Estimator:** each family's cost is the mean `run_ns` of every completed
  instance, averaged with equal weight over the topologies where the family occurs.
  The policy applies one cost per instance, so singleton or empty coordination
  reductions are included. The sidecar also records the inference-only mean.
- **Why means:** per-task clocks are coarse on Windows, at about 0.5 ms steps. A
  median rounds short CPU tasks to zero, while a mean over many tasks averages the
  steps out. A family with no observed tick is floored at 1 ns, the loader's minimum.
- **Why sequential runs:** they are uncontended and do not depend on workers or the
  client limit, so one profile serves every cell. The pilot's concurrent FIFO runs
  only feed the sensitivity table: concurrent inference time divided by sequential
  inference time, per family and configuration.
- **Missing families:** a family the source runs never register is imputed from its
  closest analogue (`document-group` ↔ `topic-group`) and labelled as imputed.

Calibrate from a pilot, never from the evaluation campaign. The script refuses a
`purpose=campaign` source. A profile is frozen once used: the script never
overwrites one, so recalibrating means a new `--name`. A profile is valid only for
the dataset, model, and settings recorded in its sidecar.
