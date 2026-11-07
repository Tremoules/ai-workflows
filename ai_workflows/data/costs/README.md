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
