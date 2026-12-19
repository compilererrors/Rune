# macOS Build Script

`build-macos-app.sh` creates a local Rune app bundle for development and testing.

## Build

```bash
scripts/build-macos-app.sh
```

Output:

```text
dist/Rune.app
```

Open it with:

```bash
open dist/Rune.app
```

## Homebrew cask

`update-homebrew-cask.sh` points `Casks/rune.rb` at the latest published
GitHub release. It downloads the release zip, checks it against the digest
GitHub reports, and changes only the cask's version and sha256 lines.

```bash
scripts/update-homebrew-cask.sh --check
scripts/update-homebrew-cask.sh
```

With `--check` it changes nothing and exits with 1 when the cask is behind.

## Process UI checks

The process UI helper `rune-ui-smoke-ax.swift` also checks changes to Settings
without restarting the app (`enable-skip-cluster`, then `skip-cluster-nav`).
Its `write-dialog` check requires the disposable `fake-orbit-mesh` context,
reviews the first production confirmation, and cancels the final action.

## Selected release KPIs

The release gate has two tiers.

### Fast tier

The flows people feel in every session: typing in the terminal and in YAML,
shell output reaching the screen, switching shell tabs, resizing the window
and the inspector, scrolling large tables and documents, following and
searching logs, the first lines of a followed log on a slow node, also right
after another log kept failing, text size steps, reaching scroll bars while a
long log scrolls, a watch coming back after its credential was rotated, and
cold start.
It also checks mouse history, fresh pod health and restart rankings, visible
diagnostics with managed fields hidden, and syntax highlighting when toggling
whitespace markers. Request checks cover cancellation, inspector loads, warm
display and refreshes after a pod disappears.

Run this local check before starting the release build.

```bash
KPI_TIER=fast CONFIGURATION=release RUNS=3 scripts/run-selected-kpis.sh
```

### Full tier

The full tier adds REST metrics, native auth, cloud import, idle CPU and
wakeups, memory with many long tabs, and the remaining load and search paths.
It discovers XCTest methods containing `KPI` or `Benchmark` in the built test
inventory. Give new synthetic benchmarks one of those names. List functional
checks and fast gates explicitly in the script.
Run it nightly or before a major release:

```bash
CONFIGURATION=release RUNS=3 scripts/run-selected-kpis.sh
```

Timing KPIs are sensitive to machine load. Run them on a quiet machine, and
compare a candidate with a baseline from paired, alternating runs.

The runner builds once and starts a fresh test process for each gate with an
isolated home and an empty Kubernetes configuration. It stores local logs and
environment metadata under the ignored `test-reports/` directory. The elapsed
time includes test process startup. Use the measurements below for comparisons.

## Compare benchmark measurements

`compare-kpi-benchmarks.py` compares explicit `RUNE_BENCHMARK ` JSON records
in XCTest logs. Each record contains a synthetic `name`, `configuration`
(`release` or `debug`), positive `iterations` per sample, and a nonempty
`samples_seconds` array of finite positive batch durations.

```bash
python3 scripts/compare-kpi-benchmarks.py \
  --before test-reports/before.log --after test-reports/after.log \
  --before-label baseline --after-label candidate \
  --json-output test-reports/comparison.json \
  --markdown-output test-reports/comparison.md
```

Each input option accepts multiple logs. Use equivalent hardware and workloads;
labels and metric names must be synthetic identifiers. The report pools samples
for matching names, configurations and iteration counts, reporting median, p95
(nearest rank), throughput and percentage changes. Negative latency changes
mean faster. Small sample counts do not establish statistical significance.

Exit code 0 means the comparison is complete, not that a performance target
passed. Exit code 1 preserves failed, skipped or incomplete XCTest runs, invalid records,
missing measurements and incompatible workloads; exit code 2 signals a CLI or
output error. Reports omit raw log content and input paths. Existing XCTest
clock output alone is not sufficient: build configuration and workload must be
explicit in benchmark records. Without output options, Markdown goes to stdout.

Run the synthetic report tests with
`python3 scripts/test-compare-kpi-benchmarks.py`.

## OAuth and import tuning KPIs

The selected runner includes the existing 200-initialization and rapid table
selection gates, the import metadata projection gate, and the native OAuth
foundation checks. No browser sign-in or real provider is used by these tests.

OAuth round-trip and sheet-churn benchmarks each report seven samples of 500
operations. Every round trip must return the expected synthetic code; canceled
sheets must have no active authorization. The p95 budget is 500 ms per batch in
release and 1 second in debug. A separate functional KPI rejects 128/128 stale
cross-sheet callbacks. Active authorization is limited to 16 attempts by default
(configurable from 1 to 64), while consumed, canceled and expired attempts release
their slots. Closed sheets do not retain per-sheet generation history.

Import projection reports seven samples of duplicate resolution, review
aggregation and preference-name projection for 40 synthetic files containing
160 contexts. Its existing best-of-three gate remains 90 ms in release and
180 ms in debug; the median/p95 report supplements that gate. Fixture creation
and preflight remain outside the timed resolution workload on both versions.

For a before/after comparison, build the same benchmark sources against both
production revisions. Preserve the old executable before rebuilding, run old
and new executables serially in alternating order, and keep their logs separate.
Record source and benchmark fingerprints alongside local results. Exclude
compilation from timing and retain failed runs in the comparison. Use the
ignored `test-reports/` directory for local evidence.
