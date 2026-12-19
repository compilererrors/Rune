"""Exercise the KPI runner's selection and failure handling without building the app."""

import csv
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


RUNNER = Path(__file__).with_name("run-selected-kpis.sh").resolve()
SWIFT = r"""#!/bin/bash
set -eu
if [[ "$1" == --version ]]; then echo "Swift test double"; exit; fi
[[ "$HOME" == "$CFFIXED_USER_HOME" && "$KUBECONFIG" == "$HOME/config" ]]
[[ "$KUBECONFIG" == "$RUNE_ISOLATED_KUBECONFIG" && -f "$KUBECONFIG" ]]
[[ "$RUNE_DISABLE_DEFAULT_KUBECONFIG_DISCOVERY" == 1 && "$RUNE_DISABLE_BOOKMARKED_KUBECONFIGS" == 1 ]]
[[ "$1 $2 $3" == "test -c release" ]]
if [[ "$4" == list ]]; then
    echo build >> "$RESULTS_DIR/builds"
    [[ "$MODE" != empty ]] || exit 0
    echo "SyntheticTests.SampleTests/testUnexpectedKPI"
    echo "SyntheticTests.SampleTests/testUnexpectedKPI"
    echo "SyntheticTests.SampleTests/testExtraBenchmark"
    echo "SyntheticTests.SampleTests/testUnrelated"
    echo "SyntheticTests.RuneMouseHistoryTests/testHistoryRoundTripKPI"
    exit 0
fi
[[ "$4 $5" == "--skip-build --filter" && "$6" == '(^|[.])'*'$' ]]
if [[ "$6" == *testUnexpectedKPI* ]]; then
    if [[ "$MODE" == missing ]]; then exit 0; fi
    if [[ "$MODE" == duplicate ]]; then echo "Test Case 'extra' passed (0 seconds)."; fi
fi
echo "Test Case 'sample' passed (0 seconds)."
"""


class RunnerTests(unittest.TestCase):
    def run_gates(self, tier, mode="normal"):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            swift = root / "swift"
            swift.write_text(SWIFT)
            swift.chmod(0o700)
            env = dict(os.environ, PATH=directory + os.pathsep + os.environ["PATH"],
                       RESULTS_DIR=directory, RUNE_SELECTED_KPI_MODULE_CACHE_DIR=directory,
                       CONFIGURATION="release", RUNS="1", KPI_TIER=tier, MODE=mode)
            run = subprocess.run([RUNNER], env=env, capture_output=True, text=True, timeout=60)
            self.assertEqual((root / "builds").read_text().splitlines(), ["build"])
            self.assertEqual(run.returncode, 0 if mode == "normal" else 1, run.stderr)
            if mode == "empty":
                self.assertIn("No XCTest benchmarks", run.stderr)
                return []
            with (root / "results.tsv").open() as results:
                rows = list(csv.DictReader(results, delimiter="\t"))
            names = [row["filter"] for row in rows]
            self.assertEqual(len(names), len(set(names)))
            self.assertEqual([row["filter"] for row in rows if row["status"] == "fail"],
                             [] if mode == "normal" else ["SampleTests/testUnexpectedKPI"])
            return names

    def test_only_full_discovers_additional_benchmarks(self):
        fast = self.run_gates("fast")
        full = self.run_gates("full")
        self.assertIn("RuneMouseHistoryTests/testHistoryRoundTripKPI", fast)
        self.assertTrue(set(fast) < set(full))
        for name in ("SampleTests/testUnexpectedKPI", "SampleTests/testExtraBenchmark"):
            self.assertIn(name, full)
            self.assertNotIn(name, fast)
        self.assertNotIn("SampleTests/testUnrelated", full)

    def test_incomplete_or_ambiguous_runs_fail(self):
        for mode in ("empty", "missing", "duplicate"):
            with self.subTest(mode=mode):
                self.run_gates("full", mode)


if __name__ == "__main__":
    unittest.main()
