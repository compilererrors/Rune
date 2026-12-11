import XCTest
@testable import RuneCore

/// A followed log is read again every few seconds. A read that brings the
/// same lines must leave the text alone, and one that brings more must only
/// add them at the end: then the view has nothing, or only the new lines, to
/// draw. The header's time is the time of the first read of such a run.
@MainActor
final class LogSnapshotContinuationTests: XCTestCase {
    private let start = Date(timeIntervalSince1970: 1_800_000_000)

    func testAPodReadWithTheSameLinesLeavesTheTextAsItIs() {
        let state = RuneAppState()
        readPod("line 1\nline 2\n", after: 0, into: state)
        let shown = state.podLogs

        readPod("line 1\nline 2\n", after: 3, into: state)

        XCTAssertEqual(state.podLogs, shown)
        XCTAssertEqual(state.lastLogUpdatedAt, start.addingTimeInterval(3), "The time of the last read still moves on.")
    }

    func testAPodReadWithMoreLinesOnlyAddsThemAtTheEnd() {
        let state = RuneAppState()
        readPod("line 1\nline 2\n", after: 0, into: state)
        let shown = state.podLogs

        readPod("line 1\nline 2\nline 3\n", after: 3, into: state)

        XCTAssertTrue(state.podLogs.hasPrefix(shown))
        XCTAssertEqual(String(state.podLogs.dropFirst(shown.count)), "\nline 3")
    }

    func testAPodReadWhoseWindowMovedIsANewSnapshotWithItsOwnTime() {
        let state = RuneAppState()
        readPod("line 1\nline 2\n", after: 0, into: state)

        readPod("line 2\nline 3\n", after: 3, into: state)

        XCTAssertTrue(state.podLogs.contains(stamp(after: 3)))
        XCTAssertFalse(state.podLogs.contains(stamp(after: 0)))
        XCTAssertTrue(state.podLogs.hasSuffix("line 2\nline 3"))
    }

    func testAnotherPodStartsItsOwnSnapshot() {
        let state = RuneAppState()
        readPod("line 1\n", after: 0, into: state)

        readPod("line 1\n", pod: "sample-pod-b", after: 3, into: state)
        XCTAssertTrue(state.podLogs.contains(stamp(after: 3)))
        XCTAssertTrue(state.podLogs.contains("default/sample-pod-b"))

        readPod("line 1\n", after: 6, into: state)
        XCTAssertTrue(state.podLogs.contains(stamp(after: 6)), "What is on screen is the other pod's log, not a run to continue.")
        XCTAssertTrue(state.podLogs.contains("default/sample-pod-a"))
    }

    func testAnEmptyReadFollowedByLinesIsANewSnapshot() {
        let state = RuneAppState()
        readPod("", after: 0, into: state)
        XCTAssertTrue(state.podLogs.hasSuffix("[no log lines returned]"))

        readPod("line 1\n", after: 3, into: state)

        XCTAssertTrue(state.podLogs.hasSuffix("line 1"))
        XCTAssertFalse(state.podLogs.contains("[no log lines returned]"))
    }

    func testAUnifiedReadContinuesTheSameWayAndFollowsItsPods() {
        let state = RuneAppState()
        readUnified("[pod-a] line 1\n", pods: ["pod-a"], after: 0, into: state)
        let shown = state.unifiedServiceLogs

        readUnified("[pod-a] line 1\n", pods: ["pod-a"], after: 3, into: state)
        XCTAssertEqual(state.unifiedServiceLogs, shown)

        readUnified("[pod-a] line 1\n[pod-a] line 2\n", pods: ["pod-a"], after: 6, into: state)
        XCTAssertTrue(state.unifiedServiceLogs.hasPrefix(shown))
        XCTAssertTrue(state.unifiedServiceLogs.hasSuffix("\n[pod-a] line 2"))

        readUnified("[pod-a] line 1\n[pod-a] line 2\n", pods: ["pod-a", "pod-b"], after: 9, into: state)
        XCTAssertTrue(state.unifiedServiceLogs.contains("Sources: pod-a, pod-b"))
        XCTAssertEqual(state.unifiedServiceLogPods, ["pod-a", "pod-b"])
    }

    private func readPod(_ logs: String, pod: String = "sample-pod-a", after seconds: TimeInterval, into state: RuneAppState) {
        state.replacePodLogRead(
            logs,
            contextName: "sample-context",
            namespace: "default",
            podName: pod,
            loadedAt: start.addingTimeInterval(seconds)
        )
    }

    private func readUnified(_ logs: String, pods: [String], after seconds: TimeInterval, into state: RuneAppState) {
        state.replaceUnifiedServiceLogRead(
            logs,
            pods: pods,
            contextName: "sample-context",
            namespace: "default",
            kind: .deployment,
            resourceName: "sample-workload",
            loadedAt: start.addingTimeInterval(seconds)
        )
    }

    private func stamp(after seconds: TimeInterval) -> String {
        ISO8601DateFormatter().string(from: start.addingTimeInterval(seconds))
    }
}
