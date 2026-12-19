import Foundation
import RuneCore
import RuneFakeK8sSupport
@testable import RuneUI
import XCTest

/// A followed log on a slow node shows its first lines as soon as the node
/// answers. The longer waits after failed reads only slow the reads after a
/// failure: they never hold back the first read of a log, not even right
/// after another pod's log kept failing.
@MainActor
final class LogFollowSlowNodeKPITests: LogStreamingTestCase {
    private let slowPod = PodSummary(
        name: "ember-gate-75c9f746b8-kq2wm",
        namespace: "alpha-zone",
        status: "Running",
        containerNamesLine: "gate,metrics"
    )
    private let failingPodName = "orbit-lens-6f58d7d89b-hx9q2"
    private let nodeDelayNanoseconds: UInt64 = 300_000_000
    private let rounds = 6

    func testFollowingALogOnASlowNodeShowsTheFirstLinesWhenTheNodeAnswersKPI() async throws {
        var fixture = RuneFakeK8sFixture()
        fixture.podLogFirstByteDelayNanoseconds = [slowPod.name: nodeDelayNanoseconds]
        fixture.podLogExtraLineCount = [slowPod.name: 20]

        var overheads: [Double] = []
        for round in 0..<rounds {
            let harness = try await Harness(podName: slowPod.name, containers: "gate,metrics", fixture: fixture)
            defer { harness.close() }
            let state = harness.state
            let viewModel = harness.viewModel
            viewModel.selectedLogContainer = "gate"
            let started = ContinuousClock.now
            viewModel.isLogTailModeEnabled = true
            try await waitUntil("the first lines from the slow node") {
                state.podLogs.contains("pod=\(self.slowPod.name)")
            }
            let elapsed = RuneBenchmarkRecord.seconds(started.duration(to: .now))
            overheads.append(elapsed - Double(nodeDelayNanoseconds) / 1e9)
            XCTAssertNil(state.lastLogFetchError)
            // Check the open stream separately from the first-paint samples.
            if round == 0 {
                try await waitUntil("the follow request") {
                    harness.server.requestLines().contains { $0.contains("follow=true") }
                }
                let line = "line added while the node is answering"
                harness.server.appendLogLine(line, namespace: slowPod.namespace, pod: slowPod.name, container: "gate")
                try await waitUntil("the line from the delayed stream") { state.podLogs.contains(line) }
                XCTAssertGreaterThanOrEqual(started.duration(to: .now), .nanoseconds(Int64(nodeDelayNanoseconds * 2)))
                XCTAssertEqual(harness.logReads(of: slowPod.name), 2)
                XCTAssertEqual(state.podLogs.components(separatedBy: line).count, 2)
            }
        }

        RuneBenchmarkRecord.emit("log_follow_slow_node_first_lines", samplesSeconds: overheads)
        assertOverheadWithinKPI(overheads, what: "first lines on a slow node")
    }

    func testFirstReadOnASlowNodeIsNotHeldBackByAnotherLogsFailedReadsKPI() async throws {
        var fixture = RuneFakeK8sFixture()
        fixture.podLogReadsThatFail = [failingPodName: [1, 2, 3]]
        fixture.podLogFirstByteDelayNanoseconds = [slowPod.name: nodeDelayNanoseconds]
        fixture.podLogExtraLineCount = [slowPod.name: 20]

        var overheads: [Double] = []
        for _ in 0..<rounds {
            let harness = try await Harness(podName: failingPodName, containers: "lens", fixture: fixture)
            defer { harness.close() }
            let state = harness.state
            let viewModel = harness.viewModel
            state.selectedSection = .workloads
            state.setPods(state.pods + [slowPod])
            // Three failed reads in a row: the next read of this log waits
            // eight times the usual, close to 1 s here.
            viewModel.tailLogsReloadNanoseconds = 120_000_000
            viewModel.isLogTailModeEnabled = true
            try await waitUntil("three refused reads in a row") { viewModel.failedLogTailReadsInARow >= 3 }
            XCTAssertNotNil(state.lastLogFetchError)

            let started = ContinuousClock.now
            viewModel.selectedLogContainer = "gate"
            viewModel.selectPod(slowPod)
            try await waitUntil("the automatic log request for the selected pod") {
                harness.logReads(of: self.slowPod.name) > 0
            }
            XCTAssertTrue(state.isLoadingLogs)
            XCTAssertEqual(viewModel.failedLogTailReadsInARow, 0, "Reset the retry delay before the first answer.")
            try await waitUntil("the first lines from the slow node") {
                state.podLogs.contains("pod=\(self.slowPod.name)")
            }
            let elapsed = RuneBenchmarkRecord.seconds(started.duration(to: .now))
            overheads.append(elapsed - Double(nodeDelayNanoseconds) / 1e9)
            XCTAssertEqual(viewModel.failedLogTailReadsInARow, 0, "The other log's failures are not carried over.")
            XCTAssertNil(state.lastLogFetchError, "The other log's error is gone once this log reads.")
            XCTAssertTrue(viewModel.isLogTailModeEnabled)
        }

        RuneBenchmarkRecord.emit("log_follow_slow_node_first_lines_after_failures", samplesSeconds: overheads)
        assertOverheadWithinKPI(overheads, what: "first lines on a slow node after another log failed")
    }

    /// Time beyond the node's own delay: the app's part of the wait.
    private func assertOverheadWithinKPI(_ overheads: [Double], what: String) {
        let sorted = overheads.sorted()
        let middle = sorted.count / 2
        let median = (sorted[(sorted.count - 1) / 2] + sorted[middle]) / 2
        XCTAssertGreaterThanOrEqual(sorted[0], 0, "The node delay must apply to every read.")
        let worst = sorted.last ?? 0
        XCTAssertLessThan(median, 0.25, "Median time beyond the node's delay for \(what): \(sorted)")
        XCTAssertLessThan(worst, 1.0, "Slowest time beyond the node's delay for \(what): \(sorted)")
    }
}
