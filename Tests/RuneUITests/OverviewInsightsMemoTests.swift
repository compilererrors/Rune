import Foundation
@testable import RuneCore
@testable import RuneUI
import XCTest

/// The Overview reads its insights and pod counts on every update of the
/// root view. They are worked out once for a set of lists.
@MainActor
final class OverviewInsightsMemoTests: XCTestCase {
    func testAskingAgainGivesTheSameInsightsUntilAListChanges() {
        let (state, viewModel) = make()
        // Every 17th pod is pending and every 9th event a warning: 12 of each.
        setOverview(pods: pods(count: 200), events: warnings(count: 100), in: state)

        XCTAssertTrue(runeArraysShareStorage(viewModel.overviewUnhealthyItems, viewModel.overviewUnhealthyItems))
        XCTAssertTrue(runeArraysShareStorage(viewModel.overviewIncidentTimelineItems, viewModel.overviewIncidentTimelineItems))
        XCTAssertEqual(viewModel.overviewIncidentTimelineItems.count, 8)
        XCTAssertEqual(viewModel.overviewUnhealthyItems.count, 8)
        XCTAssertEqual(viewModel.overviewPodStatusCounts["pending"], 12)
        XCTAssertEqual(viewModel.overviewPodStatusCounts["running"], 188)

        setOverview(pods: [PodSummary(name: "sample-only", namespace: "default", status: "Running")], events: [], in: state)

        XCTAssertTrue(viewModel.overviewIncidentTimelineItems.isEmpty)
        XCTAssertTrue(viewModel.overviewUnhealthyItems.isEmpty)
        XCTAssertEqual(viewModel.overviewPodStatusCounts, ["running": 1])
    }

    func testCriticalItemsComeFirstAndTheListStopsAtItsLimit() {
        let warningPods = (0..<12).map { PodSummary(name: "pending-\($0)", namespace: "default", status: "Pending") }
        let criticalPods = (0..<10).map {
            PodSummary(name: "crash-\($0)", namespace: "default", status: "Running", statusReason: "CrashLoopBackOff")
        }
        let projector = OverviewInsightsProjector(pods: warningPods + criticalPods, deployments: [], services: [], events: [])

        let items = projector.unhealthyItems()

        XCTAssertEqual(items.map(\.title), (0..<8).map { "crash-\($0)" })
        XCTAssertTrue(items.allSatisfy { $0.severity == .critical })

        let mixed = OverviewInsightsProjector(
            pods: Array(warningPods.prefix(3)) + Array(criticalPods.prefix(2)),
            deployments: [],
            services: [],
            events: []
        ).unhealthyItems()
        XCTAssertEqual(mixed.map(\.title), ["crash-0", "crash-1", "pending-0", "pending-1", "pending-2"])
    }

    func testTheIncidentTimelineKeepsTheFirstWarningsInOrder() {
        let events = (0..<30).map { index in
            EventSummary(
                type: index.isMultiple(of: 3) ? "Normal" : "warning",
                reason: "Reason\(index)",
                objectName: "sample-pod",
                message: "Synthetic event \(index)"
            )
        }
        let projector = OverviewInsightsProjector(pods: [], deployments: [], services: [], events: events)

        XCTAssertEqual(
            projector.incidentTimelineItems().map(\.title),
            [1, 2, 4, 5, 7, 8, 10, 11].map { "Reason\($0) • sample-pod" }
        )
        XCTAssertEqual(projector.incidentTimelineItems(limit: 2).count, 2)
    }

    /// 5,000 pods and 20,000 events: what the Overview asks for in one update.
    func testWhatTheOverviewAsksPerUpdateStaysCheapForALargeCluster() {
        let (state, viewModel) = make()
        setOverview(pods: pods(count: 5_000), events: warnings(count: 20_000), in: state)
        let clock = ContinuousClock()
        func ask() {
            _ = viewModel.overviewUnhealthyItems
            _ = viewModel.overviewGitOpsRollupItems
            _ = viewModel.overviewIncidentTimelineItems
            _ = viewModel.overviewDependencyItems
            for _ in 0..<6 {
                _ = viewModel.overviewPodStatusCounts["running"]
            }
        }

        var start = clock.now
        ask()
        let firstSeconds = RuneBenchmarkRecord.seconds(clock.now - start)
        var samples: [Double] = []
        for _ in 0..<40 {
            start = clock.now
            ask()
            samples.append(RuneBenchmarkRecord.seconds(clock.now - start))
        }
        samples.sort()
        RuneBenchmarkRecord.emit("overview-insights-large-first", samplesSeconds: [firstSeconds])
        RuneBenchmarkRecord.emit("overview-insights-large-per-update", samplesSeconds: samples)

        XCTAssertLessThan(
            samples[samples.count / 2],
            0.000_2,
            "KPI: the Overview's insights for unchanged lists should cost under 0.2 ms per update (median of 40)."
        )
    }

    private func make() -> (RuneAppState, RuneAppViewModel) {
        let state = RuneAppState()
        return (state, RuneAppViewModel(state: state, bookmarkManager: .inMemory()))
    }

    private func setOverview(pods: [PodSummary], events: [EventSummary], in state: RuneAppState) {
        state.setOverviewSnapshot(
            pods: pods,
            deploymentsCount: 0,
            servicesCount: 0,
            ingressesCount: 0,
            configMapsCount: 0,
            cronJobsCount: 0,
            nodesCount: 0,
            clusterCPUPercent: nil,
            clusterMemoryPercent: nil,
            events: events
        )
    }

    private func pods(count: Int) -> [PodSummary] {
        (0..<count).map { index in
            PodSummary(
                name: String(format: "sample-pod-%05d", index),
                namespace: "team-\(index % 8)",
                status: index % 17 == 0 ? "Pending" : "Running",
                containersReady: "1/1"
            )
        }
    }

    private func warnings(count: Int) -> [EventSummary] {
        (0..<count).map { index in
            EventSummary(
                type: index % 9 == 0 ? "Warning" : "Normal",
                reason: "Reason\(index % 50)",
                objectName: "sample-pod-\(index % 700)",
                message: "Synthetic event \(index)",
                lastTimestamp: "2026-01-01T10:00:00Z",
                involvedKind: "Pod",
                involvedNamespace: "default"
            )
        }
    }
}
