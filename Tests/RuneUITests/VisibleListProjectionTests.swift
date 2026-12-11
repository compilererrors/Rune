import Foundation
@testable import RuneCore
@testable import RuneUI
import XCTest

/// The views ask for the visible list on every update of the root view. A
/// list is filtered and sorted again only when what it is made from changed:
/// the rows, the search text, the sort, the focus.
@MainActor
final class VisibleListProjectionTests: XCTestCase {
    func testAskingForTheEventsAgainGivesTheSameList() {
        let (state, viewModel) = make()
        state.setEvents(events(count: 400))

        XCTAssertTrue(sameList(viewModel.visibleEvents, viewModel.visibleEvents))
    }

    func testTheEventListFollowsSortSearchAndNewEvents() {
        let (state, viewModel) = make()
        state.setEvents(events(count: 400))
        let byReason = viewModel.visibleEvents
        XCTAssertEqual(byReason.first?.reason, "Reason000")

        viewModel.toggleEventSort(.reason)
        XCTAssertEqual(viewModel.visibleEvents.first?.reason, "Reason399")

        viewModel.setResourceSearchQuery("Reason042")
        XCTAssertEqual(viewModel.visibleEvents.map(\.reason), ["Reason042"])

        viewModel.setResourceSearchQuery("")
        state.setEvents(events(count: 3))
        XCTAssertEqual(viewModel.visibleEvents.map(\.reason), ["Reason002", "Reason001", "Reason000"])
    }

    func testEventsSortedByLastSeenKeepTheirOrderAcrossOffsetsAndUnknownTimes() {
        let (state, viewModel) = make()
        state.setEvents([
            ("later", "2026-01-01T09:30:00.250Z"),
            ("earlier", "2026-01-01T10:00:00+01:00"),
            ("missing", nil),
            ("invalid", "unknown")
        ].map { name, timestamp in
            EventSummary(type: "Normal", reason: name, objectName: "sample", message: "Synthetic event", lastTimestamp: timestamp)
        })

        viewModel.toggleEventSort(.lastSeen)
        XCTAssertEqual(viewModel.visibleEvents.map(\.reason), ["later", "earlier", "invalid", "missing"])
        viewModel.toggleEventSort(.lastSeen)
        XCTAssertEqual(viewModel.visibleEvents.map(\.reason), ["earlier", "later", "invalid", "missing"])
    }

    func testAskingForTheHelmReleasesAgainGivesTheSameList() {
        let (state, viewModel) = make()
        state.setHelmReleases((0..<60).map {
            HelmReleaseSummary(
                name: String(format: "release-%03d", $0),
                namespace: "default",
                revision: $0,
                updated: "2026-01-01 10:00:00",
                status: "deployed",
                chart: "sample-1.0.\($0)",
                appVersion: "1.0"
            )
        })

        XCTAssertTrue(sameList(viewModel.visibleHelmReleases, viewModel.visibleHelmReleases))
        XCTAssertEqual(viewModel.visibleHelmReleases.first?.name, "release-000")

        viewModel.toggleHelmReleaseSort(.name)
        XCTAssertEqual(viewModel.visibleHelmReleases.first?.name, "release-059")
    }

    func testAskingForTheOperatorResourcesAgainGivesTheSameListAndPage() {
        let (state, viewModel) = make()
        state.setOperatorResources((0..<120).map {
            OperatorResourceSummary(
                family: "example.test",
                kind: "Sample",
                apiPath: "/apis/example.test/v1/namespaces/default/samples",
                name: String(format: "sample-%03d", $0),
                namespace: "default",
                status: "Ready",
                message: ""
            )
        })

        XCTAssertTrue(sameList(viewModel.visibleOperatorResources, viewModel.visibleOperatorResources))
        XCTAssertTrue(sameList(viewModel.pagedOperatorResources, viewModel.pagedOperatorResources))
        XCTAssertEqual(viewModel.pagedOperatorResources.count, 40)
        let firstPage = viewModel.pagedOperatorResources

        viewModel.pageOperatorResourcesForward()
        XCTAssertNotEqual(viewModel.pagedOperatorResources.first?.name, firstPage.first?.name)

        viewModel.setOperatorResourceFocus(.unhealthy)
        XCTAssertTrue(viewModel.visibleOperatorResources.isEmpty)
    }

    /// Sorting by time must read each event's time once, not on every comparison.
    func testSortingManyEventsByLastSeenStaysFast() {
        let (state, viewModel) = make()
        state.setEvents(events(count: 20_000))
        let clock = ContinuousClock()

        var start = clock.now
        viewModel.toggleEventSort(.lastSeen)
        let sorted = viewModel.visibleEvents
        let firstSeconds = RuneBenchmarkRecord.seconds(clock.now - start)

        start = clock.now
        for _ in 0..<50 {
            _ = viewModel.visibleEvents
        }
        let repeatedSeconds = RuneBenchmarkRecord.seconds(clock.now - start) / 50
        RuneBenchmarkRecord.emit("visible-events-20000-first-sort-by-last-seen", samplesSeconds: [firstSeconds])
        RuneBenchmarkRecord.emit("visible-events-20000-repeated-access", samplesSeconds: [repeatedSeconds])

        XCTAssertEqual(sorted.count, 20_000)
        #if DEBUG
        let maximumFirstSeconds = 2.5
        #else
        let maximumFirstSeconds = 0.6
        #endif
        XCTAssertLessThan(
            firstSeconds,
            maximumFirstSeconds,
            "KPI: sorting 20,000 events by last seen should take under \(maximumFirstSeconds) s."
        )
        XCTAssertLessThan(
            repeatedSeconds,
            0.000_05,
            "KPI: asking again for an unchanged list of 20,000 events should cost under 50 µs."
        )
    }

    /// Most events share a type, so nearly every comparison falls through to
    /// the tie-break; it must not do more work than it needs to decide.
    func testSortingManyEventsByTypeStaysFast() {
        let (state, viewModel) = make()
        state.setEvents(events(count: 20_000))
        let clock = ContinuousClock()

        let start = clock.now
        viewModel.toggleEventSort(.type)
        let sorted = viewModel.visibleEvents
        let seconds = RuneBenchmarkRecord.seconds(clock.now - start)
        RuneBenchmarkRecord.emit("visible-events-20000-first-sort-by-type", samplesSeconds: [seconds])

        XCTAssertEqual(sorted.count, 20_000)
        XCTAssertEqual(sorted.first?.type, "Normal")
        #if DEBUG
        let maximumSeconds = 4.0
        #else
        let maximumSeconds = 1.0
        #endif
        XCTAssertLessThan(seconds, maximumSeconds, "KPI: sorting 20,000 events by type should take under \(maximumSeconds) s.")
    }

    private func make() -> (RuneAppState, RuneAppViewModel) {
        let state = RuneAppState()
        return (state, RuneAppViewModel(state: state, bookmarkManager: .inMemory()))
    }

    private func events(count: Int) -> [EventSummary] {
        (0..<count).map { index in
            EventSummary(
                type: index % 9 == 0 ? "Warning" : "Normal",
                reason: String(format: "Reason%03d", index % 1_000),
                objectName: "sample-pod-\(index % 700)",
                message: "Synthetic event \(index)",
                lastTimestamp: String(
                    format: "2026-01-%02dT%02d:%02d:%02dZ",
                    1 + index % 28,
                    index % 24,
                    index % 60,
                    (index / 7) % 60
                ),
                involvedKind: "Pod",
                involvedNamespace: "default"
            )
        }
    }

    private func sameList<Element>(_ lhs: [Element], _ rhs: [Element]) -> Bool {
        guard lhs.count == rhs.count, !lhs.isEmpty else { return lhs.isEmpty && rhs.isEmpty }
        return lhs.withUnsafeBufferPointer { left in
            rhs.withUnsafeBufferPointer { right in left.baseAddress == right.baseAddress }
        }
    }
}
