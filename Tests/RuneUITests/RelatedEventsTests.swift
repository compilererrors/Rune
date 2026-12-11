import Foundation
@testable import RuneCore
@testable import RuneUI
import XCTest

/// The inspector's related events: the ones about the selected object, each
/// once, also when the list and the overview both carry it.
@MainActor
final class RelatedEventsTests: XCTestCase {
    func testEventsAreMatchedByNameKindAndNamespaceAndListedOnce() {
        let state = RuneAppState()
        let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        let first = event("BackOff", object: "sample-api", kind: "Pod", namespace: "team-a")
        let second = event("Pulled", object: "sample-api", kind: "Pod", namespace: "team-a")
        let otherNamespace = event("Killing", object: "sample-api", kind: "Pod", namespace: "team-b")
        let otherKind = event("ScalingReplicaSet", object: "sample-api", kind: "Deployment", namespace: "team-a")
        let otherObject = event("Scheduled", object: "sample-worker", kind: "Pod", namespace: "team-a")
        let untyped = event("Unknown", object: "sample-api", kind: nil, namespace: nil)
        state.setEvents([first, otherNamespace, otherKind, second, otherObject, untyped])
        state.setOverviewSnapshot(
            pods: [],
            deploymentsCount: 0,
            servicesCount: 0,
            ingressesCount: 0,
            configMapsCount: 0,
            cronJobsCount: 0,
            nodesCount: 0,
            clusterCPUPercent: nil,
            clusterMemoryPercent: nil,
            events: [second, first, event("Created", object: "sample-api", kind: "Pod", namespace: "team-a")]
        )

        let related = viewModel.relatedEvents(kind: .pod, name: "sample-api", namespace: "team-a")

        XCTAssertEqual(related.map(\.reason), ["BackOff", "Pulled", "Unknown", "Created"])
    }

    func testAskingForRelatedEventsOfALongListStaysCheap() {
        let state = RuneAppState()
        let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        let events = (0..<20_000).map { index in
            event("Reason\(index % 50)", object: "sample-pod-\(index % 700)", kind: "Pod", namespace: "default", message: "Synthetic event \(index)")
        }
        state.setEvents(events)
        let clock = ContinuousClock()
        var samples: [Double] = []

        for _ in 0..<15 {
            let start = clock.now
            let related = viewModel.relatedEvents(kind: .pod, name: "sample-pod-42", namespace: "default")
            samples.append(RuneBenchmarkRecord.seconds(clock.now - start))
            XCTAssertFalse(related.isEmpty)
        }
        samples.sort()
        RuneBenchmarkRecord.emit("related-events-20000", samplesSeconds: samples)

        #if DEBUG
        let maximumSeconds = 0.02
        #else
        let maximumSeconds = 0.003
        #endif
        XCTAssertLessThan(
            samples[samples.count / 2],
            maximumSeconds,
            "KPI: the related events of one object among 20,000 should take under \(maximumSeconds * 1_000) ms (median of 15)."
        )
    }

    private func event(
        _ reason: String,
        object: String,
        kind: String?,
        namespace: String?,
        message: String = "Synthetic event"
    ) -> EventSummary {
        EventSummary(
            type: "Normal",
            reason: reason,
            objectName: object,
            message: message,
            lastTimestamp: "2026-01-01T10:00:00Z",
            involvedKind: kind,
            involvedNamespace: namespace
        )
    }
}
