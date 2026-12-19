import AppKit
import RuneCore
import RuneKube
import SwiftUI
import XCTest
@testable import RuneUI

@MainActor
final class InspectorOverviewKPITests: XCTestCase {
    // Keep construction and correctness checks outside the timed interval.
    private func sample<T>(
        _ name: String, release: Double, debug: Double,
        run: () throws -> T, check: (T) -> Void
    ) rethrows {
        var samples = [Double]()
        for _ in 0..<9 {
            try autoreleasepool {
                let start = ContinuousClock.now
                let result = try run()
                samples.append(RuneBenchmarkRecord.seconds(start.duration(to: .now)))
                check(result)
            }
        }
        RuneBenchmarkRecord.emit(name, samplesSeconds: samples)
        #if DEBUG
        let budget = debug
        #else
        let budget = release
        #endif
        XCTAssertLessThan(samples.sorted()[samples.count / 2], budget, name)
    }

    func testFreshHealthHistoryAndRestartRankingKPI() {
        let state = RuneAppState()
        let model = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        let pods = (0..<5_000).map { index in
            PodSummary(name: "worker-\(index)", namespace: "sample", status: "Running",
                       uid: "current-\(index)", readyCondition: true,
                       totalRestarts: index % 4, containersReady: "2/2")
        }
        let events = (0..<2_000).map { index in
            EventSummary(type: index.isMultiple(of: 5) ? "Warning" : "Normal", reason: "Unhealthy",
                         objectName: "worker-\(index)", message: "Synthetic probe",
                         lastTimestamp: "2026-01-01T10:00:00.123Z", involvedKind: "Pod",
                         involvedNamespace: "sample", involvedUID: "current-\(index)")
        }
        var revision = 0
        sample("overview-fresh-health-restarts-5000", release: 0.016, debug: 0.10) {
            revision += 1
            var fresh = pods
            fresh[0] = PodSummary(name: "worker-0", namespace: "sample", status: "Running",
                                  uid: "current-0", readyCondition: revision.isMultiple(of: 2),
                                  totalRestarts: 10 + revision, containersReady: "1/1")
            state.setOverviewSnapshot(pods: fresh, deploymentsCount: 0, servicesCount: 0,
                                      ingressesCount: 0, configMapsCount: 0, cronJobsCount: 0,
                                      nodesCount: 0, events: events)
            return (model.overviewUnhealthyItems, model.overviewIncidentTimelineItems, model.restartedOverviewPods)
        } check: { result in
            XCTAssertEqual(result.0.count, revision.isMultiple(of: 2) ? 0 : 1)
            XCTAssertEqual(result.1.count, 8)
            XCTAssertTrue(result.1.allSatisfy { $0.severity == .info })
            XCTAssertEqual(result.2.first?.totalRestarts, 10 + revision)
        }
        sample("overview-restarts-unchanged-5000", release: 0.0002, debug: 0.001) {
            model.restartedOverviewPods
        } check: { XCTAssertEqual($0.count, 3_751) }
    }

    func testPodAndEventDecodingKPI() throws {
        let parser = KubernetesOutputParser()
        let pods = (0..<1_000).map { i in
            """
            {"metadata":{"name":"worker-\(i)","uid":"id-\(i)"},"status":{"phase":"Running",
             "conditions":[{"type":"Ready","status":"True"}],"containerStatuses":[{"name":"app",
             "ready":true,"restartCount":4,"lastState":{"terminated":{"reason":"Error","exitCode":1}}}]}}
            """
        }.joined(separator: ",")
        let events = (0..<1_000).map { i in
            """
            {"metadata":{"name":"event-\(i)","uid":"event-\(i)"},"involvedObject":{"kind":"Pod","name":"worker-\(i)","uid":"id-\(i)"},
             "type":"Warning","reason":"Unhealthy","series":{"lastObservedTime":"2026-01-01T10:00:00Z"}}
            """
        }.joined(separator: ",")
        let podList = "{\"items\":[\(pods)]}"
        let eventList = "{\"items\":[\(events)]}"
        try sample("pod-status-restarts-1000", release: 0.08, debug: 0.30) {
            try parser.parsePodsListJSON(namespace: "sample", from: podList)
        } check: { rows in
            XCTAssertEqual(rows.count, 1_000)
            XCTAssertEqual(rows.last?.uid, "id-999")
            XCTAssertEqual(rows.last?.readyCondition, true)
            XCTAssertEqual(rows.last?.containerRestarts?.first?.reason, "Error")
        }
        try sample("event-object-identity-1000", release: 0.06, debug: 0.20) {
            try parser.parseEvents(from: eventList)
        } check: { rows in
            XCTAssertEqual(rows.count, 1_000)
            XCTAssertEqual(rows.last?.involvedUID, "id-999")
            XCTAssertEqual(rows.last?.lastTimestamp, "2026-01-01T10:00:00Z")
        }
    }

    func testManagedFieldsAndVisibleDiagnosticsKPI() {
        let hidden = String(repeating: "      field: 🚀\r\n", count: 4_000)
        let visible = String(repeating: "  sample: value\r\n", count: 4_000)
        let yaml = "metadata:\r\n  managedFields:\r\n" + hidden + "data:\r\n" + visible + "end: true"
        let describe = "Managed Fields:\r\n" + hidden + "Data:\r\n" + visible
        sample("yaml-filter-managed-8000", release: 0.025, debug: 0.10) {
            KubernetesManagedFieldsDisplayFilter.removingManagedFields(from: yaml)
        } check: { XCTAssertEqual($0.text, "metadata:\r\ndata:\r\n" + visible + "end: true") }
        sample("describe-filter-managed-8000", release: 0.025, debug: 0.10) {
            DescribeManagedFieldsDisplayFilter.removingManagedFields(from: describe)
        } check: { XCTAssertEqual($0.text, "Data:\r\n" + visible) }
        let filtered = KubernetesManagedFieldsDisplayFilter.removingManagedFields(from: yaml)
        let issue = YAMLValidationIssue(source: .syntax, severity: .error, message: "Synthetic",
                                        line: 8_004, column: 1,
                                        range: YAMLValidationRange(location: yaml.utf16.count - 9, length: 3))
        sample("yaml-filter-diagnostics-8000", release: 0.001, debug: 0.004) {
            filtered.mapIssues([issue])
        } check: { issues in
            XCTAssertEqual(issues.first?.line, 4_003)
            XCTAssertEqual(issues.first?.range?.location, filtered.text.utf16.count - 9)
        }
    }

    func testHighlightWithHiddenCharacterToggleKPI() {
        let palette = ManifestPalette.resolved(RuneAppearanceTheme.native.resolvedTheme)
        let lines = (0..<60).map { "  field-\($0):\tvalue 🚀" }
        for (name, style) in [("yaml", AppKitManifestTextView.ContentStyle.yaml), ("describe", .describe)] {
            let styles = ManifestLineStyles()
            var markers = false
            sample("\(name)-toggle-markers-60", release: 0.016, debug: 0.06) {
                markers.toggle()
                return lines.map { styles.render($0, style: style, palette: palette, markers: markers) }
            } check: { rendered in
                XCTAssertEqual(rendered.map { String($0.characters) }, lines)
                XCTAssertTrue(rendered.allSatisfy { $0.runs.count > 1 })
                XCTAssertEqual(rendered[0].runs.contains { $0.underlineStyle != nil }, markers)
            }
        }
    }
}
