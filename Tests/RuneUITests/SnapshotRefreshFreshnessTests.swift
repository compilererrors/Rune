import Foundation
import RuneCore
import RuneFakeK8sSupport
import RuneSecurity
import RuneStore
@testable import RuneUI
import XCTest

/// A refresh must ask the cluster again. Rows already in memory are for
/// showing something while the request runs, never a reason to skip it.
@MainActor
final class SnapshotRefreshFreshnessTests: XCTestCase {
    func testRefreshingEventsAsksTheServerEveryTime() async throws {
        let harness = try await makeHarness(section: .events)
        defer { harness.tearDown() }

        harness.viewModel.refreshCurrentView(debounced: false)
        try await waitUntil("the first events request") {
            harness.requested("/namespaces/alpha-zone/events")
        }
        try await waitUntil("the first refresh to finish") {
            !harness.state.isLoading && !harness.state.events.isEmpty
        }

        harness.server.resetRequestLines()
        harness.viewModel.refreshCurrentView(debounced: false)
        try await waitUntil("the second events request") {
            harness.requested("/namespaces/alpha-zone/events")
        }
    }

    func testRefreshingTheOverviewAsksForPodStatusesAndEventsAgain() async throws {
        let harness = try await makeHarness(section: .overview)
        defer { harness.tearDown() }

        harness.viewModel.refreshCurrentView(debounced: false)
        try await waitUntil("the first overview load") {
            !harness.state.isLoading && !harness.state.pods.isEmpty
        }

        // Refresh inside the cooldown used for heavyweight resource counts.
        harness.server.resetRequestLines()
        harness.viewModel.refreshCurrentView(debounced: false)
        try await waitUntil("pods and events to be requested again") {
            harness.requested("/namespaces/alpha-zone/pods") && harness.requested("/namespaces/alpha-zone/events")
                && !harness.state.isLoading
        }
        let reads = harness.server.requestLines().filter { !$0.contains("watch=") && !$0.contains("metrics.k8s.io") }
        for resource in ["pods", "events"] {
            XCTAssertEqual(reads.filter { $0.contains("/namespaces/alpha-zone/\(resource)") }.count, 1)
        }
    }

    func testEmptyListsWinOverOldNonemptyOverview() async throws {
        let harness = try await makeHarness(section: .overview)
        defer { harness.tearDown() }
        let model = harness.viewModel
        let state = harness.state
        let context = try XCTUnwrap(state.selectedContext)
        let namespace = state.selectedNamespace
        model.refreshCurrentView(debounced: false)
        try await waitUntil("initial snapshot") {
            !state.isLoading && !state.overviewPods.isEmpty && !state.overviewEvents.isEmpty
        }
        model.store.cacheSnapshot(
            context: context, namespace: namespace, pods: [], deployments: [], statefulSets: [],
            daemonSets: [], jobs: [], cronJobs: [], replicaSets: [], persistentVolumeClaims: [],
            horizontalPodAutoscalers: [], networkPolicies: [], services: [], endpoints: [], ingresses: [],
            configMaps: [], secrets: [], serviceAccounts: [], events: [], loadedPods: true, loadedEvents: true
        )
        model.applyCachedSnapshot(context: context, namespace: namespace)
        XCTAssertTrue(state.overviewPods.isEmpty)
        XCTAssertTrue(state.overviewEvents.isEmpty)
        XCTAssertTrue(model.overviewIncidentTimelineItems.isEmpty)
    }

    func testEventChecksAnOldListBeforeOpeningPodDetails() async throws {
        let harness = try await makeHarness(section: .events)
        defer { harness.tearDown() }
        let state = harness.state
        let retired = PodSummary(name: "gone", namespace: state.selectedNamespace, status: "Running", uid: "old")
        state.setPods([retired])
        let warning = EventSummary(
            type: "Warning", reason: "Unhealthy", objectName: retired.name, message: "Synthetic warning",
            involvedKind: "Pod", involvedNamespace: retired.namespace, involvedUID: retired.uid
        )
        harness.viewModel.openEventSource(warning)
        try await waitUntil("the live list to disprove an old cached pod") {
            state.selectedEvent?.id == warning.id && !state.isLoading
        }
        XCTAssertTrue(harness.requested("/pods"))
        XCTAssertFalse(harness.requested("/pods/gone"))
        XCTAssertEqual(state.selectedSection, .events)
    }

    func testRemovedPodDoesNotTriggerInspectorReadsOrRepeatedListing() async throws {
        let harness = try await makeHarness(section: .events)
        defer { harness.tearDown() }
        let event = EventSummary(
            type: "Warning", reason: "Unhealthy", objectName: "retired-sample", message: "Synthetic warning",
            involvedKind: "Pod", involvedNamespace: harness.state.selectedNamespace, involvedUID: "retired"
        )
        harness.viewModel.openEventSource(event)
        try await waitUntil("event details instead of an absent pod") {
            harness.state.selectedEvent?.id == event.id && !harness.state.isLoading
        }
        let requests = harness.server.requestLines()
        XCTAssertFalse(requests.contains { $0.contains("/pods/retired-sample") })
        XCTAssertEqual(requests.filter { $0.contains("/pods") && !$0.contains("watch=") && !$0.contains("metrics.k8s.io") }.count, 1)
    }

    private struct Harness {
        let server: RuneFakeK8sRESTServer
        let state: RuneAppState
        let viewModel: RuneAppViewModel
        let kubeconfig: URL
        let defaults: UserDefaults
        let defaultsSuite: String

        func requested(_ pathPart: String) -> Bool {
            server.requestLines().contains { $0.contains(pathPart) && !$0.contains("watch=") }
        }

        func tearDown() {
            server.stop()
            try? FileManager.default.removeItem(at: kubeconfig)
            defaults.removeTestSuite(named: defaultsSuite)
        }
    }

    private func makeHarness(section: RuneSection) async throws -> Harness {
        let server = try await RuneFakeK8sRESTServer.start()
        let kubeconfig = FileManager.default.temporaryDirectory
            .appendingPathComponent("snapshot-freshness-\(UUID().uuidString).yaml")
        try server.kubeconfigYAML().write(to: kubeconfig, atomically: true, encoding: .utf8)
        let suite = TestDefaultsSuite.name("SnapshotRefreshFreshnessTests.\(UUID().uuidString)")
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suite))

        let state = RuneAppState()
        state.setSources([KubeConfigSource(url: kubeconfig)])
        state.selectedContext = KubeContext(name: RuneFakeK8sFixture.defaultContextName)
        state.selectedNamespace = "alpha-zone"
        state.selectedSection = section

        let viewModel = RuneAppViewModel(
            state: state,
            bookmarkManager: BookmarkManager.inMemory(),
            contextPreferences: UserDefaultsContextPreferencesStore(defaults: defaults),
            savedWorkspaceStore: NoSavedWorkspaces(),
            overviewSnapshotPersistence: NoopOverviewSnapshotCacheStore(),
            namespaceListPersistence: NoopNamespaceListPersistenceStore()
        )
        return Harness(
            server: server,
            state: state,
            viewModel: viewModel,
            kubeconfig: kubeconfig,
            defaults: defaults,
            defaultsSuite: suite
        )
    }

    private func waitUntil(
        _ what: String,
        timeoutNanoseconds: UInt64 = 4_000_000_000,
        condition: @escaping @MainActor () -> Bool
    ) async throws {
        let start = ContinuousClock.now
        while !condition() {
            if start.duration(to: .now) > .nanoseconds(Int64(timeoutNanoseconds)) {
                XCTFail("Timed out waiting for \(what).")
                throw CancellationError()
            }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
    }
}

private struct NoSavedWorkspaces: SavedWorkspaceStoring {
    func loadSavedWorkspaces() -> [SavedWorkspaceSnapshot] { [] }
    func saveSavedWorkspaces(_ workspaces: [SavedWorkspaceSnapshot]) {}
}
