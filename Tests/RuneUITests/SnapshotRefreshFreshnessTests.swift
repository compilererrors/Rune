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

    // The hook that ends the overview cooldown exists only in debug builds.
    #if DEBUG
    func testRefreshingTheOverviewAsksForPodStatusesAndEventsAgain() async throws {
        let harness = try await makeHarness(section: .overview)
        defer { harness.tearDown() }

        harness.viewModel.refreshCurrentView(debounced: false)
        try await waitUntil("the first overview load") {
            !harness.state.isLoading && !harness.state.pods.isEmpty
        }

        // Past the short window in which a second refresh reuses the first.
        harness.viewModel.expireOverviewWarmthForTesting()
        harness.server.resetRequestLines()
        harness.viewModel.refreshCurrentView(debounced: false)
        try await waitUntil("pods and events to be requested again") {
            harness.requested("/namespaces/alpha-zone/pods") && harness.requested("/namespaces/alpha-zone/events")
        }
    }
    #endif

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
