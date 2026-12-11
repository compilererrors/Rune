import Foundation
import RuneCore
import RuneFakeK8sSupport
import RuneSecurity
import RuneStore
@testable import RuneUI
import XCTest

/// Following a log reads it again every few seconds. A read that fails must
/// not end the following, and the lines already read stay.
@MainActor
final class LogFollowAfterFailedReadTests: XCTestCase {
    private let podName = "orbit-lens-6f58d7d89b-hx9q2"

    func testFollowingGoesOnAfterRefusedReadsAndTheErrorClearsWhenAReadWorksAgain() async throws {
        var fixture = RuneFakeK8sFixture()
        fixture.podLogReadsThatFail = [podName: [2, 3]]
        let server = try await RuneFakeK8sRESTServer.start(fixture: fixture)
        defer { server.stop() }
        let kubeconfig = FileManager.default.temporaryDirectory
            .appendingPathComponent("log-follow-\(UUID().uuidString).yaml")
        try server.kubeconfigYAML().write(to: kubeconfig, atomically: true, encoding: .utf8)
        defer { try? FileManager.default.removeItem(at: kubeconfig) }
        let suiteName = TestDefaultsSuite.name("LogFollowAfterFailedReadTests.\(UUID().uuidString)")
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suiteName))
        defer { defaults.removeTestSuite(named: suiteName) }

        let state = RuneAppState()
        let pod = PodSummary(name: podName, namespace: "alpha-zone", status: "Running", containerNamesLine: "lens")
        state.setSources([KubeConfigSource(url: kubeconfig)])
        state.selectedContext = KubeContext(name: RuneFakeK8sFixture.defaultContextName)
        state.selectedNamespace = "alpha-zone"
        state.selectedWorkloadKind = .pod
        state.setPods([pod])
        state.setSelectedPod(pod)
        let viewModel = RuneAppViewModel(
            state: state,
            bookmarkManager: BookmarkManager.inMemory(),
            contextPreferences: UserDefaultsContextPreferencesStore(defaults: defaults),
            savedWorkspaceStore: NoSavedWorkspaces(),
            overviewSnapshotPersistence: NoopOverviewSnapshotCacheStore(),
            namespaceListPersistence: NoopNamespaceListPersistenceStore()
        )
        viewModel.tailLogsReloadNanoseconds = 60_000_000
        viewModel.selectedLogContainer = "lens"

        viewModel.isLogTailModeEnabled = true

        try await waitUntil("the first read") { state.podLogs.contains("synthetic REST fake log") }
        try await waitUntil("the refused read") { state.lastLogFetchError != nil }
        XCTAssertTrue(
            state.lastLogFetchError?.contains("pods/log is forbidden for \(podName)") == true,
            "The server's own message is what is shown: \(state.lastLogFetchError ?? "nil")"
        )
        XCTAssertTrue(state.podLogs.contains("synthetic REST fake log"), "The lines already read stay.")

        try await waitUntil("a read that works again") {
            self.logReads(server) >= 4 && state.lastLogFetchError == nil
        }
        XCTAssertTrue(viewModel.isLogTailModeEnabled)
        XCTAssertTrue(state.podLogs.contains("synthetic REST fake log"))

        viewModel.isLogTailModeEnabled = false
    }

    private func logReads(_ server: RuneFakeK8sRESTServer) -> Int {
        server.requestLines().filter { $0.contains("/pods/\(podName)/log") }.count
    }

    private func waitUntil(
        _ what: String,
        timeoutSeconds: Double = 8,
        condition: @escaping @MainActor () -> Bool
    ) async throws {
        let start = ContinuousClock.now
        while !condition() {
            if start.duration(to: .now) > .seconds(timeoutSeconds) {
                XCTFail("Timed out waiting for \(what).")
                throw TimedOut()
            }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
    }
}

private struct TimedOut: Error {}

private struct NoSavedWorkspaces: SavedWorkspaceStoring {
    func loadSavedWorkspaces() -> [SavedWorkspaceSnapshot] { [] }
    func saveSavedWorkspaces(_ workspaces: [SavedWorkspaceSnapshot]) {}
}
