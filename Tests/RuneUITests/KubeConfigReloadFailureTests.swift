import Foundation
import RuneCore
import RuneFakeK8sSupport
import RuneSecurity
import RuneStore
@testable import RuneUI
import XCTest

/// The kubeconfig files are checked every two seconds. A file that cannot be
/// loaded is tried once, not again on every check until it changes.
@MainActor
final class KubeConfigReloadFailureTests: XCTestCase {
    func testAFileThatCannotBeLoadedIsNotTriedAgainUntilItChanges() async throws {
        let server = try await RuneFakeK8sRESTServer.start()
        defer { server.stop() }
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("KubeConfigReloadFailureTests.\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        let kubeconfig = directory.appendingPathComponent("config.yaml")
        try server.kubeconfigYAML().write(to: kubeconfig, atomically: true, encoding: .utf8)
        let suiteName = TestDefaultsSuite.name("KubeConfigReloadFailureTests.\(UUID().uuidString)")
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suiteName))
        defer { defaults.removeTestSuite(named: suiteName) }

        let state = RuneAppState()
        let viewModel = RuneAppViewModel(
            state: state,
            bookmarkManager: BookmarkManager.inMemory(),
            kubeConfigDiscoverer: OneFile(url: kubeconfig),
            contextPreferences: UserDefaultsContextPreferencesStore(defaults: defaults),
            savedWorkspaceStore: NoWorkspaces(),
            overviewSnapshotPersistence: NoopOverviewSnapshotCacheStore(),
            namespaceListPersistence: NoopNamespaceListPersistenceStore()
        )
        _ = try await viewModel.syncKubeConfigSourcesFromDiscovery(reason: "synthetic-first")
        XCTAssertEqual(state.selectedContext?.name, RuneFakeK8sFixture.defaultContextName)

        try write("this: is: not a kubeconfig\n  - at all", to: kubeconfig, secondsAhead: 2)
        var failures = 0
        for _ in 0..<3 {
            do {
                _ = try await viewModel.syncKubeConfigSourcesFromDiscovery(reason: "watch", retryingFailedReload: false)
            } catch {
                failures += 1
            }
        }
        XCTAssertEqual(failures, 1, "The same unreadable file is tried once.")

        do {
            _ = try await viewModel.syncKubeConfigSourcesFromDiscovery(reason: "manual")
            XCTFail("A reload the user asks for is tried again.")
        } catch {}

        try write(server.kubeconfigYAML(), to: kubeconfig, secondsAhead: 4)
        let reloaded = try await viewModel.syncKubeConfigSourcesFromDiscovery(reason: "watch", retryingFailedReload: false)
        XCTAssertTrue(reloaded)
        XCTAssertEqual(state.contexts.map(\.name), [RuneFakeK8sFixture.defaultContextName])
        XCTAssertFalse(viewModel.isKubeConfigScopeReloadPending)
    }

    private func write(_ contents: String, to url: URL, secondsAhead: TimeInterval) throws {
        try contents.write(to: url, atomically: true, encoding: .utf8)
        try FileManager.default.setAttributes(
            [.modificationDate: Date(timeIntervalSinceNow: secondsAhead)],
            ofItemAtPath: url.path
        )
    }
}

private struct OneFile: KubeConfigDiscovering {
    let url: URL
    func discoverCandidateFiles() -> [URL] { [url] }
}

private struct NoWorkspaces: SavedWorkspaceStoring {
    func loadSavedWorkspaces() -> [SavedWorkspaceSnapshot] { [] }
    func saveSavedWorkspaces(_ workspaces: [SavedWorkspaceSnapshot]) {}
}
