import Foundation
import RuneCore
import RuneSecurity
import RuneStore
@testable import RuneUI
import XCTest

/// Removing a context removes what Rune stored for it: the keys or tokens
/// in the Keychain would otherwise stay behind with no way to reach them,
/// and a context imported again under the same name would use them unasked.
@MainActor
final class ContextRemovalCredentialCleanupTests: XCTestCase {
    func testRemovingAContextDeletesTheCredentialsStoredForIt() async throws {
        let harness = try makeHarness(kubeconfig: """
        apiVersion: v1
        kind: Config
        current-context: context-removed
        clusters:
        - name: cluster-removed
          cluster:
            server: https://removed.example.invalid
        - name: cluster-kept
          cluster:
            server: https://kept.example.invalid
        contexts:
        - name: context-removed
          context:
            cluster: cluster-removed
            user: user-removed
        - name: context-kept
          context:
            cluster: cluster-kept
            user: user-kept
        users:
        - name: user-removed
          user:
            exec:
              apiVersion: client.authentication.k8s.io/v1beta1
              command: aws
              args: ["eks", "get-token", "--cluster-name", "cluster-removed", "--region", "eu-north-1"]
        - name: user-kept
          user:
            exec:
              apiVersion: client.authentication.k8s.io/v1beta1
              command: aws
              args: ["eks", "get-token", "--cluster-name", "cluster-kept", "--region", "eu-north-1"]
        """, contexts: ["context-removed", "context-kept"])
        defer { harness.tearDown() }
        let analysis = try KubeConfigNativeAuthAnalyzer().analyze(sources: harness.sources)
        let removedBinding = try XCTUnwrap(analysis.contexts.first { $0.contextName == "context-removed" }?.bindingID)
        let keptBinding = try XCTUnwrap(analysis.contexts.first { $0.contextName == "context-kept" }?.bindingID)
        XCTAssertNotEqual(removedBinding, keptBinding)

        try await harness.remove("context-removed")

        let removed = await harness.configurator.removedBindingIDs
        XCTAssertEqual(removed, [removedBinding])
    }

    func testAContextWithoutABindingRemovesNoCredentials() async throws {
        let harness = try makeHarness(kubeconfig: """
        apiVersion: v1
        kind: Config
        current-context: context-removed
        clusters:
        - name: cluster-removed
          cluster:
            server: https://removed.example.invalid
        contexts:
        - name: context-removed
          context:
            cluster: cluster-removed
            user: user-removed
        users:
        - name: user-removed
          user:
            token: synthetic-token
        """, contexts: ["context-removed"])
        defer { harness.tearDown() }

        try await harness.remove("context-removed")

        let removed = await harness.configurator.removedBindingIDs
        XCTAssertEqual(removed, [])
    }

    private struct Harness {
        let directory: URL
        let sources: [KubeConfigSource]
        let state: RuneAppState
        let viewModel: RuneAppViewModel
        let configurator: RemovalRecordingConfigurator

        @MainActor
        func remove(_ contextName: String) async throws {
            let context = try XCTUnwrap(state.contexts.first { $0.name == contextName })
            viewModel.requestKubeConfigContextRemoval(context)
            XCTAssertEqual(viewModel.pendingKubeConfigContextRemoval?.contextName, contextName)
            viewModel.confirmKubeConfigContextRemoval()
            let deadline = ContinuousClock.now + .seconds(4)
            while viewModel.pendingKubeConfigContextRemoval != nil || viewModel.isRemovingKubeConfigContext {
                guard ContinuousClock.now < deadline else {
                    XCTFail("Timed out waiting for the context removal.")
                    return
                }
                try await Task.sleep(nanoseconds: 20_000_000)
            }
        }

        func tearDown() {
            try? FileManager.default.removeItem(at: directory)
        }
    }

    private func makeHarness(kubeconfig: String, contexts: [String]) throws -> Harness {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("ContextRemovalCredentialCleanupTests.\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let file = directory.appendingPathComponent("config.yaml")
        try kubeconfig.write(to: file, atomically: true, encoding: .utf8)
        let sources = [KubeConfigSource(url: file)]

        let state = RuneAppState()
        state.setSources(sources)
        state.setContexts(contexts.map { KubeContext(name: $0) })
        let configurator = RemovalRecordingConfigurator()
        let viewModel = RuneAppViewModel(
            state: state,
            bookmarkManager: BookmarkManager(store: InMemoryBookmarkStore()),
            kubeConfigDiscoverer: NoDiscoveredKubeConfigs(),
            kubeConfigContextRemover: KubeConfigContextRemover(
                backupRootDirectory: directory.appendingPathComponent("backups", isDirectory: true)
            ),
            nativeAuthConfigurator: configurator,
            kubeContextList: { _ in [] },
            overviewSnapshotPersistence: NoopOverviewSnapshotCacheStore(),
            namespaceListPersistence: NoopNamespaceListPersistenceStore()
        )
        return Harness(directory: directory, sources: sources, state: state, viewModel: viewModel, configurator: configurator)
    }
}

private struct NoDiscoveredKubeConfigs: KubeConfigDiscovering {
    func discoverCandidateFiles() -> [URL] { [] }
}

private actor RemovalRecordingConfigurator: KubernetesNativeAuthConfiguring {
    private(set) var removedBindingIDs: [String] = []

    func status(for request: KubernetesNativeCredentialRequest) async throws -> KubernetesNativeAuthProfileStatus {
        throw RuneError.invalidInput(message: "not used in this test")
    }

    func bindAWSCredentials(
        to request: KubernetesNativeCredentialRequest,
        credentials: AWSEKSCredentials,
        displayName: String
    ) async throws {}

    func bindAKSServicePrincipal(
        to request: KubernetesNativeCredentialRequest,
        clientSecret: String,
        displayName: String
    ) async throws {}

    func bindGCPServiceAccount(
        to request: KubernetesNativeCredentialRequest,
        serviceAccountJSON: Data,
        displayName: String
    ) async throws {}

    func removeProfile(for bindingID: String) async throws {
        removedBindingIDs.append(bindingID)
    }
}
