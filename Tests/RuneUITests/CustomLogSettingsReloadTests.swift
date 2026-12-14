import Foundation
import RuneCore
import RuneFakeK8sSupport
import RuneSecurity
import RuneStore
@testable import RuneUI
import XCTest

@MainActor
final class CustomLogSettingsReloadTests: XCTestCase {
    func testChangingActiveCustomLinePresetReloadsLogsWithNewTailCount() async throws {
        let defaults = UserDefaults.standard
        let keys = [
            RuneSettingsKeys.logsCustomPresetOneMode,
            RuneSettingsKeys.logsCustomPresetOneLines,
            RuneSettingsKeys.logsCustomPresetOneTimeValue,
            RuneSettingsKeys.logsCustomPresetOneTimeUnit
        ]
        let savedValues = keys.map { (key: $0, value: defaults.persistedTestValue(forKey: $0)) }
        defer {
            for savedValue in savedValues {
                if let value = savedValue.value {
                    defaults.set(value, forKey: savedValue.key)
                } else {
                    defaults.removeObject(forKey: savedValue.key)
                }
            }
        }

        defaults.set(RuneCustomLogPresetMode.lines.rawValue, forKey: RuneSettingsKeys.logsCustomPresetOneMode)
        defaults.set("17", forKey: RuneSettingsKeys.logsCustomPresetOneLines)
        defaults.set("1", forKey: RuneSettingsKeys.logsCustomPresetOneTimeValue)
        defaults.set(
            RuneCustomLogPresetTimeUnit.minutes.rawValue,
            forKey: RuneSettingsKeys.logsCustomPresetOneTimeUnit
        )

        let server = try await RuneFakeK8sRESTServer.start()
        defer { server.stop() }
        let kubeconfig = try writeKubeconfig(server.kubeconfigYAML())
        defer { try? FileManager.default.removeItem(at: kubeconfig) }
        let contextDefaultsSuite = TestDefaultsSuite.name("CustomLogSettingsReloadTests.\(UUID().uuidString)")
        let contextDefaults = try XCTUnwrap(
            UserDefaults(suiteName: contextDefaultsSuite)
        )
        defer { contextDefaults.removeTestSuite(named: contextDefaultsSuite) }

        do {
            let state = RuneAppState()
            let context = KubeContext(name: RuneFakeK8sFixture.defaultContextName)
            let pod = PodSummary(
                name: "orbit-lens-6f58d7d89b-hx9q2",
                namespace: "alpha-zone",
                status: "Running",
                containerNamesLine: "lens"
            )
            state.setSources([KubeConfigSource(url: kubeconfig)])
            state.selectedContext = context
            state.selectedNamespace = "alpha-zone"
            state.selectedWorkloadKind = .pod
            state.setPods([pod])
            state.setSelectedPod(pod)

            let viewModel = RuneAppViewModel(
                state: state,
                bookmarkManager: BookmarkManager.inMemory(),
                contextPreferences: UserDefaultsContextPreferencesStore(defaults: contextDefaults),
                savedWorkspaceStore: EmptyCustomLogSavedWorkspaceStore(),
                overviewSnapshotPersistence: NoopOverviewSnapshotCacheStore(),
                namespaceListPersistence: NoopNamespaceListPersistenceStore()
            )
            viewModel.selectedLogContainer = "lens"
            viewModel.selectedLogPreset = .customOne

            try await waitUntil {
                server.requestLines().contains {
                    $0.contains("/pods/\(pod.name)/log?")
                        && $0.contains("tailLines=17")
                }
            }

            server.resetRequestLines()
            defaults.set("23", forKey: RuneSettingsKeys.logsCustomPresetOneLines)
            NotificationCenter.default.post(
                name: UserDefaults.didChangeNotification,
                object: defaults
            )

            try await waitUntil {
                server.requestLines().contains {
                    $0.contains("/pods/\(pod.name)/log?")
                        && $0.contains("tailLines=23")
                }
            }
        }

    }

    func testTurningOnTimestampsReloadsTheSelectedPodsLogsWithThem() async throws {
        let defaults = UserDefaults.standard
        let key = RuneSettingsKeys.logsShowTimestamps
        let savedValue = defaults.persistedTestValue(forKey: key)
        defer {
            if let savedValue {
                defaults.set(savedValue, forKey: key)
            } else {
                defaults.removeObject(forKey: key)
            }
        }
        defaults.set(false, forKey: key)

        let server = try await RuneFakeK8sRESTServer.start()
        defer { server.stop() }
        let kubeconfig = try writeKubeconfig(server.kubeconfigYAML())
        defer { try? FileManager.default.removeItem(at: kubeconfig) }
        let contextDefaultsSuite = TestDefaultsSuite.name("CustomLogSettingsReloadTests.\(UUID().uuidString)")
        let contextDefaults = try XCTUnwrap(UserDefaults(suiteName: contextDefaultsSuite))
        defer { contextDefaults.removeTestSuite(named: contextDefaultsSuite) }

        let state = RuneAppState()
        let pod = PodSummary(
            name: "orbit-lens-6f58d7d89b-hx9q2",
            namespace: "alpha-zone",
            status: "Running",
            containerNamesLine: "lens"
        )
        state.setSources([KubeConfigSource(url: kubeconfig)])
        state.selectedContext = KubeContext(name: RuneFakeK8sFixture.defaultContextName)
        state.selectedNamespace = "alpha-zone"
        state.selectedWorkloadKind = .pod
        state.setPods([pod])
        state.setSelectedPod(pod)

        let viewModel = RuneAppViewModel(
            state: state,
            bookmarkManager: BookmarkManager.inMemory(),
            contextPreferences: UserDefaultsContextPreferencesStore(defaults: contextDefaults),
            savedWorkspaceStore: EmptyCustomLogSavedWorkspaceStore(),
            overviewSnapshotPersistence: NoopOverviewSnapshotCacheStore(),
            namespaceListPersistence: NoopNamespaceListPersistenceStore()
        )
        viewModel.selectedLogContainer = "lens"

        // Reads always ask for the kubelet's times, which a followed log goes
        // on from, and leave them out of the text unless they are shown.
        let kubeletTime = "2026-04-26T10:00:00.000000123Z"
        try await waitUntil {
            state.podLogs.contains("synthetic REST fake log")
        }
        XCTAssertFalse(state.podLogs.contains(kubeletTime))

        server.resetRequestLines()
        defaults.set(true, forKey: key)
        NotificationCenter.default.post(name: UserDefaults.didChangeNotification, object: defaults)

        try await waitUntil {
            server.requestLines().contains { $0.contains("/pods/\(pod.name)/log?") }
                && state.podLogs.contains(kubeletTime)
        }
        withExtendedLifetime(viewModel) {}
    }

    /// Selecting a deployment or a service loads its logs with the details;
    /// those must ask for the kubelet's time and keep it when it is shown.
    func testSelectingADeploymentOrServiceShowsTimestampsWhenTheSettingIsOn() async throws {
        let defaults = UserDefaults.standard
        let key = RuneSettingsKeys.logsShowTimestamps
        let savedValue = defaults.persistedTestValue(forKey: key)
        defer {
            if let savedValue {
                defaults.set(savedValue, forKey: key)
            } else {
                defaults.removeObject(forKey: key)
            }
        }
        defaults.set(true, forKey: key)

        let server = try await RuneFakeK8sRESTServer.start()
        defer { server.stop() }
        let kubeconfig = try writeKubeconfig(server.kubeconfigYAML())
        defer { try? FileManager.default.removeItem(at: kubeconfig) }
        let contextDefaultsSuite = TestDefaultsSuite.name("CustomLogSettingsReloadTests.\(UUID().uuidString)")
        let contextDefaults = try XCTUnwrap(UserDefaults(suiteName: contextDefaultsSuite))
        defer { contextDefaults.removeTestSuite(named: contextDefaultsSuite) }

        let state = RuneAppState()
        state.setSources([KubeConfigSource(url: kubeconfig)])
        state.selectedContext = KubeContext(name: RuneFakeK8sFixture.defaultContextName)
        state.selectedNamespace = "alpha-zone"
        let viewModel = RuneAppViewModel(
            state: state,
            bookmarkManager: BookmarkManager.inMemory(),
            contextPreferences: UserDefaultsContextPreferencesStore(defaults: contextDefaults),
            savedWorkspaceStore: EmptyCustomLogSavedWorkspaceStore(),
            overviewSnapshotPersistence: NoopOverviewSnapshotCacheStore(),
            namespaceListPersistence: NoopNamespaceListPersistenceStore()
        )

        viewModel.setSection(.workloads)
        viewModel.setWorkloadKind(.deployment)
        viewModel.selectDeployment(DeploymentSummary(
            name: "ember-gate",
            namespace: "alpha-zone",
            readyReplicas: 1,
            desiredReplicas: 2,
            selector: ["app": "ember-gate"]
        ))
        try await waitUntil {
            state.unifiedServiceLogs.contains("[ember-gate") && state.unifiedServiceLogs.contains(".000000123Z")
        }
        XCTAssertTrue(
            server.requestLines().filter { $0.contains("/log?") }.allSatisfy { $0.contains("timestamps=true") },
            "\(server.requestLines())"
        )

        server.resetRequestLines()
        viewModel.setSection(.networking)
        viewModel.setWorkloadKind(.service)
        viewModel.selectService(ServiceSummary(
            name: "orbit-lens",
            namespace: "alpha-zone",
            type: "ClusterIP",
            clusterIP: "10.96.0.20",
            selector: ["app": "orbit-lens"]
        ))
        try await waitUntil {
            state.unifiedServiceLogs.contains("[orbit-lens") && state.unifiedServiceLogs.contains(".000000123Z")
        }
        XCTAssertTrue(
            server.requestLines().filter { $0.contains("/log?") }.allSatisfy { $0.contains("timestamps=true") },
            "\(server.requestLines())"
        )
        withExtendedLifetime(viewModel) {}
    }

    private func writeKubeconfig(_ contents: String) throws -> URL {
        let url = FileManager.default.temporaryDirectory
            .appendingPathComponent("custom-log-settings-\(UUID().uuidString).yaml")
        try contents.write(to: url, atomically: true, encoding: .utf8)
        return url
    }

    private func waitUntil(
        timeoutNanoseconds: UInt64 = 4_000_000_000,
        condition: @escaping @MainActor () -> Bool
    ) async throws {
        let start = ContinuousClock.now
        while !condition() {
            if start.duration(to: .now) > .nanoseconds(Int64(timeoutNanoseconds)) {
                XCTFail("Timed out waiting for the active custom log preset to reload.")
                return
            }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
    }
}

private struct EmptyCustomLogSavedWorkspaceStore: SavedWorkspaceStoring {
    func loadSavedWorkspaces() -> [SavedWorkspaceSnapshot] { [] }
    func saveSavedWorkspaces(_ workspaces: [SavedWorkspaceSnapshot]) {}
}
