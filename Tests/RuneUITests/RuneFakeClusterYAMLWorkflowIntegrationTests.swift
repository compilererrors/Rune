import Foundation
import XCTest
@testable import RuneCore
@testable import RuneFakeK8sSupport
@testable import RuneKube
@testable import RuneStore
@testable import RuneUI

@MainActor
final class RuneFakeClusterYAMLWorkflowIntegrationTests: XCTestCase {
    func testNonDefaultNamespaceLongLineValidationUndoSearchAndApplyWorkflow() async throws {
        let previousDryRunSetting = UserDefaults.standard.object(
            forKey: RuneSettingsKeys.writeSafetyRequireApplyDryRun
        )
        UserDefaults.standard.runeWriteSafetyRequireApplyDryRun = true
        defer {
            restoreSetting(
                previousDryRunSetting,
                forKey: RuneSettingsKeys.writeSafetyRequireApplyDryRun
            )
        }

        let harness = try await makeHarness()
        defer { harness.cleanup() }

        try await selectBravoConfigMap(in: harness)

        let searchToken = "synthetic-long-line-target"
        let longValue = searchToken + "-" + String(repeating: "x", count: 4_096)
        let validDraft = """
        apiVersion: v1
        kind: ConfigMap
        metadata:
          name: bravo-spoke-settings
          namespace: bravo-zone
        data:
          LONG_VALUE: "\(longValue)"
        """
        harness.state.updateResourceYAMLDraft(validDraft)

        try await waitUntil(timeout: 4) {
            !harness.state.isValidatingResourceYAML
                && !harness.state.resourceYAMLValidationIssues.contains(where: { $0.severity == .error })
        }
        try await Task.sleep(nanoseconds: 450_000_000)
        XCTAssertFalse(
            harness.server.requestLines().contains(where: {
                isConfigMapDryRunRequest($0, namespace: "bravo-zone")
            }),
            "Editing a valid local draft must not contact Kubernetes."
        )

        let searchIndex = InspectorFindIndex(
            text: harness.state.resourceYAML,
            query: searchToken,
            matchCase: true
        )
        XCTAssertEqual(searchIndex.ranges.count, 1)
        XCTAssertEqual(searchIndex.matchLineNumber(selectedIndex: 0), 7)

        let dryRunCountBeforeInvalidEdit = harness.server.requestLines().filter {
            isConfigMapDryRunRequest($0, namespace: "bravo-zone")
        }.count
        let invalidDraft = validDraft.replacingOccurrences(
            of: "\ndata:\n",
            with: "\ndata:\n\tBROKEN: value\n"
        )
        harness.state.updateResourceYAMLDraft(invalidDraft)

        try await waitUntil {
            !harness.state.isValidatingResourceYAML
                && harness.state.resourceYAMLValidationIssues.contains(where: {
                    $0.severity == .error
                        && $0.message == "Tabs are not allowed in YAML indentation."
                })
        }

        harness.viewModel.requestApplySelectedResourceYAML()

        XCTAssertNil(harness.viewModel.pendingWriteAction)
        XCTAssertEqual(
            harness.state.lastError,
            "Invalid input: Fix YAML errors before applying."
        )
        XCTAssertEqual(
            harness.server.requestLines().filter {
                isConfigMapDryRunRequest($0, namespace: "bravo-zone")
            }.count,
            dryRunCountBeforeInvalidEdit,
            "A locally invalid draft must not reach server validation or apply."
        )

        harness.state.clearError()
        harness.viewModel.undoResourceYAMLEdit()

        try await waitUntil(timeout: 4) {
            harness.state.resourceYAML == validDraft
                && !harness.state.isValidatingResourceYAML
                && !harness.state.resourceYAMLValidationIssues.contains(where: { $0.severity == .error })
        }

        harness.viewModel.requestApplySelectedResourceYAML()

        try await waitUntil(timeout: 4) {
            harness.viewModel.pendingWriteDryRunStatus
                == "Passed. Kubernetes accepted the server-side dry-run."
        }

        guard case let .apply(kind, name, yaml, _)? = harness.viewModel.pendingWriteAction else {
            return XCTFail("Expected a pending ConfigMap apply after undo restored the valid draft.")
        }
        XCTAssertEqual(kind, .configMap)
        XCTAssertEqual(name, "bravo-spoke-settings")
        XCTAssertEqual(yaml, validDraft)
        XCTAssertTrue(
            harness.viewModel.pendingWriteActionKubectlCommand.contains(
                "--namespace bravo-zone apply --server-side"
            )
        )

        harness.viewModel.confirmPendingWriteAction()

        try await waitUntil(timeout: 4) {
            harness.state.writeAuditLog.contains(where: {
                $0.action == "Apply YAML"
                    && $0.namespace == "bravo-zone"
                    && $0.resource == "configmap/bravo-spoke-settings"
                    && $0.status == "Succeeded"
            })
        }

        let requestLines = harness.server.requestLines()
        XCTAssertTrue(requestLines.contains {
            isConfigMapDryRunRequest($0, namespace: "bravo-zone")
        })
        XCTAssertTrue(requestLines.contains {
            isConfigMapApplyRequest($0, namespace: "bravo-zone")
        })
        XCTAssertFalse(requestLines.contains {
            $0.hasPrefix("PATCH /api/v1/namespaces/alpha-zone/configmaps/bravo-spoke-settings")
        })
    }

    /// A ConfigMap holding a tab-indented Makefile, with a label that has no
    /// value, is valid YAML: the editor shows no error, Apply runs the
    /// server-side dry-run and the write goes through.
    func testTabsInABlockScalarAndAnEmptyLabelValueDoNotBlockApply() async throws {
        let previousDryRunSetting = UserDefaults.standard.object(
            forKey: RuneSettingsKeys.writeSafetyRequireApplyDryRun
        )
        UserDefaults.standard.runeWriteSafetyRequireApplyDryRun = true
        defer {
            restoreSetting(
                previousDryRunSetting,
                forKey: RuneSettingsKeys.writeSafetyRequireApplyDryRun
            )
        }

        let harness = try await makeHarness()
        defer { harness.cleanup() }

        try await selectBravoConfigMap(in: harness)

        let draft = [
            "apiVersion: v1",
            "kind: ConfigMap",
            "metadata:",
            "  name: bravo-spoke-settings",
            "  namespace: bravo-zone",
            "  labels:",
            "    tier:",
            "data:",
            "  Makefile: |",
            "    build:",
            "    \tgo build ./...",
            "    test:",
            "    \tgo test ./...",
        ].joined(separator: "\n")
        harness.state.updateResourceYAMLDraft(draft)

        try await waitUntil(timeout: 4) {
            harness.state.resourceYAML == draft && !harness.state.isValidatingResourceYAML
        }
        try await Task.sleep(nanoseconds: 450_000_000)
        let issues = harness.state.resourceYAMLValidationIssues
        XCTAssertFalse(
            issues.contains(where: { $0.severity == .error }),
            "Tabs inside a block scalar and an empty label value are not errors: \(issues.map(\.message))"
        )
        XCTAssertEqual(
            issues.filter { $0.severity == .warning }.map(\.message),
            ["metadata.labels.tier has no value; write \"\" for an empty string"]
        )
        XCTAssertTrue(harness.viewModel.canDryRunSelectedResourceYAML, "Dry Run stays available")

        harness.viewModel.requestApplySelectedResourceYAML()

        try await waitUntil(timeout: 4) {
            harness.viewModel.pendingWriteDryRunStatus
                == "Passed. Kubernetes accepted the server-side dry-run."
        }
        guard case let .apply(kind, name, yaml, _)? = harness.viewModel.pendingWriteAction else {
            return XCTFail("Expected a pending ConfigMap apply for the tab-indented draft.")
        }
        XCTAssertEqual(kind, .configMap)
        XCTAssertEqual(name, "bravo-spoke-settings")
        XCTAssertEqual(yaml, draft, "the tabs reach the server unchanged")

        harness.viewModel.confirmPendingWriteAction()

        try await waitUntil(timeout: 4) {
            harness.state.writeAuditLog.contains(where: {
                $0.action == "Apply YAML"
                    && $0.namespace == "bravo-zone"
                    && $0.resource == "configmap/bravo-spoke-settings"
                    && $0.status == "Succeeded"
            })
        }
        XCTAssertTrue(harness.server.requestLines().contains {
            isConfigMapApplyRequest($0, namespace: "bravo-zone")
        })
    }

    func testCancellingPendingApplyAfterDryRunNeverWritesToCluster() async throws {
        let previousDryRunSetting = UserDefaults.standard.object(
            forKey: RuneSettingsKeys.writeSafetyRequireApplyDryRun
        )
        UserDefaults.standard.runeWriteSafetyRequireApplyDryRun = true
        defer {
            restoreSetting(
                previousDryRunSetting,
                forKey: RuneSettingsKeys.writeSafetyRequireApplyDryRun
            )
        }

        let harness = try await makeHarness()
        defer { harness.cleanup() }
        try await selectBravoConfigMap(in: harness)

        let validDraft = """
        apiVersion: v1
        kind: ConfigMap
        metadata:
          name: bravo-spoke-settings
          namespace: bravo-zone
        data:
          CANCEL_PROBE: "synthetic"
        """
        harness.state.updateResourceYAMLDraft(validDraft)

        try await waitUntil(timeout: 4) {
            !harness.state.isValidatingResourceYAML
                && !harness.state.resourceYAMLValidationIssues.contains(where: { $0.severity == .error })
        }
        try await Task.sleep(nanoseconds: 450_000_000)
        XCTAssertFalse(
            harness.server.requestLines().contains(where: {
                isConfigMapDryRunRequest($0, namespace: "bravo-zone")
            }),
            "Server dry-run must start only after Apply is requested."
        )

        harness.server.resetRequestLines()
        harness.viewModel.requestApplySelectedResourceYAML()

        try await waitUntil(timeout: 4) {
            harness.viewModel.pendingWriteDryRunStatus
                == "Passed. Kubernetes accepted the server-side dry-run."
        }
        XCTAssertNotNil(harness.viewModel.pendingWriteAction)
        XCTAssertTrue(harness.server.requestLines().contains {
            isConfigMapDryRunRequest($0, namespace: "bravo-zone")
        })

        harness.viewModel.cancelPendingWriteAction()

        XCTAssertNil(harness.viewModel.pendingWriteAction)
        XCTAssertNil(harness.viewModel.pendingWriteDryRunStatus)
        XCTAssertFalse(harness.server.requestLines().contains {
            isConfigMapApplyRequest($0, namespace: "bravo-zone")
        })
        XCTAssertTrue(harness.state.writeAuditLog.isEmpty)
    }

    private static let configMapPath = "/api/v1/namespaces/bravo-zone/configmaps/bravo-spoke-settings"
    private static let updatePath = configMapPath + "?fieldManager=rune&fieldValidation=Strict"

    private func draft(_ version: String, _ value: String) -> String {
        """
        {"apiVersion":"v1","kind":"ConfigMap",
         "metadata":{"name":"bravo-spoke-settings","namespace":"bravo-zone","resourceVersion":"\(version)"},
         "data":{"MODE":"\(value)"}}
        """
    }

    private func startDelayedWrite(in harness: Harness) async throws {
        try await selectBravoConfigMap(in: harness)
        harness.state.updateResourceYAMLDraft(draft("1", "first"))
        harness.viewModel.requestApplySelectedResourceYAML()
        _ = try XCTUnwrap(harness.viewModel.pendingWriteAction)
        harness.viewModel.confirmPendingWriteAction()
        try await waitUntil {
            harness.server.requestLines().contains { $0.hasPrefix("PUT \(Self.updatePath) HTTP") }
        }
    }

    func testServerAddedFieldsSurviveTypingAndTheNextSave() async throws {
        var fixture = RuneFakeK8sFixture(delayedResponseTargets: [Self.updatePath: 250_000_000])
        fixture.versionedConfigMaps = true
        fixture.firstConfigMapUpdateAnnotations = ["example.test/added": "admitted"]
        let harness = try await makeHarness(fixture: fixture)
        defer { harness.cleanup() }
        try await startDelayedWrite(in: harness)
        let state = harness.state
        state.updateResourceYAMLDraft(draft("1", "typing"))
        try await waitUntil { state.writeAuditLog.contains { $0.status == "Succeeded" } }
        XCTAssertTrue(state.resourceYAMLBaseline.contains("admitted"))
        XCTAssertNoThrow(try JSONSerialization.jsonObject(with: Data(state.resourceYAML.utf8)), state.resourceYAML)
        XCTAssertTrue(state.resourceYAML.contains("admitted"))
        XCTAssertTrue(state.resourceYAML.contains("typing"))
        XCTAssertEqual(state.resourceYAMLUndoSnapshot, state.resourceYAMLBaseline)
        XCTAssertEqual(try KubernetesManifestIdentity.parse(yaml: state.resourceYAML, defaultNamespace: "bravo-zone").resourceVersion, "2")
        harness.viewModel.requestApplySelectedResourceYAML()
        _ = try XCTUnwrap(harness.viewModel.pendingWriteAction)
        harness.viewModel.confirmPendingWriteAction()
        try await waitUntil(timeout: 4) {
            state.writeAuditLog.filter { $0.status == "Succeeded" }.count == 2 && !state.isLoadingResourceDetails
        }
        XCTAssertTrue(state.resourceYAML.contains("admitted"))
        XCTAssertTrue(state.resourceYAML.contains("typing"))
        XCTAssertFalse(state.resourceYAMLHasUnsavedEdits)
    }

    func testReselectionWhileUpdatingDoesNotLeaveABlankDirtyEditor() async throws {
        try await checkReselection(readDelay: 500_000_000)
    }

    func testReselectionWithFinishedReadKeepsTheEditorClean() async throws {
        try await checkReselection(readDelay: 0)
    }

    private func checkReselection(readDelay: UInt64) async throws {
        var fixture = RuneFakeK8sFixture(delayedResponseTargets: [
            Self.updatePath: 250_000_000, Self.configMapPath: readDelay
        ])
        fixture.versionedConfigMaps = true
        let harness = try await makeHarness(fixture: fixture)
        defer { harness.cleanup() }
        try await startDelayedWrite(in: harness)
        let state = harness.state
        let selected = try XCTUnwrap(state.selectedConfigMap)
        harness.viewModel.selectConfigMap(nil)
        harness.viewModel.selectConfigMap(selected)
        XCTAssertTrue(state.resourceYAML.isEmpty)
        try await waitUntil(timeout: 4) {
            state.writeAuditLog.contains { $0.status == "Succeeded" } && !state.isLoadingResourceDetails
        }
        XCTAssertTrue(state.resourceYAML.contains("first"))
        XCTAssertFalse(state.resourceYAMLHasUnsavedEdits)
        XCTAssertEqual(try KubernetesManifestIdentity.parse(yaml: state.resourceYAML, defaultNamespace: "bravo-zone").resourceVersion, "2")
    }

    func testCompetingWriteBeforeResponseLeavesDraftAtOwnVersionAndSurfacesConflict() async throws {
        let key = RuneSettingsKeys.writeSafetyRequireApplyDryRun
        let previous = UserDefaults.standard.object(forKey: key)
        UserDefaults.standard.runeWriteSafetyRequireApplyDryRun = false
        defer { restoreSetting(previous, forKey: key) }
        var fixture = RuneFakeK8sFixture(delayedResponseTargets: [Self.updatePath: 350_000_000])
        fixture.versionedConfigMaps = true
        let harness = try await makeHarness(fixture: fixture)
        defer { harness.cleanup() }
        try await startDelayedWrite(in: harness)
        let state = harness.state
        state.updateResourceYAMLDraft(draft("1", "typing"))
        let url = try XCTUnwrap(URL(string: "http://127.0.0.1:\(harness.server.port)\(Self.configMapPath)"))
        var other = URLRequest(url: url)
        other.httpMethod = "PUT"
        other.httpBody = Data(draft("2", "concurrent").utf8)
        let (_, response) = try await URLSession.shared.data(for: other)
        XCTAssertEqual((response as? HTTPURLResponse)?.statusCode, 200)
        XCTAssertFalse(state.writeAuditLog.contains { $0.status == "Succeeded" })
        try await waitUntil { state.writeAuditLog.contains { $0.status == "Succeeded" } }
        XCTAssertEqual(state.resourceYAML, draft("2", "typing"))
        harness.viewModel.requestApplySelectedResourceYAML()
        _ = try XCTUnwrap(harness.viewModel.pendingWriteAction)
        harness.viewModel.confirmPendingWriteAction()
        try await waitUntil { state.writeAuditLog.contains { $0.status == "Failed" } }
        XCTAssertTrue(state.writeAuditLog.contains { $0.message.contains("409") })
        XCTAssertEqual(state.resourceYAML, draft("2", "typing"))
        XCTAssertTrue(state.resourceYAMLHasUnsavedEdits)
        XCTAssertEqual(harness.server.requestLines().filter { $0.hasPrefix("PUT \(Self.updatePath) HTTP") }.count, 2)
        let (stored, _) = try await URLSession.shared.data(from: url)
        XCTAssertTrue(String(decoding: stored, as: UTF8.self).contains("concurrent"))
    }

    /// What was fetched carries the version it had then. Sent as it was, the
    /// server refused it as soon as someone had changed the object, which is
    /// when one wants to put it back.
    func testApplyingTheLastFetchedYAMLReplacesALaterChange() async throws {
        let key = RuneSettingsKeys.writeSafetyRequireApplyDryRun
        let previous = UserDefaults.standard.object(forKey: key)
        UserDefaults.standard.runeWriteSafetyRequireApplyDryRun = false
        defer { restoreSetting(previous, forKey: key) }
        var fixture = RuneFakeK8sFixture()
        fixture.versionedConfigMaps = true
        let harness = try await makeHarness(fixture: fixture)
        defer { harness.cleanup() }
        try await selectBravoConfigMap(in: harness)
        let state = harness.state
        let model = harness.viewModel
        state.setResourceYAML(draft("1", "fetched"))
        state.updateResourceYAMLDraft(draft("1", "typing"))

        let url = try XCTUnwrap(URL(string: "http://127.0.0.1:\(harness.server.port)\(Self.configMapPath)"))
        var other = URLRequest(url: url)
        other.httpMethod = "PUT"
        other.httpBody = Data(draft("1", "concurrent").utf8)
        let (_, response) = try await URLSession.shared.data(for: other)
        XCTAssertEqual((response as? HTTPURLResponse)?.statusCode, 200)

        model.requestReapplyResourceYAMLBaseline()
        try await waitUntil { model.pendingWriteAction != nil }
        guard case let .apply(_, _, yaml, shown)? = model.pendingWriteAction else { return XCTFail("No write to confirm") }
        XCTAssertEqual(yaml, draft("2", "fetched"))
        XCTAssertTrue(shown.contains("concurrent"), "the diff shows what is replaced in the cluster")
        model.confirmPendingWriteAction()
        try await waitUntil(timeout: 4) { state.writeAuditLog.contains { $0.status == "Succeeded" } }
        let (stored, _) = try await URLSession.shared.data(from: url)
        XCTAssertTrue(String(decoding: stored, as: UTF8.self).contains("fetched"))

        XCTAssertEqual(state.resourceYAML, draft("3", "typing"), "the unsaved edit can still be saved")
        XCTAssertTrue(state.resourceYAMLHasUnsavedEdits)
    }

    func testVersionedDraftTypedDuringWriteCanBeSavedAgain() async throws {
        try await checkVersionedDraft(incompleteDuringWrite: false)
    }

    func testIncompleteDraftAdvancesWhenEditingFinishes() async throws {
        try await checkVersionedDraft(incompleteDuringWrite: true)
    }

    private func checkVersionedDraft(incompleteDuringWrite: Bool) async throws {
        let path = Self.updatePath
        var fixture = RuneFakeK8sFixture(delayedResponseTargets: [path: 150_000_000])
        fixture.versionedConfigMaps = true
        let harness = try await makeHarness(fixture: fixture)
        defer { harness.cleanup() }
        try await selectBravoConfigMap(in: harness)

        let state = harness.state
        let model = harness.viewModel
        func confirm() throws {
            model.requestApplySelectedResourceYAML()
            _ = try XCTUnwrap(model.pendingWriteAction, "\(state.lastError ?? "") \(state.resourceYAMLValidationIssues)")
            model.confirmPendingWriteAction()
        }
        state.updateResourceYAMLDraft(draft("1", "first"))
        try confirm()
        try await waitUntil { harness.server.requestLines().contains { $0.hasPrefix("PUT \(path) HTTP") } }
        let edited = draft("1", "typing")
        let duringWrite = incompleteDuringWrite ? String(edited.dropLast()) : edited
        state.updateResourceYAMLDraft(duringWrite)
        try await waitUntil(timeout: 4) { state.writeAuditLog.contains { $0.status == "Succeeded" } }
        XCTAssertEqual(state.resourceYAMLBaseline, draft("2", "first"))
        XCTAssertEqual(state.resourceYAMLUndoSnapshot, draft("2", "first"))
        if incompleteDuringWrite {
            XCTAssertEqual(state.resourceYAML, duringWrite)
            state.updateResourceYAMLDraft(edited)
        } else {
            XCTAssertEqual(state.resourceYAML, draft("2", "typing"))
        }
        XCTAssertTrue(state.resourceYAMLHasUnsavedEdits)
        try confirm()
        try await waitUntil(timeout: 4) {
            state.writeAuditLog.filter { $0.status == "Succeeded" }.count == 2 && !state.isLoadingResourceDetails
        }
        let writes = harness.server.requests().filter { $0.requestLine.hasPrefix("PUT \(path) HTTP") }
        XCTAssertEqual(writes.compactMap(\.body), [draft("1", "first"), draft("2", "typing")])
        XCTAssertFalse(state.resourceYAMLHasUnsavedEdits)
        XCTAssertEqual(try KubernetesManifestIdentity.parse(yaml: state.resourceYAML, defaultNamespace: "bravo-zone").resourceVersion, "3")

        // A stale client must still be rejected. A GET must never silently
        // advance the draft past another user's update.
        let url = try XCTUnwrap(URL(string: "http://127.0.0.1:\(harness.server.port)\(path)"))
        var stale = URLRequest(url: url)
        stale.httpMethod = "PUT"
        stale.httpBody = Data(draft("1", "stale").utf8)
        let (_, response) = try await URLSession.shared.data(for: stale)
        XCTAssertEqual((response as? HTTPURLResponse)?.statusCode, 409)
    }

    /// The editor kept the version from before its own write, so the server
    /// refused the next edit as one of an old object.
    func testTheNextEditStartsFromWhatWasApplied() async throws {
        let harness = try await makeHarness()
        defer { harness.cleanup() }
        try await selectBravoConfigMap(in: harness)

        func apply(_ value: String, typingMeanwhile typed: String? = nil) async throws {
            let applied = harness.state.writeAuditLog.filter { $0.status == "Succeeded" }.count
            harness.state.updateResourceYAMLDraft(Self.bravoConfigMapDraft(value: value))
            try await waitUntil { harness.state.resourceYAMLValidationIssues.isEmpty }
            harness.viewModel.requestApplySelectedResourceYAML()
            XCTAssertNotNil(harness.viewModel.pendingWriteAction)
            harness.server.resetRequestLines()
            harness.viewModel.confirmPendingWriteAction()
            if let typed { harness.state.updateResourceYAMLDraft(typed) }
            try await waitUntil(timeout: 4) {
                harness.state.writeAuditLog.filter { $0.status == "Succeeded" }.count == applied + 1
                    && !harness.state.isLoadingResourceDetails
            }
        }

        try await apply("first")
        let requests = harness.server.requestLines()
        let write = try XCTUnwrap(requests.lastIndex { isConfigMapApplyRequest($0, namespace: "bravo-zone") })
        XCTAssertTrue(requests[write...].contains {
            $0.hasPrefix("GET /api/v1/namespaces/bravo-zone/configmaps/bravo-spoke-settings")
        }, "\(requests)")
        XCTAssertFalse(harness.state.resourceYAMLHasUnsavedEdits)

        let typed = Self.bravoConfigMapDraft(value: "typed-while-it-was-written")
        try await apply("second", typingMeanwhile: typed)
        XCTAssertEqual(harness.state.resourceYAML, typed)
        XCTAssertTrue(harness.state.resourceYAMLHasUnsavedEdits)
    }

    func testManualYAMLDryRunPassesWithoutPreparingOrPerformingWrite() async throws {
        let previousDryRunSetting = UserDefaults.standard.object(
            forKey: RuneSettingsKeys.writeSafetyRequireApplyDryRun
        )
        UserDefaults.standard.runeWriteSafetyRequireApplyDryRun = false
        defer {
            restoreSetting(
                previousDryRunSetting,
                forKey: RuneSettingsKeys.writeSafetyRequireApplyDryRun
            )
        }

        let harness = try await makeHarness()
        defer { harness.cleanup() }
        try await selectBravoConfigMap(in: harness)

        let baseline = harness.state.resourceYAMLBaseline
        let validDraft = Self.bravoConfigMapDraft(value: "manual-check")
        harness.state.updateResourceYAMLDraft(validDraft)
        try await waitUntil {
            harness.state.resourceYAML == validDraft
                && harness.state.resourceYAMLValidationIssues.isEmpty
        }

        harness.server.resetRequestLines()
        harness.viewModel.requestDryRunSelectedResourceYAML()

        try await waitUntil(timeout: 4) {
            harness.viewModel.resourceYAMLDryRunStatus
                == "Dry run passed. Nothing was applied."
        }

        let dryRunRequests = harness.server.requests().filter {
            isConfigMapDryRunRequest($0.requestLine, namespace: "bravo-zone")
        }
        XCTAssertEqual(dryRunRequests.count, 1)
        XCTAssertEqual(dryRunRequests.first?.body, validDraft)
        let summary = try XCTUnwrap(harness.viewModel.resourceYAMLDryRunSummary)
        XCTAssertTrue(summary.contains("PATCH bravo-zone/ConfigMap/bravo-spoke-settings"))
        XCTAssertTrue(summary.contains("dryRun=All"))
        XCTAssertTrue(summary.contains("HTTP 2"))
        XCTAssertFalse(summary.contains("manual-check"))
        XCTAssertFalse(harness.server.requestLines().contains {
            isConfigMapApplyRequest($0, namespace: "bravo-zone")
        })
        XCTAssertNil(harness.viewModel.pendingWriteAction)
        XCTAssertTrue(harness.state.writeAuditLog.isEmpty)
        XCTAssertEqual(harness.state.resourceYAMLBaseline, baseline)
        XCTAssertEqual(harness.state.resourceYAML, validDraft)
        XCTAssertTrue(harness.state.resourceYAMLHasUnsavedEdits)
    }

    func testManualYAMLDryRunServerFailureIsUnderstandableAndNeverWrites() async throws {
        let fixture = RuneFakeK8sFixture(
            transientFailureTargets: [Self.bravoConfigMapDryRunTarget]
        )
        let harness = try await makeHarness(fixture: fixture)
        defer { harness.cleanup() }
        try await selectBravoConfigMap(in: harness)

        harness.state.updateResourceYAMLDraft(
            Self.bravoConfigMapDraft(value: "server-failure")
        )
        try await waitUntil {
            harness.state.resourceYAMLValidationIssues.isEmpty
        }

        harness.server.resetRequestLines()
        harness.viewModel.requestDryRunSelectedResourceYAML()

        try await waitUntil(timeout: 4) {
            harness.viewModel.resourceYAMLDryRunStatus?.contains(
                "Synthetic transient failure"
            ) == true
        }

        let status = try XCTUnwrap(harness.viewModel.resourceYAMLDryRunStatus)
        XCTAssertTrue(status.hasPrefix("Dry run could not complete:"))
        XCTAssertFalse(status.contains(#""kind":"Status""#))
        XCTAssertFalse(status.contains("safe to retry"))
        XCTAssertEqual(
            harness.server.requestLines().filter {
                isConfigMapDryRunRequest($0, namespace: "bravo-zone")
            }.count,
            1
        )
        XCTAssertFalse(harness.server.requestLines().contains {
            isConfigMapApplyRequest($0, namespace: "bravo-zone")
        })
        XCTAssertNil(harness.viewModel.pendingWriteAction)
        XCTAssertTrue(harness.state.writeAuditLog.isEmpty)
    }

    func testManualYAMLDryRunDropsDelayedResultAfterDraftChanges() async throws {
        let fixture = RuneFakeK8sFixture(
            delayedResponseTargets: [Self.bravoConfigMapDryRunTarget: 600_000_000]
        )
        let harness = try await makeHarness(fixture: fixture)
        defer { harness.cleanup() }
        try await selectBravoConfigMap(in: harness)

        let firstDraft = Self.bravoConfigMapDraft(value: "before-delay")
        harness.state.updateResourceYAMLDraft(firstDraft)
        try await waitUntil {
            harness.state.resourceYAMLValidationIssues.isEmpty
        }

        harness.server.resetRequestLines()
        harness.viewModel.requestDryRunSelectedResourceYAML()
        try await waitUntil {
            harness.server.requestLines().contains {
                isConfigMapDryRunRequest($0, namespace: "bravo-zone")
            }
                && harness.viewModel.isRunningResourceYAMLDryRun
        }

        let changedDraft = Self.bravoConfigMapDraft(value: "after-delay")
        harness.state.updateResourceYAMLDraft(changedDraft)
        try await waitUntil {
            harness.state.resourceYAML == changedDraft
                && harness.viewModel.resourceYAMLDryRunStatus == nil
                && !harness.viewModel.isRunningResourceYAMLDryRun
        }
        try await Task.sleep(nanoseconds: 800_000_000)

        XCTAssertNil(harness.viewModel.resourceYAMLDryRunStatus)
        XCTAssertNil(harness.viewModel.resourceYAMLDryRunSummary)
        XCTAssertFalse(harness.viewModel.isRunningResourceYAMLDryRun)
        XCTAssertTrue(harness.state.resourceYAMLValidationIssues.isEmpty)
        XCTAssertNil(harness.viewModel.pendingWriteAction)
        XCTAssertFalse(harness.server.requestLines().contains {
            isConfigMapApplyRequest($0, namespace: "bravo-zone")
        })
    }

    func testApplyRunsFreshDryRunAfterSuccessfulManualDryRun() async throws {
        let previousDryRunSetting = UserDefaults.standard.object(
            forKey: RuneSettingsKeys.writeSafetyRequireApplyDryRun
        )
        UserDefaults.standard.runeWriteSafetyRequireApplyDryRun = true
        defer {
            restoreSetting(
                previousDryRunSetting,
                forKey: RuneSettingsKeys.writeSafetyRequireApplyDryRun
            )
        }

        let harness = try await makeHarness()
        defer { harness.cleanup() }
        try await selectBravoConfigMap(in: harness)

        harness.state.updateResourceYAMLDraft(
            Self.bravoConfigMapDraft(value: "fresh-apply-check")
        )
        try await waitUntil {
            harness.state.resourceYAMLValidationIssues.isEmpty
        }

        harness.server.resetRequestLines()
        harness.viewModel.requestDryRunSelectedResourceYAML()
        try await waitUntil(timeout: 4) {
            harness.viewModel.resourceYAMLDryRunStatus
                == "Dry run passed. Nothing was applied."
        }
        XCTAssertEqual(
            harness.server.requestLines().filter {
                isConfigMapDryRunRequest($0, namespace: "bravo-zone")
            }.count,
            1
        )

        harness.viewModel.requestApplySelectedResourceYAML()
        try await waitUntil(timeout: 4) {
            harness.viewModel.pendingWriteDryRunStatus
                == "Passed. Kubernetes accepted the server-side dry-run."
                && harness.server.requestLines().filter {
                    isConfigMapDryRunRequest($0, namespace: "bravo-zone")
                }.count == 2
        }

        XCTAssertNotNil(harness.viewModel.pendingWriteAction)
        XCTAssertFalse(harness.server.requestLines().contains {
            isConfigMapApplyRequest($0, namespace: "bravo-zone")
        })
        harness.viewModel.cancelPendingWriteAction()
    }

    private struct Harness {
        let server: RuneFakeK8sRESTServer
        let kubeconfigURL: URL
        let state: RuneAppState
        let viewModel: RuneAppViewModel

        func cleanup() {
            server.stop()
            try? FileManager.default.removeItem(at: kubeconfigURL)
        }
    }

    private func makeHarness(
        fixture: RuneFakeK8sFixture = RuneFakeK8sFixture()
    ) async throws -> Harness {
        let server = try await RuneFakeK8sRESTServer.start(fixture: fixture)
        let kubeconfigURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("rune-yaml-workflow-\(UUID().uuidString).yaml")
        try server.kubeconfigYAML().write(
            to: kubeconfigURL,
            atomically: true,
            encoding: .utf8
        )

        let state = RuneAppState()
        state.setSources([KubeConfigSource(url: kubeconfigURL)])
        let viewModel = RuneAppViewModel(
            state: state,
            kubeClient: KubernetesClient(),
            bookmarkManager: .inMemory(),
            store: ResourceStore(),
            namespaceListPersistence: NoopNamespaceListPersistenceStore()
        )
        return Harness(
            server: server,
            kubeconfigURL: kubeconfigURL,
            state: state,
            viewModel: viewModel
        )
    }

    private func selectBravoConfigMap(in harness: Harness) async throws {
        try await harness.viewModel.reloadContexts()
        harness.viewModel.setNamespace("bravo-zone")
        harness.viewModel.setSection(.config)
        harness.viewModel.setWorkloadKind(.configMap)

        try await waitUntil {
            harness.state.selectedNamespace == "bravo-zone"
                && harness.state.configMaps.contains(where: { $0.name == "bravo-spoke-settings" })
                && !harness.state.isLoading
        }

        let configMap = try XCTUnwrap(
            harness.state.configMaps.first(where: { $0.name == "bravo-spoke-settings" })
        )
        harness.viewModel.selectConfigMap(configMap)

        try await waitUntil {
            harness.state.resourceDetailScope == ResourceDetailScope(
                contextName: RuneFakeK8sFixture.defaultContextName,
                namespace: "bravo-zone",
                kind: .configMap,
                name: "bravo-spoke-settings"
            )
                && harness.state.resourceYAML.contains("bravo-spoke-settings")
                && !harness.state.isLoadingResourceDetails
        }
    }

    private func waitUntil(
        timeout: TimeInterval = 2,
        file: StaticString = #filePath,
        line: UInt = #line,
        predicate: @escaping @MainActor () -> Bool
    ) async throws {
        let deadline = Date().addingTimeInterval(timeout)
        while !predicate() {
            guard Date() < deadline else {
                XCTFail("Timed out waiting for YAML workflow condition.", file: file, line: line)
                return
            }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
    }

    private func restoreSetting(_ value: Any?, forKey key: String) {
        if let value {
            UserDefaults.standard.set(value, forKey: key)
        } else {
            UserDefaults.standard.removeObject(forKey: key)
        }
    }

    private static func bravoConfigMapDraft(value: String) -> String {
        """
        apiVersion: v1
        kind: ConfigMap
        metadata:
          name: bravo-spoke-settings
          namespace: bravo-zone
        data:
          MODE: "\(value)"
        """
    }

    private static let bravoConfigMapDryRunTarget =
        "/api/v1/namespaces/bravo-zone/configmaps/bravo-spoke-settings?fieldManager=rune&force=true&dryRun=All"
}

private func isConfigMapDryRunRequest(_ requestLine: String, namespace: String) -> Bool {
    requestLine.hasPrefix(
        "PATCH /api/v1/namespaces/\(namespace)/configmaps/bravo-spoke-settings?"
    )
        && requestLine.contains("dryRun=All")
}

private func isConfigMapApplyRequest(_ requestLine: String, namespace: String) -> Bool {
    requestLine.hasPrefix(
        "PATCH /api/v1/namespaces/\(namespace)/configmaps/bravo-spoke-settings?"
    )
        && requestLine.contains("fieldManager=rune")
        && !requestLine.contains("dryRun=All")
}
