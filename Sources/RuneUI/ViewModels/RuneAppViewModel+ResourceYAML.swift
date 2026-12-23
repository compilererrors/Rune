import AppKit
import Foundation
import RuneCore
import UniformTypeIdentifiers
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    /// Discards edits in the YAML editor and restores the last manifest loaded from the cluster.
    public func revertResourceYAMLDraft() {
        state.revertResourceYAMLToClusterSnapshot()
    }

    public func updateResourceYAMLDraft(
        _ yaml: String,
        editorPresentation: ResourceYAMLEditorPresentation?
    ) {
        state.updateResourceYAMLDraft(
            yaml,
            undoPresentation: editorPresentation
        )
    }

    public func undoResourceYAMLEdit() {
        state.undoResourceYAMLEdit()
    }

    /// Replaces the editor contents with a YAML file from disk (UTF-8).
    public func importResourceYAMLFromFile() {
        let panel = NSOpenPanel()
        panel.allowsMultipleSelection = false
        panel.canChooseDirectories = false
        panel.canChooseFiles = true
        panel.allowedContentTypes = ["yaml", "yml"].compactMap { UTType(filenameExtension: $0) }
        panel.prompt = RuneLanguage.current.text(.yamlImportPanelPrompt)

        guard panel.runModal() == .OK, let url = panel.url else { return }

        do {
            let text = try String(contentsOf: url, encoding: .utf8)
            state.updateResourceYAMLDraft(text)
        } catch {
            state.setError(error)
        }
    }

    func currentWritableResource(in appState: RuneAppState? = nil) -> (KubeResourceKind, String)? {
        let appState = appState ?? state
        switch appState.selectedWorkloadKind {
        case .pod:
            guard let pod = appState.selectedPod else { return nil }
            return (.pod, pod.name)
        case .deployment:
            guard let deployment = appState.selectedDeployment else { return nil }
            return (.deployment, deployment.name)
        case .statefulSet:
            guard let resource = appState.selectedStatefulSet else { return nil }
            return (.statefulSet, resource.name)
        case .daemonSet:
            guard let resource = appState.selectedDaemonSet else { return nil }
            return (.daemonSet, resource.name)
        case .job:
            guard let resource = appState.selectedJob else { return nil }
            return (.job, resource.name)
        case .cronJob:
            guard let resource = appState.selectedCronJob else { return nil }
            return (.cronJob, resource.name)
        case .replicaSet:
            guard let resource = appState.selectedReplicaSet else { return nil }
            return (.replicaSet, resource.name)
        case .service:
            guard let service = appState.selectedService else { return nil }
            return (.service, service.name)
        case .ingress:
            guard let resource = appState.selectedIngress else { return nil }
            return (.ingress, resource.name)
        case .configMap:
            guard let resource = appState.selectedConfigMap else { return nil }
            return (.configMap, resource.name)
        case .secret:
            guard let resource = appState.selectedSecret else { return nil }
            return (.secret, resource.name)
        case .node:
            guard let resource = appState.selectedNode else { return nil }
            return (.node, resource.name)
        case .persistentVolumeClaim:
            guard let resource = appState.selectedPersistentVolumeClaim else { return nil }
            return (.persistentVolumeClaim, resource.name)
        case .persistentVolume:
            guard let resource = appState.selectedPersistentVolume else { return nil }
            return (.persistentVolume, resource.name)
        case .storageClass:
            guard let resource = appState.selectedStorageClass else { return nil }
            return (.storageClass, resource.name)
        case .horizontalPodAutoscaler:
            guard let resource = appState.selectedHorizontalPodAutoscaler else { return nil }
            return (.horizontalPodAutoscaler, resource.name)
        case .networkPolicy:
            guard let resource = appState.selectedNetworkPolicy else { return nil }
            return (.networkPolicy, resource.name)
        case .endpoint:
            guard let resource = appState.selectedEndpoint else { return nil }
            return (.endpoint, resource.name)
        case .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
            guard let resource = appState.selectedRBACResource else { return nil }
            return (resource.kind, resource.name)
        case .event:
            return nil
        }
    }

    func validateResourceYAMLTarget(
        _ yaml: String,
        expectedKind: KubeResourceKind,
        expectedName: String
    ) throws {
        let referenceNamespace = currentResourceReference()?.namespace?
            .trimmingCharacters(in: .whitespacesAndNewlines)
        let expectedNamespace = if let referenceNamespace, !referenceNamespace.isEmpty {
            referenceNamespace
        } else {
            state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
        }
        try Self.validateResourceYAMLTarget(
            yaml,
            expectedKind: expectedKind,
            expectedName: expectedName,
            expectedNamespace: expectedNamespace
        )
    }

    static func validateResourceYAMLTarget(
        _ yaml: String,
        expectedKind: KubeResourceKind,
        expectedName: String,
        expectedNamespace: String
    ) throws {
        let normalizedExpectedNamespace = expectedKind.isNamespaced
            ? expectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
            : ""
        let identity = try KubernetesManifestIdentity.parse(
            yaml: yaml,
            defaultNamespace: normalizedExpectedNamespace
        )
        guard identity.kind == expectedKind,
              identity.name == expectedName,
              identity.namespace == normalizedExpectedNamespace else {
            let expectedTarget = resourceYAMLTargetDescription(
                kind: expectedKind,
                name: expectedName,
                namespace: normalizedExpectedNamespace
            )
            let actualTarget = resourceYAMLTargetDescription(
                kind: identity.kind,
                name: identity.name,
                namespace: identity.namespace
            )
            throw RuneError.invalidInput(
                message: RuneLanguage.current.text(.yamlEditorScopeMismatch, [
                    "expected": expectedTarget,
                    "actual": actualTarget
                ])
            )
        }
    }

    private static func resourceYAMLTargetDescription(
        kind: KubeResourceKind,
        name: String,
        namespace: String
    ) -> String {
        let resource = "\(kind.singularTypeName) \(name)"
        return kind.isNamespaced
            ? RuneLanguage.current.text(.yamlTargetInNamespace, ["resource": resource, "namespace": namespace])
            : resource
    }

    func currentResourceDetailScope() -> ResourceDetailScope? {
        guard let contextName = state.selectedContext?.name else { return nil }
        guard let reference = currentResourceReference() else { return nil }
        return ResourceDetailScope(
            contextName: contextName,
            namespace: reference.namespace,
            kind: reference.kind,
            name: reference.name
        )
    }

    func currentOperatorResourceDetailScope() -> ResourceDetailScope? {
        guard let contextName = state.selectedContext?.name,
              let resource = state.selectedOperatorResource else { return nil }
        return ResourceDetailScope(
            contextName: contextName,
            namespace: resource.namespace,
            kind: resource.kind,
            name: resource.name
        )
    }

    func loadedResourceDetailScopeMatchesCurrentSelection() -> Bool {
        guard let loadedScope = state.resourceDetailScope else { return true }
        let currentScope = state.selectedSection == .helm && state.selectedOperatorResource != nil
            ? currentOperatorResourceDetailScope()
            : currentResourceDetailScope()
        return loadedScope == currentScope
    }

    private func currentResourceReference() -> (kind: KubeResourceKind, name: String, namespace: String?)? {
        switch state.selectedWorkloadKind {
        case .pod:
            guard let pod = state.selectedPod else { return nil }
            return (.pod, pod.name, pod.namespace)
        case .deployment:
            guard let deployment = state.selectedDeployment else { return nil }
            return (.deployment, deployment.name, deployment.namespace)
        case .statefulSet:
            return state.selectedStatefulSet.map { ($0.kind, $0.name, $0.namespace) }
        case .daemonSet:
            return state.selectedDaemonSet.map { ($0.kind, $0.name, $0.namespace) }
        case .job:
            return state.selectedJob.map { ($0.kind, $0.name, $0.namespace) }
        case .cronJob:
            return state.selectedCronJob.map { ($0.kind, $0.name, $0.namespace) }
        case .replicaSet:
            return state.selectedReplicaSet.map { ($0.kind, $0.name, $0.namespace) }
        case .service:
            guard let service = state.selectedService else { return nil }
            return (.service, service.name, service.namespace)
        case .ingress:
            return state.selectedIngress.map { ($0.kind, $0.name, $0.namespace) }
        case .configMap:
            return state.selectedConfigMap.map { ($0.kind, $0.name, $0.namespace) }
        case .secret:
            return state.selectedSecret.map { ($0.kind, $0.name, $0.namespace) }
        case .node:
            return state.selectedNode.map { ($0.kind, $0.name, $0.namespace) }
        case .persistentVolumeClaim:
            return state.selectedPersistentVolumeClaim.map { ($0.kind, $0.name, $0.namespace) }
        case .persistentVolume:
            return state.selectedPersistentVolume.map { ($0.kind, $0.name, $0.namespace) }
        case .storageClass:
            return state.selectedStorageClass.map { ($0.kind, $0.name, $0.namespace) }
        case .horizontalPodAutoscaler:
            return state.selectedHorizontalPodAutoscaler.map { ($0.kind, $0.name, $0.namespace) }
        case .networkPolicy:
            return state.selectedNetworkPolicy.map { ($0.kind, $0.name, $0.namespace) }
        case .endpoint:
            return state.selectedEndpoint.map { ($0.kind, $0.name, $0.namespace) }
        case .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
            return state.selectedRBACResource.map { ($0.kind, $0.name, $0.namespace) }
        case .event:
            return nil
        }
    }

    /// Typing validation is local (a real YAML parser plus Kubernetes checks,
    /// see `YAMLValidator`). Kubernetes dry-run runs only after an explicit
    /// Dry Run action or as part of the guarded Apply flow.
    func scheduleResourceYAMLValidation(_ yaml: String) {
        resourceYAMLValidationTask?.cancel()
        let target = resourceYAMLValidationTarget()
        guard !yaml.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else {
            state.setResourceYAMLValidationIssues([])
            state.finishResourceYAMLValidation()
            return
        }
        state.beginResourceYAMLValidation()
        let delay: UInt64 = yaml.utf16.count > 200_000 ? 250_000_000 : Self.resourceYAMLValidationDebounceNanoseconds
        resourceYAMLValidationTask = Task { @MainActor [weak self] in
            if delay > 0 {
                try? await Task.sleep(nanoseconds: delay)
            }
            guard !Task.isCancelled else { return }
            // A newer edit cancels this task; pass that on to the parse,
            // which runs detached and would otherwise finish for nothing.
            let validation = Task.detached(priority: .userInitiated) {
                YAMLValidator.validate(yaml, target: target)
            }
            let issues = await withTaskCancellationHandler {
                await validation.value
            } onCancel: {
                validation.cancel()
            }
            guard let self, !Task.isCancelled, self.state.resourceYAML == yaml else { return }
            self.state.setResourceYAMLValidationIssues(issues)
            self.state.finishResourceYAMLValidation()
        }
    }

    /// Short enough to feel immediate, long enough not to validate every keystroke.
    nonisolated static let resourceYAMLValidationDebounceNanoseconds: UInt64 = 120_000_000

    private func resourceYAMLValidationTarget() -> YAMLValidationTarget? {
        guard let resource = currentWritableResource() else { return nil }
        let referenceNamespace = currentResourceReference()?.namespace?
            .trimmingCharacters(in: .whitespacesAndNewlines)
        let namespace: String? = if !resource.0.isNamespaced {
            nil
        } else if let referenceNamespace, !referenceNamespace.isEmpty {
            referenceNamespace
        } else {
            state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
        }
        return YAMLValidationTarget(kind: resource.0.singularTypeName, name: resource.1, namespace: namespace)
    }

    func invalidateResourceYAMLDryRun() {
        resourceYAMLDryRunTask?.cancel()
        resourceYAMLDryRunTask = nil
        activeResourceYAMLDryRunRequestID = nil
        resourceYAMLDryRunScope = nil
        if isRunningResourceYAMLDryRun {
            isRunningResourceYAMLDryRun = false
        }
        if resourceYAMLDryRunSummary != nil { resourceYAMLDryRunSummary = nil }
        if resourceYAMLDryRunStatus != nil {
            resourceYAMLDryRunStatus = nil
        }
    }

    func resourceYAMLDryRunRequestIsCurrent(
        _ requestID: UUID,
        scope: ResourceYAMLDryRunScope
    ) -> Bool {
        !Task.isCancelled
            && activeResourceYAMLDryRunRequestID == requestID
            && resourceYAMLDryRunScope == scope
            && resourceYAMLDryRunScopeMatchesCurrentState(scope)
    }

    func resourceYAMLDryRunScopeMatchesCurrentState(
        _ scope: ResourceYAMLDryRunScope
    ) -> Bool {
        state.resourceYAML == scope.yaml
            && state.resourceYAMLDraftRevision == scope.draftRevision
            && state.resourceDetailScope == scope.detailScope
            && state.selectedContext == scope.context
            && state.selectedNamespace == scope.namespace
    }

    func finishResourceYAMLDryRun(_ requestID: UUID, status: String?) {
        guard activeResourceYAMLDryRunRequestID == requestID else { return }
        resourceYAMLDryRunTask = nil
        activeResourceYAMLDryRunRequestID = nil
        isRunningResourceYAMLDryRun = false
        resourceYAMLDryRunStatus = status
    }

    static func deduplicatedYAMLValidationIssues(_ issues: [YAMLValidationIssue]) -> [YAMLValidationIssue] {
        var seen: Set<String> = []
        return issues.filter { issue in
            seen.insert(issue.id).inserted
        }
    }

    func currentDeletableResource() -> (KubeResourceKind, String)? {
        currentWritableResource()
    }
}
