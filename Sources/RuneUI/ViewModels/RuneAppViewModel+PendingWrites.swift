import AppKit
import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public var isProductionContext: Bool {
        guard let context = state.selectedContext else {
            return false
        }

        return isProductionContext(context)
    }

    public var pendingWriteActionTitle: String {
        guard let pendingWriteAction else { return RuneLanguage.current.text(.writeConfirmDefaultTitle) }
        return pendingWriteAction.title
    }

    public var pendingWriteActionMessage: String {
        guard let pendingWriteAction else { return "" }
        let language = RuneLanguage.current
        var message = pendingWriteAction.message(preview: pendingApplyPreview)
        if let pendingWriteDryRunStatus, !pendingWriteDryRunStatus.isEmpty {
            message += "\n\n\(language.text(.writeConfirmServerDryRunHeading))\n\(pendingWriteDryRunStatus)"
            if let pendingWriteDryRunSummary { message += "\n" + pendingWriteDryRunSummary }
        }
        if let pendingRollbackPlan, !pendingRollbackPlan.isEmpty {
            message += "\n\n\(language.text(.writeConfirmRollbackPlanHeading))\n\(pendingRollbackPlan)"
        }
        if state.isReadOnlyMode {
            return language.text(.writeConfirmReadOnlyMode)
        }
        if pendingWriteScopeSnapshot?.isProduction == true {
            if pendingWriteAction.isDestructive {
                guard requiresProductionSecondConfirmation else {
                    return language.text(.writeConfirmProductionMessage, ["message": message])
                }
                if pendingProductionDestructiveConfirmation == pendingWriteAction,
                   pendingProductionDestructiveConfirmationScopeID == pendingWriteScopeSnapshot?.id {
                    return language.text(.writeConfirmProductionFinalMessage, ["message": message])
                }
                return language.text(.writeConfirmProductionSecondConfirmationMessage, ["message": message])
            }
            return language.text(.writeConfirmProductionMessage, ["message": message])
        }
        return message
    }

    public var pendingWriteActionTargetSummary: String {
        guard let action = pendingWriteAction, let scope = pendingWriteScopeSnapshot else { return "" }
        let language = RuneLanguage.current
        let target: String
        switch action {
        case let .delete(kind, _), let .apply(kind, _, _, _), let .controllerRolloutUndo(kind, _, _):
            target = kind.isNamespaced
                ? language.text(.writeTargetNamespace, ["namespace": scope.namespace])
                : language.text(.writeTargetClusterWide)
        case let .deleteMany(resources):
            let namespaces = Set(resources.filter { $0.kind.isNamespaced }.map(\.namespace)).sorted()
            let hasClusterResources = resources.contains { !$0.kind.isNamespaced }
            var parts = namespaces.isEmpty
                ? []
                : [language.text(.writeTargetNamespaces, ["namespaces": namespaces.joined(separator: ", ")])]
            if hasClusterResources { parts.append(language.text(.writeTargetIncludesClusterWide)) }
            target = parts.joined(separator: "\n")
        case let .helmRollback(_, namespace, _, _, _, _):
            target = language.text(.writeTargetNamespace, ["namespace": namespace])
        default:
            target = language.text(.writeTargetNamespace, ["namespace": scope.namespace])
        }
        return [language.text(.writeTargetContext, ["context": scope.context.name]), target]
            .filter { !$0.isEmpty }
            .joined(separator: "\n")
    }

    public var pendingWriteActionKubectlCommand: String {
        guard UserDefaults.standard.runeWriteSafetyRequireCopyableCommand else { return "" }
        guard let pendingWriteAction,
              let scope = pendingWriteScopeSnapshot
        else { return "" }
        return pendingWriteAction.kubectlCommand(contextName: scope.context.name, namespace: scope.namespace, preview: pendingApplyPreview)
    }

    public var pendingWriteActionConfirmLabel: String {
        guard let pendingWriteAction else { return RuneLanguage.current.text(.writeConfirmDefaultLabel) }
        if pendingWriteScopeSnapshot?.isProduction == true,
           pendingWriteAction.isDestructive,
           requiresProductionSecondConfirmation,
           (pendingProductionDestructiveConfirmation != pendingWriteAction
               || pendingProductionDestructiveConfirmationScopeID != pendingWriteScopeSnapshot?.id)
        {
            return RuneLanguage.current.text(.writeConfirmReviewProductionAction)
        }
        return pendingWriteAction.confirmLabel
    }

    public var pendingWriteActionIsDestructive: Bool {
        pendingWriteAction?.isDestructive ?? false
    }

    public var visibleWriteAuditEntries: [WriteAuditEntry] {
        let query = writeAuditSearchQuery.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !query.isEmpty else { return state.writeAuditLog }
        return state.writeAuditLog.filter { entry in
            matches(
                "\(entry.action) \(entry.contextName) \(entry.namespace) \(entry.resource) \(entry.status) \(entry.message)",
                query: query
            )
        }
    }

    public func copyPendingWriteActionKubectlCommand() {
        let command = pendingWriteActionKubectlCommand
        copyCommandToPasteboard(command)
    }

    public func requestDeleteSelectedResource() {
        let appState = state
        guard !appState.isReadOnlyMode else {
            state.setError(RuneError.readOnlyMode)
            return
        }
        guard let (kind, name) = currentWritableResource(in: appState) else { return }
        pendingWriteAction = .delete(kind: kind, name: name)
    }

    public func requestDeleteResource(kind: KubeResourceKind, name: String) {
        guard writeActionsEnabled else {
            state.setError(RuneError.readOnlyMode)
            return
        }
        pendingWriteAction = .delete(kind: kind, name: name)
    }

    public func requestDeleteSelectedGenericResources() {
        guard writeActionsEnabled else {
            state.setError(RuneError.readOnlyMode)
            return
        }
        let resources = selectedGenericResourcesForBulkActions.map { resource in
            PendingWriteAction.BulkDeleteResource(
                kind: resource.kind,
                name: resource.name,
                namespace: resource.namespace ?? state.selectedNamespace
            )
        }
        guard !resources.isEmpty else { return }
        pendingWriteAction = .deleteMany(resources)
    }

    public func requestDryRunSelectedResourceYAML() {
        guard writeActionsEnabled else {
            state.setError(RuneError.readOnlyMode)
            return
        }
        guard canApplyClusterMutations,
              let (kind, name) = currentWritableResource(),
              let context = state.selectedContext,
              !state.resourceYAML.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty,
              state.resourceYAMLHasUnsavedEdits,
              loadedResourceDetailScopeMatchesCurrentSelection()
        else {
            return
        }

        advanceDraftVersionIfNeeded()
        let yaml = state.resourceYAML
        let localIssues = Self.deduplicatedYAMLValidationIssues(
            state.resourceYAMLValidationIssues
                .filter { $0.source != .kubernetes && $0.source != .transport }
                + YAMLLanguageService.analyze(yaml).validationIssues
        )
        state.setResourceYAMLValidationIssues(localIssues)
        guard !localIssues.contains(where: { $0.severity == .error }) else {
            resourceYAMLDryRunStatus = RuneLanguage.current.text(.yamlDryRunFixLocalErrors)
            return
        }

        do {
            try validateResourceYAMLTarget(
                yaml,
                expectedKind: kind,
                expectedName: name
            )
        } catch {
            let targetIssue = YAMLValidationIssue(
                source: .kubernetes,
                severity: .error,
                message: error.runeDisplayDescription
            )
            state.setResourceYAMLValidationIssues(
                Self.deduplicatedYAMLValidationIssues(localIssues + [targetIssue])
            )
            resourceYAMLDryRunStatus = RuneLanguage.current.text(.yamlDryRunBlocked, ["message": error.runeDisplayDescription])
            return
        }

        invalidateResourceYAMLDryRun()
        let requestID = UUID()
        let sources = state.kubeConfigSources
        let namespace = state.selectedNamespace
        let draftRevision = state.resourceYAMLDraftRevision
        let detailScope = state.resourceDetailScope
        let dryRunScope = ResourceYAMLDryRunScope(
            yaml: yaml,
            draftRevision: draftRevision,
            detailScope: detailScope,
            context: context,
            namespace: namespace
        )
        activeResourceYAMLDryRunRequestID = requestID
        resourceYAMLDryRunScope = dryRunScope
        isRunningResourceYAMLDryRun = true
        resourceYAMLDryRunStatus = RuneLanguage.current.text(.yamlDryRunChecking)

        resourceYAMLDryRunTask = Task { [weak self] in
            guard let self else { return }
            do {
                let (issues, summary) = try await self.kubeClient.checkResourceYAML(
                    from: sources,
                    context: context,
                    namespace: namespace,
                    yaml: yaml
                )
                guard self.resourceYAMLDryRunRequestIsCurrent(
                    requestID,
                    scope: dryRunScope
                ) else {
                    return
                }

                let serverIssues = issues.filter { $0.source != .transport }
                let transportIssues = issues.filter { $0.source == .transport }
                self.state.setResourceYAMLValidationIssues(
                    Self.deduplicatedYAMLValidationIssues(localIssues + serverIssues)
                )

                if let firstError = serverIssues.first(where: { $0.severity == .error }) {
                    self.finishResourceYAMLDryRun(
                        requestID,
                        status: RuneLanguage.current.text(.yamlDryRunBlocked, ["message": firstError.message])
                    )
                } else if let firstTransportIssue = transportIssues.first {
                    self.finishResourceYAMLDryRun(
                        requestID,
                        status: RuneLanguage.current.text(.yamlDryRunCouldNotComplete, ["message": firstTransportIssue.message])
                    )
                } else {
                    self.resourceYAMLDryRunSummary = summary
                    self.finishResourceYAMLDryRun(
                        requestID,
                        status: RuneLanguage.current.text(.yamlDryRunPassed)
                    )
                }
            } catch is CancellationError {
                self.finishResourceYAMLDryRun(requestID, status: nil)
            } catch {
                guard self.resourceYAMLDryRunRequestIsCurrent(
                    requestID,
                    scope: dryRunScope
                ) else {
                    return
                }
                self.finishResourceYAMLDryRun(
                    requestID,
                    status: RuneLanguage.current.text(.yamlDryRunCouldNotComplete, ["message": error.runeDisplayDescription])
                )
                self.diagnostics.log("manual YAML dry-run failed: \(error.runeSupportDescription)")
            }
        }
    }

    public func requestApplySelectedResourceYAML() {
        guard writeActionsEnabled else {
            state.setError(RuneError.readOnlyMode)
            return
        }
        guard let (kind, name) = currentWritableResource(), !state.resourceYAML.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else { return }
        guard loadedResourceDetailScopeMatchesCurrentSelection() else { return }
        advanceDraftVersionIfNeeded()
        guard state.resourceYAMLHasUnsavedEdits else { return }
        let validationIssues = Self.deduplicatedYAMLValidationIssues(
            state.resourceYAMLValidationIssues
                + YAMLLanguageService.analyze(state.resourceYAML).validationIssues
        )
        state.setResourceYAMLValidationIssues(validationIssues)
        guard !validationIssues.contains(where: { $0.severity == .error }) else {
            state.setError(RuneError.invalidInput(message: RuneLanguage.current.text(.writeFixYAMLErrorsBeforeApplying)))
            return
        }
        do {
            try validateResourceYAMLTarget(
                state.resourceYAML,
                expectedKind: kind,
                expectedName: name
            )
        } catch {
            state.setError(error)
            return
        }
        let action = PendingWriteAction.apply(kind: kind, name: name, yaml: state.resourceYAML, baseline: state.resourceYAMLBaseline)
        pendingWriteAction = action
        runPendingApplyDryRunPreview(yaml: state.resourceYAML, action: action)
    }

    public var canReapplyResourceYAMLBaseline: Bool {
        guard let (kind, _) = currentWritableResource() else { return false }
        guard kind != .secret else { return false }
        return state.resourceYAMLHasUnsavedEdits
            && !state.resourceYAMLBaseline.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
    }

    public func requestReapplyResourceYAMLBaseline() {
        guard writeActionsEnabled else {
            state.setError(RuneError.readOnlyMode)
            return
        }
        guard let (kind, name) = currentWritableResource() else { return }
        guard loadedResourceDetailScopeMatchesCurrentSelection() else { return }
        guard kind != .secret else {
            state.setError(RuneError.invalidInput(message: RuneLanguage.current.text(.writeReapplyBaselineDisabledForSecrets)))
            return
        }
        guard canReapplyResourceYAMLBaseline else { return }

        do {
            try validateResourceYAMLTarget(
                state.resourceYAMLBaseline,
                expectedKind: kind,
                expectedName: name
            )
        } catch {
            state.setError(error)
            return
        }

        let fetched = state.resourceYAMLBaseline
        func review(_ yaml: String, replacing shown: String) {
            let action = PendingWriteAction.apply(kind: kind, name: name, yaml: yaml, baseline: shown)
            pendingWriteAction = action
            runPendingApplyDryRunPreview(yaml: yaml, action: action)
        }
        guard KubernetesManifestIdentity.isLiveObject(yaml: fetched), let context = state.selectedContext else {
            review(fetched, replacing: state.resourceYAML)
            return
        }

        // The fetched YAML carries the version it had then, and the server
        // refuses that one once the object has changed. Send it at the
        // version the object has now, and show what it replaces. A change
        // made after this read is still refused.
        let sources = state.kubeConfigSources
        let namespace = state.selectedNamespace
        Task { [weak self] in
            guard let self else { return }
            @MainActor func isStillWanted() -> Bool {
                guard let current = self.currentWritableResource(), current == (kind, name) else { return false }
                return self.writeActionsEnabled && self.pendingWriteAction == nil
                    && self.state.selectedContext == context && self.state.selectedNamespace == namespace
                    && self.state.kubeConfigSources == sources && self.state.resourceYAMLBaseline == fetched
                    && self.loadedResourceDetailScopeMatchesCurrentSelection()
            }
            do {
                let live = try await self.kubeClient.resourceYAML(
                    from: sources, context: context, namespace: namespace, kind: kind, name: name
                )
                guard isStillWanted() else { return }
                review(
                    KubernetesManifestVersionChange.yaml(fetched, atVersionOf: live, defaultNamespace: namespace) ?? fetched,
                    replacing: live
                )
            } catch {
                guard isStillWanted() else { return }
                self.state.setError(error)
            }
        }
    }

    public func requestScaleSelectedDeployment() {
        guard writeActionsEnabled else {
            state.setError(RuneError.readOnlyMode)
            return
        }
        guard let shown = selectedDeploymentScale else { return }
        pendingWriteAction = .scale(
            deploymentName: shown.workload.name,
            replicas: replicaInput(for: shown.workload, desired: shown.desired)
        )
        verifyScaleDraftSource(shown.workload)
    }

    public func requestScaleSelectedStatefulSet() {
        guard writeActionsEnabled else {
            state.setError(RuneError.readOnlyMode)
            return
        }
        guard let shown = selectedStatefulSetScale else { return }
        pendingWriteAction = .scaleStatefulSet(
            name: shown.workload.name,
            replicas: replicaInput(for: shown.workload, desired: shown.desired)
        )
        verifyScaleDraftSource(shown.workload)
    }

    private func verifyScaleDraftSource(_ workload: ScaleReplicaDraft.Workload) {
        guard let draft = scaleReplicaDraft, draft.workload == workload else { return }
        guard let identity = draft.sourceIdentity, identity == pendingWriteScopeSnapshot?.sourceIdentity else {
            scaleReplicaDraft = nil
            cancelPendingWriteAction()
            state.setError(RuneError.invalidInput(message: RuneLanguage.current.text(.writeKubeconfigChangedAfterReview)))
            return
        }
    }

    public func requestRolloutRestartSelectedDeployment() {
        guard writeActionsEnabled else {
            state.setError(RuneError.readOnlyMode)
            return
        }
        guard let deployment = state.selectedDeployment else { return }
        pendingWriteAction = .rolloutRestart(deploymentName: deployment.name)
    }

    public func requestRolloutRestartSelectedStatefulSet() {
        guard writeActionsEnabled else {
            state.setError(RuneError.readOnlyMode)
            return
        }
        guard let statefulSet = state.selectedStatefulSet else { return }
        pendingWriteAction = .rolloutRestartStatefulSet(name: statefulSet.name)
    }

    public func requestRolloutUndoSelectedDeployment() {
        guard writeActionsEnabled else {
            state.setError(RuneError.readOnlyMode)
            return
        }
        guard let deployment = state.selectedDeployment else { return }

        do {
            let revision = try parseOptionalRevisionInput(rolloutRevisionInput)
            let action = PendingWriteAction.rolloutUndo(deploymentName: deployment.name, revision: revision)
            pendingWriteAction = action
            pendingRollbackPlan = rollbackPlan(for: deployment, revision: revision, action: action)
            runPendingRolloutDryRunPreview(deploymentName: deployment.name, revision: revision, action: action)
        } catch {
            state.setError(error)
        }
    }

    public func requestRolloutUndoSelectedController() {
        guard writeActionsEnabled else {
            state.setError(RuneError.readOnlyMode)
            return
        }

        let resource: ClusterResourceSummary?
        switch state.selectedWorkloadKind {
        case .statefulSet:
            resource = state.selectedStatefulSet
        case .daemonSet:
            resource = state.selectedDaemonSet
        default:
            resource = nil
        }
        guard let resource else { return }

        do {
            let revision = try parseOptionalRevisionInput(rolloutRevisionInput)
            let action = PendingWriteAction.controllerRolloutUndo(
                kind: resource.kind,
                name: resource.name,
                revision: revision
            )
            pendingWriteAction = action
            pendingRollbackPlan = controllerRollbackPlan(for: resource, revision: revision, action: action)
            if UserDefaults.standard.runeWriteSafetyRequireRolloutDryRun {
                pendingWriteDryRunStatus = RuneLanguage.current.text(
                    .writeControllerRollbackDryRunUnavailable,
                    ["kind": resource.kind.singularTypeName]
                )
            } else {
                pendingWriteDryRunStatus = nil
            }
        } catch {
            state.setError(error)
        }
    }

    public func requestHelmRollback(revision: Int) {
        requestHelmRollback(
            revision: revision,
            wait: helmRollbackWait,
            timeout: helmRollbackTimeoutInput,
            cleanupOnFail: helmRollbackCleanupOnFail
        )
    }

    public func requestHelmRollback(
        revision: Int,
        wait: Bool,
        timeout: String,
        cleanupOnFail: Bool
    ) {
        guard writeActionsEnabled else {
            state.setError(RuneError.readOnlyMode)
            return
        }
        guard let release = state.selectedHelmRelease else { return }
        let normalizedTimeout = timeout.trimmingCharacters(in: .whitespacesAndNewlines)

        let action = PendingWriteAction.helmRollback(
            releaseName: release.name,
            namespace: release.namespace,
            revision: revision,
            wait: wait,
            timeout: normalizedTimeout,
            cleanupOnFail: cleanupOnFail
        )
        pendingWriteAction = action
        pendingRollbackPlan = helmRollbackPlan(for: release, revision: revision, action: action)
        if UserDefaults.standard.runeWriteSafetyRequireHelmDryRun {
            runPendingHelmDryRunPreview(action: action)
        } else {
            pendingWriteDryRunStatus = nil
        }
    }

    public func requestExecInSelectedPod() {
        guard writeActionsEnabled else {
            state.setError(RuneError.readOnlyMode)
            return
        }
        guard let pod = state.selectedPod else { return }

        do {
            let command = try parseCommandInput(execCommandInput)
            pendingWriteAction = .exec(podName: pod.name, command: command)
        } catch {
            state.setError(error)
        }
    }

    public func cancelPendingWriteAction() {
        if pendingWriteAction == nil {
            if pendingProductionDestructiveConfirmation != nil {
                pendingProductionDestructiveConfirmation = nil
            }
            if pendingRollbackPlan != nil {
                pendingRollbackPlan = nil
            }
        } else {
            pendingWriteAction = nil
        }
        if pendingWriteDryRunStatus != nil {
            pendingWriteDryRunStatus = nil
        }
    }

    public func confirmPendingWriteAction() {
        guard writeActionsEnabled else {
            pendingWriteAction = nil
            pendingWriteDryRunStatus = nil
            pendingRollbackPlan = nil
            state.setError(RuneError.readOnlyMode)
            return
        }
        guard let action = pendingWriteAction else { return }
        guard let scope = pendingWriteScopeSnapshot else {
            pendingWriteAction = nil
            pendingWriteDryRunStatus = nil
            pendingRollbackPlan = nil
            state.setError(RuneError.invalidInput(message: RuneLanguage.current.text(.writeTargetUnavailable)))
            return
        }
        do {
            try validatePendingWriteExecution(scope)
        } catch {
            cancelPendingWriteAction()
            pendingRollbackPlan = nil
            state.setError(error)
            return
        }
        if scope.isProduction,
           action.isDestructive,
           requiresProductionSecondConfirmation,
           (pendingProductionDestructiveConfirmation != action
               || pendingProductionDestructiveConfirmationScopeID != scope.id)
        {
            pendingProductionDestructiveConfirmation = action
            pendingProductionDestructiveConfirmationScopeID = scope.id
            return
        }
        let audit = auditDetails(for: action, context: scope.context, namespace: scope.namespace)
        let rollbackPreparation = pendingRollbackPreparation
        pendingWriteAction = nil
        pendingWriteDryRunStatus = nil
        let scaleDraft = action.isScale ? scaleReplicaDraft : nil

        Task {
            do {
                try validatePendingWriteExecution(scope)
                var savedBaseline: String?
                switch action {
                case let .delete(kind, name):
                    try await kubeClient.deleteResource(
                        from: scope.kubeConfigSources,
                        context: scope.context,
                        namespace: scope.namespace,
                        kind: kind,
                        name: name
                    )
                case let .deleteMany(resources):
                    for resource in resources {
                        try validatePendingWriteExecution(scope)
                        try await kubeClient.deleteResource(
                            from: scope.kubeConfigSources,
                            context: scope.context,
                            namespace: resource.namespace,
                            kind: resource.kind,
                            name: resource.name
                        )
                    }
                case let .apply(kind, name, yaml, _):
                    let selectionRevision = state.resourceSelectionRevision(for: .resource(kind))
                    guard !YAMLLanguageService.analyze(yaml).validationIssues.contains(where: {
                        $0.severity == .error
                    }) else {
                        throw RuneError.invalidInput(message: RuneLanguage.current.text(.writeFixYAMLErrorsBeforeApplying))
                    }
                    try Self.validateResourceYAMLTarget(
                        yaml,
                        expectedKind: kind,
                        expectedName: name,
                        expectedNamespace: scope.namespace
                    )
                    if UserDefaults.standard.runeWriteSafetyRequireApplyDryRun {
                        let dryRunIssues = try await kubeClient.validateResourceYAML(
                            from: scope.kubeConfigSources,
                            context: scope.context,
                            namespace: scope.namespace,
                            yaml: yaml
                        )
                        let blockingIssues = dryRunIssues.filter {
                            $0.severity == .error || $0.source == .transport
                        }
                        guard blockingIssues.isEmpty else {
                            throw RuneError.invalidInput(
                                message: RuneLanguage.current.text(
                                    .writeServerDryRunBlockedApply,
                                    ["message": blockingIssues.map(\.message).joined(separator: " ")]
                                )
                            )
                        }
                    }
                    try validatePendingWriteExecution(scope)
                    let change = try await kubeClient.applyYAMLReturningVersion(
                        from: scope.kubeConfigSources,
                        context: scope.context,
                        namespace: scope.namespace,
                        yaml: yaml
                    )
                    if showsWritableResource(kind: kind, name: name, scope: scope) {
                        savedBaseline = recordAppliedYAML(
                            yaml, change: change, scope: scope,
                            reselected: state.resourceSelectionRevision(for: .resource(kind)) != selectionRevision
                        )
                    }
                case let .scale(deploymentName, replicas):
                    try await kubeClient.scaleDeployment(
                        from: scope.kubeConfigSources,
                        context: scope.context,
                        namespace: scope.namespace,
                        deploymentName: deploymentName,
                        replicas: replicas
                    )
                case let .scaleStatefulSet(name, replicas):
                    try await kubeClient.scaleStatefulSet(
                        from: scope.kubeConfigSources,
                        context: scope.context,
                        namespace: scope.namespace,
                        statefulSetName: name,
                        replicas: replicas
                    )
                case let .rolloutRestart(deploymentName):
                    try await kubeClient.restartDeploymentRollout(
                        from: scope.kubeConfigSources,
                        context: scope.context,
                        namespace: scope.namespace,
                        deploymentName: deploymentName
                    )
                case let .rolloutRestartStatefulSet(name):
                    try await kubeClient.restartStatefulSetRollout(
                        from: scope.kubeConfigSources,
                        context: scope.context,
                        namespace: scope.namespace,
                        statefulSetName: name
                    )
                case let .rolloutUndo(deploymentName, revision):
                    let plan: DeploymentRollbackPlan
                    if let rollbackPreparation {
                        plan = try await rollbackPreparation.value
                    } else {
                        plan = try await kubeClient.prepareDeploymentRollback(
                            from: scope.kubeConfigSources, context: scope.context, namespace: scope.namespace,
                            deploymentName: deploymentName, revision: revision
                        )
                    }
                    if UserDefaults.standard.runeWriteSafetyRequireRolloutDryRun {
                        try validatePendingWriteExecution(scope)
                        try await kubeClient.executeDeploymentRollback(plan, from: scope.kubeConfigSources, dryRun: true)
                    }
                    try validatePendingWriteExecution(scope)
                    try await kubeClient.executeDeploymentRollback(plan, from: scope.kubeConfigSources, dryRun: false)
                case .controllerRolloutUndo:
                    copyCommandToPasteboard(action.kubectlCommand(contextName: scope.context.name, namespace: scope.namespace))
                    appendWriteAudit(
                        audit,
                        status: "Blocked",
                        message: "Controller rollback command copied; Rune did not run this rollback automatically"
                    )
                    return
                case let .helmRollback(releaseName, namespace, revision, wait, timeout, cleanupOnFail):
                    let request = HelmRollbackRequest(
                        sources: scope.kubeConfigSources,
                        contextName: scope.context.name,
                        namespace: namespace,
                        releaseName: releaseName,
                        revision: revision,
                        wait: wait,
                        timeout: timeout,
                        cleanupOnFail: cleanupOnFail,
                        dryRun: false
                    )
                    if UserDefaults.standard.runeWriteSafetyRequireHelmDryRun {
                        _ = try await helmCommandRunner.rollback(
                            HelmRollbackRequest(
                                sources: request.sources,
                                contextName: request.contextName,
                                namespace: request.namespace,
                                releaseName: request.releaseName,
                                revision: request.revision,
                                wait: request.wait,
                                timeout: request.timeout,
                                cleanupOnFail: request.cleanupOnFail,
                                dryRun: true
                            ),
                            timeout: 120
                        )
                    }
                    try validatePendingWriteExecution(scope)
                    _ = try await helmCommandRunner.rollback(request, timeout: 120)
                    if pendingWriteScopeMatchesCurrentSelection(scope) {
                        do {
                            try await loadHelmReleases(
                                context: scope.context,
                                namespace: state.isHelmAllNamespaces ? state.selectedNamespace : namespace,
                                kubeConfigSourcesOverride: scope.kubeConfigSources,
                                allNamespacesOverride: state.isHelmAllNamespaces,
                                loadDetails: false
                            )
                        } catch {
                            diagnostics.trace("helm", "post-rollback release refresh error=\(error.runeSupportDescription)")
                        }
                    }
                    appendWriteAudit(
                        audit,
                        status: "Succeeded",
                        message: "Helm rollback completed\(UserDefaults.standard.runeWriteSafetyRequireHelmDryRun ? " after Helm dry-run" : "")"
                    )
                    return
                case let .exec(podName, command):
                    state.isExecutingCommand = true
                    defer { state.isExecutingCommand = false }

                    let result = try await kubeClient.execInPod(
                        from: scope.kubeConfigSources,
                        context: scope.context,
                        namespace: scope.namespace,
                        podName: podName,
                        container: defaultExecContainerName(podName: podName, namespace: scope.namespace),
                        command: command
                    )
                    if pendingWriteScopeMatchesCurrentSelection(scope) {
                        state.setLastExecResult(result)
                    }
                    appendWriteAudit(audit, status: "Succeeded", message: "Command exited \(result.exitCode)")
                    return
                case let .createJobFromCronJob(cronJobName, jobName):
                    try await kubeClient.createJobFromCronJob(
                        from: scope.kubeConfigSources,
                        context: scope.context,
                        namespace: scope.namespace,
                        cronJobName: cronJobName,
                        jobName: jobName
                    )
                    if pendingWriteScopeMatchesCurrentSelection(scope) {
                        setWorkloadKind(.job, trackHistory: false, triggerReload: false)
                    }
                }

                if pendingWriteScopeMatchesCurrentSelection(scope) {
                    let requestID = beginSnapshotRequest(
                        context: scope.context,
                        namespace: scope.namespace,
                        source: "confirmPendingWriteAction",
                        kubeConfigSourcesOverride: scope.kubeConfigSources
                    )
                    try await loadResourceSnapshot(
                        context: scope.context,
                        namespace: scope.namespace,
                        requestID: requestID,
                        kubeConfigSourcesOverride: scope.kubeConfigSources,
                        allowsBackgroundFollowUpReads: false
                    )
                }
                // Read back what was applied: the next edit has to start from
                // the version this write made, or the server refuses it. The
                // list's own reload above drops one that started before it.
                if case let .apply(kind, name, _, _) = action, let savedBaseline,
                   state.resourceYAML == savedBaseline,
                   showsWritableResource(kind: kind, name: name, scope: scope) {
                    loadResourceDetailsForCurrentSelection(preservingVisibleDocuments: true)
                }
                // The cluster has the number now; later changes to it show.
                if let scaleDraft, scaleReplicaDraft == scaleDraft {
                    scaleReplicaDraft = nil
                }
                appendWriteAudit(
                    audit,
                    status: "Succeeded",
                    message: successAuditMessage(
                        for: action,
                        verificationMessage: await postActionVerificationMessage(for: action, scope: scope)
                    )
                )
            } catch {
                appendWriteAudit(audit, status: "Failed", message: error.localizedDescription)
                if pendingWriteScopeMatchesCurrentSelection(scope) {
                    state.setError(error)
                }
            }
        }
    }

    /// The container a one-off command runs in when the pod has several:
    /// the one `kubectl exec` picks (the default-container annotation, else
    /// the first). The API server refuses an exec that names none. Nil for a
    /// pod with one container, or one Rune has not listed.
    func defaultExecContainerName(podName: String, namespace: String) -> String? {
        let isTarget: (PodSummary) -> Bool = { $0.name == podName && $0.namespace == namespace }
        let pod = state.selectedPod.flatMap { isTarget($0) ? $0 : nil } ?? state.pods.first(where: isTarget)
        guard let pod, pod.containerNames.count > 1 else { return nil }
        return pod.defaultExecContainerName
    }

    private func validatePendingWriteExecution(_ scope: PendingWriteScopeSnapshot) throws {
        try Task.checkCancellation()
        guard !state.isReadOnlyMode else { throw RuneError.readOnlyMode }
        guard let identity = scope.sourceIdentity,
              kubeConfigSourceFingerprint(for: scope.kubeConfigSources) == scope.sourceFingerprint,
              (try? ReviewedKubeConfigSourceIdentity(sources: scope.kubeConfigSources)) == identity else {
            throw RuneError.invalidInput(message: RuneLanguage.current.text(.writeKubeconfigChangedAfterReview))
        }
    }

    private func pendingWriteScopeMatchesCurrentSelection(_ scope: PendingWriteScopeSnapshot) -> Bool {
        guard state.kubeConfigSources == scope.kubeConfigSources,
              kubeConfigSourceFingerprint(for: scope.kubeConfigSources) == scope.sourceFingerprint,
              let identity = scope.sourceIdentity,
              (try? ReviewedKubeConfigSourceIdentity(sources: scope.kubeConfigSources)) == identity,
              state.selectedContext == scope.context else {
            return false
        }
        return state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
            .caseInsensitiveCompare(scope.namespace.trimmingCharacters(in: .whitespacesAndNewlines)) == .orderedSame
    }

    private func recordAppliedYAML(
        _ yaml: String,
        change: KubernetesManifestVersionChange?,
        scope: PendingWriteScopeSnapshot,
        reselected: Bool
    ) -> String? {
        pendingYAMLVersionChange = nil
        let draft = state.resourceYAML
        let baseline = change?.savedYAML ?? change?.updating(yaml) ?? yaml
        // Reselecting the same resource may have cleared both documents
        // while the PUT was in flight. A deliberately cleared draft is dirty.
        if draft == yaml || ((reselected || draft.isEmpty) && !state.resourceYAMLHasUnsavedEdits) {
            state.recordResourceYAMLWrite(baseline: baseline, draft: baseline)
            return baseline
        }
        guard let change else { return nil }
        // Apply Last Fetched sends the document the draft started from, at a
        // newer version. The cluster has that document now, so the draft
        // goes on from the same version.
        func atAppliedVersion(_ document: String) -> String? {
            KubernetesManifestVersionChange.yaml(document, atVersionOf: yaml, defaultNamespace: scope.namespace)
        }
        let current = atAppliedVersion(state.resourceYAMLBaseline) == yaml ? atAppliedVersion(draft) ?? draft : draft
        // If the user is still typing a YAML token, retry the version update
        // once the document is ready for validation or a write.
        let advanced = change.updating(current)
        state.recordResourceYAMLWrite(baseline: baseline, draft: advanced ?? current)
        if advanced == nil {
            pendingYAMLVersionChange = (scope, change)
            if change.savedYAML != nil {
                state.setResourceYAMLRefreshError(RuneLanguage.current.text(.yamlDraftKeptAfterRefresh))
            }
        }
        return baseline
    }

    private func advanceDraftVersionIfNeeded() {
        guard let pending = pendingYAMLVersionChange,
              pendingWriteScopeMatchesCurrentSelection(pending.scope),
              pending.change.matchesSavedVersion(state.resourceYAMLBaseline),
              let advanced = pending.change.updating(state.resourceYAML) else { return }
        pendingYAMLVersionChange = nil
        state.recordResourceYAMLWrite(baseline: state.resourceYAMLBaseline, draft: advanced)
    }

    private func showsWritableResource(
        kind: KubeResourceKind,
        name: String,
        scope: PendingWriteScopeSnapshot
    ) -> Bool {
        guard pendingWriteScopeMatchesCurrentSelection(scope),
              let current = currentWritableResource(), current == (kind, name) else { return false }
        return loadedResourceDetailScopeMatchesCurrentSelection()
    }

    private func runPendingApplyDryRunPreview(yaml: String, action: PendingWriteAction) {
        guard UserDefaults.standard.runeWriteSafetyRequireApplyDryRun else {
            pendingWriteDryRunStatus = nil
            return
        }
        guard case .apply = action,
              let scope = pendingWriteScopeSnapshot
        else {
            pendingWriteDryRunStatus = nil
            return
        }

        pendingWriteDryRunStatus = RuneLanguage.current.text(.writeDryRunChecking)

        Task { [weak self] in
            guard let self else { return }
            do {
                let (issues, summary) = try await self.kubeClient.checkResourceYAML(
                    from: scope.kubeConfigSources,
                    context: scope.context,
                    namespace: scope.namespace,
                    yaml: yaml
                )
                guard self.pendingWriteAction == action,
                      self.pendingWriteScopeSnapshot?.id == scope.id else { return }
                let errors = issues.filter { $0.severity == .error && $0.source != .transport }
                let transportIssues = issues.filter { $0.source == .transport }
                if !errors.isEmpty {
                    let localIssues = YAMLLanguageService.analyze(yaml).validationIssues
                    self.state.setResourceYAMLValidationIssues(
                        Self.deduplicatedYAMLValidationIssues(localIssues + errors)
                    )
                    self.pendingWriteDryRunStatus = RuneLanguage.current.text(
                        .writeDryRunBlocked,
                        ["message": errors.map(\.message).joined(separator: " ")]
                    )
                } else if !transportIssues.isEmpty {
                    self.pendingWriteDryRunStatus = RuneLanguage.current.text(
                        .writeDryRunCouldNotComplete,
                        ["message": transportIssues.map(\.message).joined(separator: " ")]
                    )
                } else {
                    self.pendingWriteDryRunSummary = summary
                    self.pendingWriteDryRunStatus = RuneLanguage.current.text(.writeDryRunPassed)
                }
            } catch {
                guard self.pendingWriteAction == action,
                      self.pendingWriteScopeSnapshot?.id == scope.id else { return }
                self.pendingWriteDryRunStatus = RuneLanguage.current.text(
                    .writeDryRunCouldNotComplete,
                    ["message": error.runeDisplayDescription]
                )
                self.diagnostics.log("pending apply dry-run failed: \(error.runeSupportDescription)")
            }
        }
    }

    private func runPendingRolloutDryRunPreview(deploymentName: String, revision: Int?, action: PendingWriteAction) {
        guard UserDefaults.standard.runeWriteSafetyRequireRolloutDryRun else {
            pendingWriteDryRunStatus = nil
            return
        }
        guard let scope = pendingWriteScopeSnapshot else {
            pendingWriteDryRunStatus = nil
            return
        }
        guard !scope.kubeConfigSources.isEmpty else {
            pendingWriteDryRunStatus = RuneLanguage.current.text(
                .writeDryRunCouldNotComplete,
                ["message": RuneError.missingKubeConfig.localizedDisplayDescription()]
            )
            return
        }

        pendingWriteDryRunStatus = RuneLanguage.current.text(.writeDryRunChecking)
        // A fast confirmation must await the same resolution as the preview.
        let preparation = Task { [kubeClient] in
            try await kubeClient.prepareDeploymentRollback(
                from: scope.kubeConfigSources, context: scope.context, namespace: scope.namespace,
                deploymentName: deploymentName, revision: revision
            )
        }
        pendingRollbackPreparation = preparation
        Task {
            do {
                let plan = try await preparation.value
                guard self.pendingWriteScopeSnapshot?.id == scope.id else { return }
                try validatePendingWriteExecution(scope)
                try await kubeClient.executeDeploymentRollback(plan, from: scope.kubeConfigSources, dryRun: true)
                guard self.pendingWriteAction == action,
                      self.pendingWriteScopeSnapshot?.id == scope.id else { return }
                self.pendingWriteDryRunStatus = RuneLanguage.current.text(.writeRollbackDryRunAccepted)
            } catch {
                guard self.pendingWriteAction == action,
                      self.pendingWriteScopeSnapshot?.id == scope.id else { return }
                self.pendingWriteDryRunStatus = RuneLanguage.current.text(
                    .writeDryRunCouldNotComplete,
                    ["message": error.runeDisplayDescription]
                )
                self.diagnostics.log("pending rollout rollback dry-run failed: \(error.runeSupportDescription)")
            }
        }
    }

    private func runPendingHelmDryRunPreview(action: PendingWriteAction) {
        guard UserDefaults.standard.runeWriteSafetyRequireHelmDryRun else {
            pendingWriteDryRunStatus = nil
            return
        }
        guard let scope = pendingWriteScopeSnapshot else {
            pendingWriteDryRunStatus = nil
            return
        }
        guard case let .helmRollback(releaseName, namespace, revision, wait, timeout, cleanupOnFail) = action else {
            pendingWriteDryRunStatus = nil
            return
        }
        guard !scope.kubeConfigSources.isEmpty else {
            pendingWriteDryRunStatus = RuneLanguage.current.text(
                .writeDryRunCouldNotComplete,
                ["message": RuneError.missingKubeConfig.localizedDisplayDescription()]
            )
            return
        }

        pendingWriteDryRunStatus = RuneLanguage.current.text(.writeHelmDryRunChecking)
        Task {
            do {
                _ = try await helmCommandRunner.rollback(
                    HelmRollbackRequest(
                        sources: scope.kubeConfigSources,
                        contextName: scope.context.name,
                        namespace: namespace,
                        releaseName: releaseName,
                        revision: revision,
                        wait: wait,
                        timeout: timeout,
                        cleanupOnFail: cleanupOnFail,
                        dryRun: true
                    ),
                    timeout: 120
                )
                guard self.pendingWriteAction == action,
                      self.pendingWriteScopeSnapshot?.id == scope.id else { return }
                self.pendingWriteDryRunStatus = RuneLanguage.current.text(.writeHelmRollbackDryRunAccepted)
            } catch {
                guard self.pendingWriteAction == action,
                      self.pendingWriteScopeSnapshot?.id == scope.id else { return }
                self.pendingWriteDryRunStatus = RuneLanguage.current.text(
                    .writeDryRunCouldNotComplete,
                    ["message": error.runeDisplayDescription]
                )
                self.diagnostics.log("pending helm rollback dry-run failed: \(error.runeSupportDescription)")
            }
        }
    }

    private func rollbackPlan(
        for deployment: DeploymentSummary,
        revision: Int?,
        action: PendingWriteAction
    ) -> String? {
        guard UserDefaults.standard.runeWriteSafetyShowRollbackPlan else { return nil }
        let language = RuneLanguage.current
        let targetRevision = revision.map(String.init) ?? language.text(.rollbackPlanPreviousRevision)
        let selector = deployment.selector?
            .sorted { $0.key < $1.key }
            .map { "\($0.key)=\($0.value)" }
            .joined(separator: ", ")
        let command = action.kubectlCommand(
            contextName: pendingWriteScopeSnapshot?.context.name ?? "",
            namespace: pendingWriteScopeSnapshot?.namespace ?? deployment.namespace
        )

        var rows = [
            language.text(.rollbackPlanTargetResource, ["resource": "deployment/\(deployment.name)"]),
            language.text(.writeTargetNamespace, ["namespace": deployment.namespace]),
            language.text(.rollbackPlanCurrentRevision, ["revision": currentDeploymentRevisionText()]),
            language.text(.rollbackPlanTargetRevision, ["revision": targetRevision]),
            language.text(
                .rollbackPlanAffectedSelector,
                ["selector": selector?.isEmpty == false ? selector! : language.text(.rollbackPlanUnknown)]
            ),
            language.text(.rollbackPlanCommand, ["command": command])
        ]
        if !deployment.replicaText.isEmpty {
            rows.insert(language.text(.rollbackPlanCurrentReplicas, ["replicas": deployment.replicaText]), at: 3)
        }
        return rows.joined(separator: "\n")
    }

    private func helmRollbackPlan(
        for release: HelmReleaseSummary,
        revision: Int,
        action: PendingWriteAction
    ) -> String? {
        guard UserDefaults.standard.runeWriteSafetyShowRollbackPlan else { return nil }
        let language = RuneLanguage.current
        let command = action.kubectlCommand(contextName: pendingWriteScopeSnapshot?.context.name ?? "", namespace: release.namespace)
        return [
            language.text(.rollbackPlanTargetRelease, ["release": "\(release.namespace)/\(release.name)"]),
            language.text(.rollbackPlanCurrentRevision, ["revision": "\(release.revision)"]),
            language.text(.rollbackPlanTargetRevision, ["revision": "\(revision)"]),
            language.text(.rollbackPlanCurrentStatus, ["status": release.status]),
            language.text(.rollbackPlanChart, ["chart": release.chart]),
            language.text(.rollbackPlanCommand, ["command": command])
        ].joined(separator: "\n")
    }

    private func controllerRollbackPlan(
        for resource: ClusterResourceSummary,
        revision: Int?,
        action: PendingWriteAction
    ) -> String? {
        guard UserDefaults.standard.runeWriteSafetyShowRollbackPlan else { return nil }
        let namespace = resource.namespace ?? pendingWriteScopeSnapshot?.namespace ?? ""
        let command = action.kubectlCommand(
            contextName: pendingWriteScopeSnapshot?.context.name ?? "",
            namespace: namespace
        )
        let language = RuneLanguage.current
        let namespaceText = resource.namespace ?? pendingWriteScopeSnapshot?.namespace
            ?? language.text(.rollbackPlanUnknownNamespace)
        return [
            language.text(.rollbackPlanTargetResource, ["resource": "\(resource.kind.kubernetesResourceName)/\(resource.name)"]),
            language.text(.writeTargetNamespace, ["namespace": namespaceText]),
            language.text(
                .rollbackPlanTargetRevision,
                ["revision": revision.map(String.init) ?? language.text(.rollbackPlanPreviousRevision)]
            ),
            language.text(.rollbackPlanCurrentStatus, ["status": resource.primaryText]),
            language.text(.rollbackPlanCommand, ["command": command])
        ].joined(separator: "\n")
    }

    private func currentDeploymentRevisionText() -> String {
        let revisions = state.deploymentRolloutHistory
            .split(separator: "\n")
            .compactMap { line -> Int? in
                let first = line.split(whereSeparator: \.isWhitespace).first
                return first.flatMap { Int($0) }
            }
        guard let current = revisions.max() else { return RuneLanguage.current.text(.rollbackPlanUnknown) }
        return "\(current)"
    }

    private func auditDetails(
        for action: PendingWriteAction,
        context: KubeContext,
        namespace: String
    ) -> (action: String, resource: String, contextName: String, namespace: String) {
        let resource: String
        let actionName: String
        var auditNamespace = namespace

        switch action {
        case let .delete(kind, name):
            actionName = "Delete"
            resource = "\(kind.kubernetesResourceName)/\(name)"
        case let .deleteMany(resources):
            actionName = "Bulk Delete"
            resource = "\(resources.count) resources"
        case let .apply(kind, name, _, _):
            actionName = "Apply YAML"
            resource = "\(kind.kubernetesResourceName)/\(name)"
        case let .scale(deploymentName, replicas):
            actionName = "Scale"
            resource = "deployment/\(deploymentName) replicas=\(replicas)"
        case let .scaleStatefulSet(name, replicas):
            actionName = "Scale"
            resource = "statefulset/\(name) replicas=\(replicas)"
        case let .rolloutRestart(deploymentName):
            actionName = "Rollout Restart"
            resource = "deployment/\(deploymentName)"
        case let .rolloutRestartStatefulSet(name):
            actionName = "Rollout Restart"
            resource = "statefulset/\(name)"
        case let .rolloutUndo(deploymentName, revision):
            actionName = "Rollout Undo"
            resource = revision.map { "deployment/\(deploymentName) revision=\($0)" } ?? "deployment/\(deploymentName)"
        case let .controllerRolloutUndo(kind, name, revision):
            actionName = "Controller Rollout Undo"
            resource = revision.map { "\(kind.kubernetesResourceName)/\(name) revision=\($0)" } ?? "\(kind.kubernetesResourceName)/\(name)"
        case let .helmRollback(releaseName, namespace, revision, _, timeout, cleanupOnFail):
            actionName = "Helm Rollback"
            auditNamespace = namespace
            resource = "helmrelease/\(namespace)/\(releaseName) revision=\(revision) timeout=\(timeout) cleanupOnFail=\(cleanupOnFail)"
        case let .exec(podName, command):
            actionName = "Exec"
            resource = "pod/\(podName) \(command.joined(separator: " "))"
        case let .createJobFromCronJob(cronJobName, jobName):
            actionName = "Create Job"
            resource = "cronjob/\(cronJobName) -> job/\(jobName)"
        }

        return (actionName, resource, context.name, auditNamespace)
    }

    private func postActionVerificationMessage(
        for action: PendingWriteAction,
        scope: PendingWriteScopeSnapshot
    ) async -> String? {
        guard UserDefaults.standard.runeWriteSafetyRequirePostActionVerification else { return nil }

        switch action {
        case let .rolloutUndo(deploymentName, _):
            do {
                let result = try await kubeClient.verifyDeploymentRollout(
                    from: scope.kubeConfigSources,
                    context: scope.context,
                    namespace: scope.namespace,
                    deploymentName: deploymentName
                )
                switch result.status {
                case .ready:
                    return "Post-action verification: \(result.message)"
                case .progressing:
                    return "Post-action verification: \(result.message)"
                case .timedOut:
                    return "Post-action verification: \(result.message)"
                case .failed:
                    return "Post-action verification failed: \(result.message)"
                }
            } catch {
                diagnostics.log("post-action rollout verification failed: \(error.runeSupportDescription)")
            }

            guard pendingWriteScopeMatchesCurrentSelection(scope) else {
                return "Post-action verification could not refresh the original target after the active scope changed."
            }
            guard let deployment = state.deployments.first(where: {
                $0.name == deploymentName && $0.namespace == scope.namespace
            }) else {
                return "Post-action verification: deployment was not found after refresh."
            }
            if deployment.desiredReplicas == 0 {
                return "Post-action verification: deployment refreshed at 0 desired replicas."
            }
            if deployment.readyReplicas >= deployment.desiredReplicas {
                return "Post-action verification: deployment is ready \(deployment.replicaText) after refresh."
            }
            return "Post-action verification: rollout still in progress \(deployment.replicaText) ready after refresh."
        default:
            return nil
        }
    }

    private func successAuditMessage(for action: PendingWriteAction, verificationMessage: String? = nil) -> String {
        let baseMessage: String
        switch action {
        case .rolloutUndo:
            if UserDefaults.standard.runeWriteSafetyRequireRolloutDryRun {
                baseMessage = "Rollback completed after server dry-run"
            } else {
                baseMessage = "Rollback completed"
            }
        default:
            baseMessage = "Write action completed"
        }
        guard let verificationMessage else { return baseMessage }
        return "\(baseMessage). \(verificationMessage)"
    }

    private func appendWriteAudit(
        _ audit: (action: String, resource: String, contextName: String, namespace: String),
        status: String,
        message: String
    ) {
        state.appendWriteAuditEntry(
            WriteAuditEntry(
                action: audit.action,
                contextName: audit.contextName,
                namespace: audit.namespace,
                resource: audit.resource,
                status: status,
                message: message
            )
        )
    }

    private func copyCommandToPasteboard(_ command: String) {
        guard !command.isEmpty else { return }
        let pasteboard = NSPasteboard.general
        pasteboard.clearContents()
        pasteboard.setString(command, forType: .string)
    }

    public func saveVisibleWriteAuditLog() {
        do {
            let exportStamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            let payload = try visibleWriteAuditLogExportPayload(timestamp: exportStamp)
            _ = try exporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    public func saveVisibleWriteAuditLogToExportFolder(openAfterSave: Bool) {
        do {
            let exportStamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            let payload = try visibleWriteAuditLogExportPayload(timestamp: exportStamp)
            _ = try configuredExporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes,
                kind: .plainText,
                openAfterSave: openAfterSave
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    private func visibleWriteAuditLogExportPayload(timestamp: String) throws -> LogExportPayload {
        let encoder = JSONEncoder()
        encoder.outputFormatting = [.prettyPrinted, .sortedKeys, .withoutEscapingSlashes]
        return LogExportPayload(
            data: try encoder.encode(visibleWriteAuditEntries),
            suggestedName: "write-audit-\(timestamp).json",
            allowedFileTypes: ["json"]
        )
    }

    func parsePort(_ value: String, fieldName: String) throws -> Int {
        let trimmed = value.trimmingCharacters(in: .whitespacesAndNewlines)
        guard let port = Int(trimmed), (1...65535).contains(port) else {
            throw RuneError.invalidInput(message: RuneLanguage.current.text(.inputPortOutOfRange, ["field": fieldName]))
        }
        return port
    }

    private func parseOptionalRevisionInput(_ value: String) throws -> Int? {
        let trimmed = value.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else {
            return nil
        }

        guard let revision = Int(trimmed), revision > 0 else {
            throw RuneError.invalidInput(message: RuneLanguage.current.text(.inputRevisionNotPositive))
        }

        return revision
    }

    private func parseCommandInput(_ input: String) throws -> [String] {
        let trimmed = input.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else {
            throw RuneError.invalidInput(message: RuneLanguage.current.text(.inputExecCommandEmpty))
        }

        var tokens: [String] = []
        var current = ""
        var activeQuote: Character?

        for character in trimmed {
            if activeQuote != nil {
                if character == activeQuote {
                    activeQuote = nil
                } else {
                    current.append(character)
                }
                continue
            }

            if character == "\"" || character == "'" {
                activeQuote = character
                continue
            }

            if character.isWhitespace {
                if !current.isEmpty {
                    tokens.append(current)
                    current = ""
                }
                continue
            }

            current.append(character)
        }

        if let activeQuote {
            throw RuneError.invalidInput(message: RuneLanguage.current.text(.inputExecMissingClosingQuote, ["quote": String(activeQuote)]))
        }

        if !current.isEmpty {
            tokens.append(current)
        }

        guard !tokens.isEmpty else {
            throw RuneError.invalidInput(message: RuneLanguage.current.text(.inputExecCommandUnparsable))
        }

        return tokens
    }
}
