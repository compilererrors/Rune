import AppKit
import OSLog
import RuneCore
import RuneSecurity
import SwiftUI

extension RuneRootView {
    var yamlManifestDocumentState: ManifestDocumentState {
        ManifestDocumentState.resolved(
            content: viewModel.state.resourceYAML,
            isLoading: viewModel.state.isLoadingResourceDetails,
            error: viewModel.state.lastResourceYAMLError,
            loadingTitle: appString(.yamlLoadingTitle),
            loadingMessage: interfaceLanguage.text(.manifestFetchingFromCluster, ["resource": manifestResourceReference]),
            failureTitle: appString(.yamlRefreshFailedTitle),
            emptyTitle: appString(.yamlNoneAvailable),
            emptyMessage: interfaceLanguage.text(.yamlEmptyMessage, ["resource": manifestResourceReference])
        )
    }

    var yamlFooterText: String {
        if viewModel.state.isLoadingResourceDetails {
            return appString(.yamlFooterLoading)
        }
        if viewModel.state.lastResourceYAMLError != nil {
            return appString(.yamlFooterLoadFailed)
        }
        return appString(.yamlFooterEmpty)
    }

    var describeManifestDocumentState: ManifestDocumentState {
        ManifestDocumentState.resolved(
            content: viewModel.state.resourceDescribe,
            isLoading: viewModel.state.isLoadingResourceDetails,
            error: viewModel.state.lastResourceDescribeError,
            loadingTitle: appString(.describeLoadingTitle),
            loadingMessage: interfaceLanguage.text(.manifestFetchingFromCluster, ["resource": manifestResourceReference]),
            failureTitle: appString(.describeRefreshFailedTitle),
            emptyTitle: appString(.describeEmptyTitle),
            emptyMessage: interfaceLanguage.text(.describeEmptyMessage, ["resource": manifestResourceReference])
        )
    }

    var logStatusText: String {
        if viewModel.state.isLoadingLogs {
            return appString(.logStatusRefreshing)
        }
        if let error = viewModel.state.lastLogFetchError?.trimmingCharacters(in: .whitespacesAndNewlines), !error.isEmpty {
            return appString(.logStatusReconnectFailed)
        }
        if let date = viewModel.state.lastLogUpdatedAt {
            let time = ["time": date.formatted(date: .omitted, time: .standard)]
            if viewModel.isLogTailModeEnabled {
                if viewModel.isLogStreamPaused {
                    return interfaceLanguage.text(.logStatusPausedUpdated, time)
                }
                return interfaceLanguage.text(.logStatusLiveUpdated, time)
            }
            return interfaceLanguage.text(.logStatusTailOffUpdated, time)
        }
        if viewModel.isLogTailModeEnabled {
            if viewModel.isLogStreamPaused {
                return appString(.logStatusPaused)
            }
            return appString(.logStatusLiveTailing)
        }
        if viewModel.includePreviousLogs {
            return appString(.logStatusPreviousRequested)
        }
        return appString(.logStatusNoReadYet)
    }

    var manifestStatusText: String {
        if viewModel.state.isLoadingResourceDetails {
            return appString(.manifestStatusRefreshing)
        }
        if viewModel.state.lastResourceYAMLError != nil || viewModel.state.lastResourceDescribeError != nil {
            return appString(.manifestStatusStale)
        }
        if let date = viewModel.state.lastResourceDetailsUpdatedAt {
            return interfaceLanguage.text(.manifestLastUpdated, ["time": date.formatted(date: .omitted, time: .standard)])
        }
        return appString(.manifestStatusNoReadYet)
    }

    var yamlDraftBinding: Binding<String> {
        Binding(
            get: { viewModel.state.resourceYAML },
            set: { viewModel.state.updateResourceYAMLDraft($0) }
        )
    }

    var manifestResourceReference: String {
        if viewModel.state.selectedSection == .helm,
           let resource = viewModel.state.selectedOperatorResource {
            return "\(resource.kind) \(resource.name)"
        }

        // "the selected pod" when nothing is selected; the kind stays English.
        let selected = { (kind: String) in
            interfaceLanguage.text(.manifestSelectedResource, ["kind": kind])
        }

        switch viewModel.state.selectedWorkloadKind {
        case .pod:
            return viewModel.state.selectedPod.map { "pod \($0.name)" } ?? selected("pod")
        case .deployment:
            return viewModel.state.selectedDeployment.map { "deployment \($0.name)" } ?? selected("deployment")
        case .service:
            return viewModel.state.selectedService.map { "service \($0.name)" } ?? selected("service")
        case .statefulSet:
            return viewModel.state.selectedStatefulSet.map { "statefulset \($0.name)" } ?? selected("statefulset")
        case .daemonSet:
            return viewModel.state.selectedDaemonSet.map { "daemonset \($0.name)" } ?? selected("daemonset")
        case .job:
            return viewModel.state.selectedJob.map { "job \($0.name)" } ?? selected("job")
        case .cronJob:
            return viewModel.state.selectedCronJob.map { "cronjob \($0.name)" } ?? selected("cronjob")
        case .replicaSet:
            return viewModel.state.selectedReplicaSet.map { "replicaset \($0.name)" } ?? selected("replicaset")
        case .ingress:
            return viewModel.state.selectedIngress.map { "ingress \($0.name)" } ?? selected("ingress")
        case .endpoint:
            return viewModel.state.selectedEndpoint.map { "endpoints \($0.name)" } ?? selected("endpoints")
        case .configMap:
            return viewModel.state.selectedConfigMap.map { "configmap \($0.name)" } ?? selected("configmap")
        case .secret:
            return viewModel.state.selectedSecret.map { "secret \($0.name)" } ?? selected("secret")
        case .node:
            return viewModel.state.selectedNode.map { "node \($0.name)" } ?? selected("node")
        case .persistentVolumeClaim:
            return viewModel.state.selectedPersistentVolumeClaim.map { "pvc \($0.name)" } ?? selected("PVC")
        case .persistentVolume:
            return viewModel.state.selectedPersistentVolume.map { "pv \($0.name)" } ?? selected("PV")
        case .storageClass:
            return viewModel.state.selectedStorageClass.map { "storageclass \($0.name)" } ?? selected("StorageClass")
        case .horizontalPodAutoscaler:
            return viewModel.state.selectedHorizontalPodAutoscaler.map { "hpa \($0.name)" } ?? selected("HPA")
        case .networkPolicy:
            return viewModel.state.selectedNetworkPolicy.map { "networkpolicy \($0.name)" } ?? selected("NetworkPolicy")
        case .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
            return viewModel.state.selectedRBACResource.map { "\($0.kind.kubernetesResourceName) \($0.name)" } ?? appString(.manifestSelectedRBACResource)
        case .event:
            return selected("event")
        }
    }

    var genericResourceEmptyState: some View {
        if viewModel.state.isLoading || viewModel.state.isLoadingResourceDetails {
            return AnyView(
                inspectorEmptyState(
                    .loading(
                        title: interfaceLanguage.text(.genericResourceLoadingTitle, ["kind": viewModel.state.selectedWorkloadKind.localizedTitle(appString)]),
                        message: appString(.genericResourceLoadingMessage)
                    ),
                    symbol: "hourglass"
                )
            )
        }

        let availableCount: Int = {
            switch viewModel.state.selectedWorkloadKind {
            case .statefulSet: return viewModel.visibleStatefulSets.count
            case .daemonSet: return viewModel.visibleDaemonSets.count
            case .job: return viewModel.visibleJobs.count
            case .cronJob: return viewModel.visibleCronJobs.count
            case .replicaSet: return viewModel.visibleReplicaSets.count
            case .horizontalPodAutoscaler: return viewModel.visibleHorizontalPodAutoscalers.count
            case .ingress: return viewModel.visibleIngresses.count
            case .endpoint: return viewModel.visibleEndpoints.count
            case .networkPolicy: return viewModel.visibleNetworkPolicies.count
            case .persistentVolumeClaim: return viewModel.visiblePersistentVolumeClaims.count
            case .persistentVolume: return viewModel.visiblePersistentVolumes.count
            case .storageClass: return viewModel.visibleStorageClasses.count
            case .configMap: return viewModel.visibleConfigMaps.count
            case .secret: return viewModel.visibleSecrets.count
            case .node: return viewModel.visibleNodes.count
            case .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding: return viewModel.visibleRBACResources.count
            default: return 0
            }
        }()

        if availableCount == 0 {
            return AnyView(
                inspectorEmptyState(
                    .empty(
                        title: interfaceLanguage.text(.genericResourceNoneFound, ["kind": viewModel.state.selectedWorkloadKind.localizedTitle(appString).lowercased()]),
                        message: appString(.genericResourceNothingAvailable)
                    ),
                    symbol: "tray"
                )
            )
        }

        return AnyView(
            inspectorEmptyState(
                .unselected(
                    title: appString(.selectResourceTitle),
                    message: appString(.inspectorSelectItemMessage)
                ),
                symbol: "list.bullet.rectangle"
            )
        )
    }

    func openYAMLEditorSheet() {
        yamlManifestIsEditing = false
        isYAMLEditorSheetPresented = true
    }

    func yamlManifestEditorSheet() -> some View {
        ResourceYAMLEditorSheetView(
            resourceReference: manifestResourceReference,
            yamlText: yamlDraftBinding,
            yamlFooterText: yamlFooterText,
            canApplyMutations: viewModel.canApplyClusterMutations && viewModel.state.selectedOperatorResource == nil,
            hasUnsavedEdits: viewModel.state.resourceYAMLHasUnsavedEdits,
            validationIssues: viewModel.state.resourceYAMLValidationIssues,
            isValidating: viewModel.state.isValidatingResourceYAML,
            canUndoEdit: viewModel.state.canUndoResourceYAMLEdit,
            canReapplySnapshot: viewModel.canReapplyResourceYAMLBaseline,
            canDryRun: viewModel.canDryRunSelectedResourceYAML,
            isRunningDryRun: viewModel.isRunningResourceYAMLDryRun,
            dryRunStatus: viewModel.resourceYAMLDryRunStatus,
            dryRunSummary: viewModel.resourceYAMLDryRunSummary,
            onApply: { viewModel.requestApplySelectedResourceYAML() },
            onDryRun: { viewModel.requestDryRunSelectedResourceYAML() },
            onReapplySnapshot: { viewModel.requestReapplyResourceYAMLBaseline() },
            onUndoEdit: { viewModel.undoResourceYAMLEdit() },
            onRevert: { viewModel.revertResourceYAMLDraft() },
            onImport: { viewModel.importResourceYAMLFromFile() },
            onExport: { viewModel.saveCurrentResourceYAML() },
            onExportToExportFolder: { viewModel.saveCurrentResourceYAMLToExportFolder(openAfterSave: false) },
            onExportAndOpen: { viewModel.saveCurrentResourceYAMLToExportFolder(openAfterSave: true) },
            onClose: { isYAMLEditorSheetPresented = false },
            notice: viewModel.state.activeNotice,
            onDismissNotice: { viewModel.state.clearError() },
            onOpenSavedFolder: viewModel.openSavedLogFolder,
            onOpenSavedFile: viewModel.openSavedLogFile,
            documentState: yamlManifestDocumentState,
            editorRestorationRequest: viewModel.state.resourceYAMLEditorRestorationRequest,
            onEditorEdit: { yaml, presentation in
                viewModel.updateResourceYAMLDraft(
                    yaml,
                    editorPresentation: presentation
                )
            }
        )
    }

    var yamlBlock: some View {
        ResourceYAMLInspectorPane(
            resourceReference: manifestResourceReference,
            documentIdentity: viewModel.state.resourceDetailScope,
            yamlText: yamlDraftBinding,
            yamlDisplayText: viewModel.state.resourceYAML,
            yamlFooterText: yamlFooterText,
            baseline: viewModel.state.resourceYAMLBaseline,
            hasUnsavedEdits: viewModel.state.resourceYAMLHasUnsavedEdits,
            canApplyMutations: viewModel.canApplyClusterMutations && viewModel.state.selectedOperatorResource == nil,
            validationIssues: viewModel.state.resourceYAMLValidationIssues,
            isValidating: viewModel.state.isValidatingResourceYAML,
            statusText: manifestStatusText,
            canUndoEdit: viewModel.state.canUndoResourceYAMLEdit,
            canReapplySnapshot: viewModel.canReapplyResourceYAMLBaseline,
            isInlineEditing: $yamlManifestIsEditing,
            inlineEditorImplementation: resolvedManifestInlineEditorImplementation,
            onApply: { viewModel.requestApplySelectedResourceYAML() },
            onReapplySnapshot: { viewModel.requestReapplyResourceYAMLBaseline() },
            onOpenEditor: { openYAMLEditorSheet() },
            onUndoEdit: { viewModel.undoResourceYAMLEdit() },
            onRevert: { viewModel.revertResourceYAMLDraft() },
            onImport: { viewModel.importResourceYAMLFromFile() },
            onExport: { viewModel.saveCurrentResourceYAML() },
            onExportToExportFolder: { viewModel.saveCurrentResourceYAMLToExportFolder(openAfterSave: false) },
            onExportAndOpen: { viewModel.saveCurrentResourceYAMLToExportFolder(openAfterSave: true) },
            readOnlyResetID: "yaml:\(manifestResourceReference):\(viewModel.state.selectedSection.rawValue):\(viewModel.state.selectedWorkloadKind.kubernetesResourceName)",
            documentState: yamlManifestDocumentState,
            editorRestorationRequest: viewModel.state.resourceYAMLEditorRestorationRequest,
            onEditorEdit: { yaml, presentation in
                viewModel.updateResourceYAMLDraft(
                    yaml,
                    editorPresentation: presentation
                )
            }
        )
    }

    /// One pane at a time — avoids `ZStack` + opacity (both branches still participated in layout, causing width drift and editor jumping when switching YAML/Describe).
    @ViewBuilder
    func manifestInspectorPane(activeTab: GenericResourceManifestTab) -> some View {
        switch activeTab {
        case .overview:
            EmptyView()
        case .yaml:
            yamlBlock
        case .describe:
            describeBlock
        }
    }

    /// Describe tab: read-only describe output; cluster updates use the YAML manifest (same buffer as the YAML tab) and Apply.
    var describeBlock: some View {
        ResourceDescribeInspectorPane(
            describeText: viewModel.state.resourceDescribe,
            resourceReference: manifestResourceReference,
            canApplyMutations: viewModel.canApplyClusterMutations && viewModel.state.selectedOperatorResource == nil,
            yamlText: viewModel.state.resourceYAML,
            hasUnsavedEdits: viewModel.state.resourceYAMLHasUnsavedEdits,
            validationIssues: viewModel.state.resourceYAMLValidationIssues,
            statusText: manifestStatusText,
            onApply: { viewModel.requestApplySelectedResourceYAML() },
            onOpenYAMLEditor: { openYAMLEditorSheet() },
            onExport: { viewModel.saveCurrentResourceDescribe() },
            onExportToExportFolder: { viewModel.saveCurrentResourceDescribeToExportFolder(openAfterSave: false) },
            onExportAndOpen: { viewModel.saveCurrentResourceDescribeToExportFolder(openAfterSave: true) },
            readOnlyResetID: "describe:\(manifestResourceReference):\(viewModel.state.selectedSection.rawValue):\(viewModel.state.selectedWorkloadKind.kubernetesResourceName)",
            documentState: describeManifestDocumentState
        )
    }

    func exportableTextPane(text: String, emptyText: String) -> some View {
        InspectorTextSurface(minHeight: 220) {
            InspectorReadOnlyTextView(
                text: text.isEmpty ? emptyText : text,
                // The UTF-8 length is known without walking the text; counting
                // characters walked the whole document on every update.
                resetID: "export:\(emptyText):\((text.isEmpty ? emptyText : text).utf8.count)"
            )
        }
    }

    func execPane(for pod: PodSummary) -> some View {
        VStack(alignment: .leading, spacing: RuneSpacing.sm) {
            // Command and its actions are one cluster on a context card. The
            // progress spinner keeps its slot, so running never moves a button.
            RuneControlCard(fillsWidth: true) {
                VStack(alignment: .leading, spacing: RuneSpacing.xs) {
                    TextField(appString(.execCommandPlaceholder), text: $viewModel.execCommandInput)
                        .textFieldStyle(RuneControlTextFieldStyle())

                    HStack(spacing: RuneSpacing.xs) {
                        Button(appString(.execRunInPod)) {
                            viewModel.requestExecInSelectedPod()
                        }
                        .buttonStyle(RuneToolbarButtonStyle(isProminent: true))
                        .disabled(viewModel.state.isExecutingCommand || !viewModel.canApplyClusterMutations)

                        Button(appString(.openTerminal)) {
                            viewModel.startTerminalSession(for: pod)
                        }
                        .disabled(!viewModel.canApplyClusterMutations)

                        ProgressView()
                            .controlSize(.small)
                            .opacity(viewModel.state.isExecutingCommand ? 1 : 0)
                            .accessibilityHidden(!viewModel.state.isExecutingCommand)

                        Spacer()

                        if let result = viewModel.state.lastExecResult, result.podName == pod.name {
                            Text(interfaceLanguage.text(.execExitCode, ["code": "\(result.exitCode)"]))
                                .runeText(.microEmphasis)
                                .foregroundStyle(result.exitCode == 0 ? RuneTextStyle.secondary : .danger)
                        }
                    }
                }
            }

            if let result = viewModel.state.lastExecResult, result.podName == pod.name {
                VStack(alignment: .leading, spacing: RuneSpacing.xs) {
                    Text(result.command.joined(separator: " "))
                        .runeText(.microEmphasis)
                        .foregroundStyle(.runeSecondary)

                    InspectorReadOnlyTextSurface(
                        text: execOutputText(for: result),
                        minHeight: 220,
                        resetID: "exec:\(result.podName):\(result.command.joined(separator: " ")):\(result.exitCode)"
                    )
                }
            } else {
                Text(appString(.execEmptyHint))
                    .foregroundStyle(.runeSecondary)
            }
        }
    }

    func portForwardPane(targetKind: PortForwardTargetKind, targetName: String) -> some View {
        let matchingNamespace = viewModel.state.selectedNamespace
        let matchingSessions = viewModel.state.portForwardSessions.filter {
            $0.targetKind == targetKind
                && $0.targetName == targetName
                && $0.namespace == matchingNamespace
        }
        let activeSession = matchingSessions.first {
            $0.contextName == viewModel.state.selectedContext?.name && $0.isActiveOrStarting
        }

        return VStack(alignment: .leading, spacing: RuneSpacing.sm) {
            // Endpoints and their actions are one cluster on a context card.
            RuneControlCard(fillsWidth: true) {
                VStack(alignment: .leading, spacing: RuneSpacing.xs) {
                    PortForwardEndpointFields(
                        localPort: $viewModel.portForwardLocalPortInput,
                        remotePort: $viewModel.portForwardRemotePortInput,
                        address: $viewModel.portForwardAddressInput
                    )

                    PortForwardPrimaryActionLayout {
                        PortForwardPrimaryActionButton(
                            activeSession: activeSession,
                            startTitle: appString(.portForwardStart),
                            isStartDisabled: viewModel.state.isStartingPortForward,
                            onStart: viewModel.startPortForwardForSelection,
                            onStop: viewModel.stopPortForward
                        )
                    } utilities: {
                        HStack(spacing: RuneSpacing.xs) {
                            Button(appString(.openTerminal)) {
                                viewModel.setSection(.terminal)
                            }

                            ProgressView()
                                .controlSize(.small)
                                .opacity(viewModel.state.isStartingPortForward ? 1 : 0)
                                .accessibilityHidden(!viewModel.state.isStartingPortForward)
                        }
                    }
                }
            }

            if matchingSessions.isEmpty {
                Text(interfaceLanguage.text(.portForwardNoSessionsFor, ["kind": targetKind.title.lowercased()]))
                    .foregroundStyle(.runeSecondary)
            } else {
                HStack {
                    Text(interfaceLanguage.text(
                        matchingSessions.contains(where: \.isActiveOrStarting) ? .portForwardActiveFor : .portForwardRecentFor,
                        ["kind": targetKind.title.lowercased()]
                    ))
                        .runeText(.microEmphasis)
                    Spacer(minLength: 0)
                    if matchingSessions.contains(where: \.isInactive) {
                        Button(appString(.portForwardClearInactive)) {
                            viewModel.clearInactivePortForwardSessions(
                                targetKind: targetKind,
                                targetName: targetName,
                                namespace: matchingNamespace
                            )
                        }
                        .controlSize(.small)
                        .help(appString(.portForwardClearInactiveHelp))
                    }
                }
                ForEach(matchingSessions) { session in
                    portForwardSessionRow(session)
                }
            }
        }
    }
}
