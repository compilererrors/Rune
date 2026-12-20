import AppKit
import OSLog
import RuneCore
import RuneSecurity
import SwiftUI

extension RuneRootView {
    func contextUsageBadge(label: String, value: String) -> some View {
        RuneHeaderCapsule(
            interfaceLanguage.text(.inspectorLabelValue, ["label": label, "value": value]),
            role: .value,
            systemImage: label == "CPU" ? "cpu" : "memorychip",
            accessibilityLabel: interfaceLanguage.text(.usageAccessibility, ["label": label, "value": value])
        )
    }

    func contextUsageValue(_ value: Int?) -> String {
        if let value {
            return "\(value)%"
        }
        return viewModel.state.isLoading ? "..." : appString(.notAvailableShort)
    }

    func healthBadge(label: String, value: Int, tone: RuneBadgeTone) -> some View {
        HStack(spacing: RuneSpacing.tight) {
            RuneStatusDot(tone.tint(in: activeAppearanceTheme.palette) ?? activeAppearanceTheme.palette?.secondaryText ?? Color.secondary)
            Text(interfaceLanguage.text(.inspectorLabelValue, ["label": label, "value": "\(value)"]))
        }
        .runeBadgeSurface(tone)
    }

    func inspectorActionButtonRow<Content: View>(@ViewBuilder content: () -> Content) -> some View {
        RuneInspectorActionRow(content: content)
    }

    func normalizedCopyValue(_ value: String) -> String? {
        let trimmed = value.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty, trimmed != "—", trimmed.lowercased() != "n/a" else {
            return nil
        }
        return trimmed
    }

    func copyToClipboard(_ value: String) {
        guard let copyValue = normalizedCopyValue(value) else { return }
        let pasteboard = NSPasteboard.general
        pasteboard.clearContents()
        pasteboard.setString(copyValue, forType: .string)
    }

    func copySelectedTextFromFocusedTextView() {
        guard let textView = NSApp.keyWindow?.firstResponder as? NSTextView else { return }
        let text = textView.string as NSString
        let selectedRange = textView.selectedRange()
        guard selectedRange.length > 0, NSMaxRange(selectedRange) <= text.length else { return }
        let lineRange = text.lineRange(for: selectedRange)
        let selectedLines = text.substring(with: lineRange).trimmingCharacters(in: .newlines)
        copyToClipboard(selectedLines)
    }

    @ViewBuilder
    func copyMenuItem(value: String, label: String) -> some View {
        if normalizedCopyValue(value) != nil {
            Button(interfaceLanguage.text(.copyLabel, ["label": label])) {
                copyToClipboard(value)
            }
        }
    }

    var detailRefreshButton: some View {
        RuneIconButton(
            appString(.refreshInspector),
            systemImage: "arrow.clockwise"
        ) {
            refreshDetailPane()
        }
    }

    func refreshDetailPane() {
        let route = RuneInspectorRefreshRouting.route(
            section: viewModel.state.selectedSection,
            workloadKind: viewModel.state.selectedWorkloadKind,
            podTab: podInspectorTab,
            deploymentTab: deploymentInspectorTab,
            serviceTab: serviceInspectorTab,
            genericTab: genericResourceManifestTab,
            helmTab: helmInspectorTab,
            helmMode: selectedHelmInspectorMode
        )

        switch route {
        case .currentView:
            viewModel.refreshCurrentView(debounced: false)
        case .resourceInspector:
            viewModel.refreshResourceInspectorOnly()
        case .logs:
            viewModel.reloadLogsForSelection()
        case .helmInspector:
            viewModel.refreshSelectedHelmInspector()
        }
    }

    func deploymentReplicaStatusText(_ deployment: DeploymentSummary) -> String {
        if deployment.desiredReplicas == 0 {
            return appString(.scaledToZero)
        }
        return interfaceLanguage.text(.replicasReady, ["ready": "\(deployment.readyReplicas)", "desired": "\(deployment.desiredReplicas)"])
    }

    func deploymentScaleIsDirty(_ deployment: DeploymentSummary) -> Bool {
        viewModel.scaleReplicaInput != deployment.desiredReplicas
    }

    /// Facts first as aligned grids, then the relationships; no cards.
    func podOverviewSection(pod: PodSummary) -> some View {
        VStack(alignment: .leading, spacing: RuneUILayoutMetrics.inspectorGroupSpacing) {
            podInspectorCoreInfo(pod)

            RuneFactGrid(appString(.placement)) {
                if let node = viewModel.selectedPodRelatedNode {
                    RuneInspectorInfoRow("Node", copyValue: node.name, onCopy: copyToClipboard) {
                        RuneFactLink(node.name, help: appString(.showNodeInNodesHelp)) {
                            viewModel.openPodRelatedNode(node)
                        }
                    }
                } else {
                    podOverviewRow(title: "Node", value: pod.nodeName ?? "—")
                }
                podOverviewRow(title: appString(.podIP), value: pod.podIP ?? "—")
                podOverviewRow(title: appString(.hostIP), value: pod.hostIP ?? "—")
                podOverviewRow(title: appString(.qosClass), value: pod.qosClass ?? "—")
                if let containers = pod.containerNamesLine, !containers.isEmpty {
                    RuneInspectorInfoRow(appString(.containers), copyValue: containers, onCopy: copyToClipboard) {
                        Text(containers)
                            .runeText(.code)
                            .textSelection(.enabled)
                            .fixedSize(horizontal: false, vertical: true)
                    }
                }
            }

            let relatedEvents = viewModel.selectedPodRelatedEvents
            if !relatedEvents.isEmpty {
                RelatedEventsRelationshipSection(events: relatedEvents, open: viewModel.openRelatedEvent)
            }
        }
    }

    /// The pod's state as one fact grid. Status itself is the header pill.
    func podInspectorCoreInfo(_ pod: PodSummary) -> some View {
        RuneFactGrid(appString(.status)) {
            if pod.statusReason != nil {
                inspectorInfoRow(appString(.phase), value: pod.status)
            }
            podOverviewRow(title: appString(.ready), value: pod.containersReady ?? "—")
            PodRestartFact(pod: pod, onCopy: copyToClipboard, onDescribe: { podInspectorTab = .describe }) { container in
                if viewModel.openPreviousLogs(podID: pod.id, container: container) {
                    podInspectorTab = .logs
                }
            }
            .id(pod.id)
            podOverviewRow(title: appString(.age), value: pod.ageDescription)
            podAmountRow(title: appString(.cpu), amount: pod.cpuUsage, share: pod.cpuShare, text: ResourceAmountText.cpu)
            podAmountRow(title: appString(.memory), amount: pod.memoryUsage, share: pod.memoryShare, text: ResourceAmountText.memory)
        }
    }

    /// What the pod uses, and how much that is of what it may use.
    private func podAmountRow(
        title: String, amount: String?, share: PodResourceShare?, text: (Int64) -> String
    ) -> some View {
        let value = amount.map { amount in
            share == nil ? amount : amount + " · " + PodResourceText.explanation(of: share, amount: text, language: interfaceLanguage)
        }
        return podOverviewRow(title: title, value: value ?? "—")
    }

    func podOverviewRow(title: String, value: String) -> some View {
        inspectorInfoRow(title, value: value)
    }

    /// "Kind · namespace", or the kind alone for cluster-scoped objects.
    func inspectorSubtitle(_ kind: String, namespace: String?) -> String {
        let namespace = namespace?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        return namespace.isEmpty ? kind : "\(kind) · \(namespace)"
    }

    /// One fact: the value in body text, copy on hover or from the context menu.
    func inspectorInfoRow(_ title: String, value: String) -> some View {
        RuneInspectorInfoRow(
            title,
            copyValue: normalizedCopyValue(value) == nil ? nil : value,
            onCopy: copyToClipboard
        ) {
            Text(value)
                .runeText(.body)
                .textSelection(.enabled)
                .fixedSize(horizontal: false, vertical: true)
        }
    }

    func deploymentOverviewSection(deployment: DeploymentSummary) -> some View {
        VStack(alignment: .leading, spacing: RuneSpacing.sm) {
            WorkloadReplicaScaleControlsView(
                label: appString(.replicas),
                isDirty: deploymentScaleIsDirty(deployment),
                canMutate: viewModel.canApplyClusterMutations,
                replicas: $viewModel.scaleReplicaInput,
                action: viewModel.requestScaleSelectedDeployment
            )

            Divider()
                .opacity(0.45)

            let relatedReplicaSets = viewModel.selectedDeploymentRelatedReplicaSets
            let shouldOfferReplicaSetHistoryLoad = simpleMode && relatedReplicaSets.isEmpty
            if !relatedReplicaSets.isEmpty || shouldOfferReplicaSetHistoryLoad {
                let historicalReplicaSetCount = relatedReplicaSets.filter(isHistoricalDeploymentReplicaSet).count
                let visibleReplicaSets = showsHistoricalDeploymentReplicaSets
                    ? relatedReplicaSets
                    : relatedReplicaSets.filter { !isHistoricalDeploymentReplicaSet($0) }

                ResourceRelationshipSection(
                    title: appString(.relatedReplicaSets),
                    rowCount: (shouldOfferReplicaSetHistoryLoad ? 1 : visibleReplicaSets.count)
                        + ((historicalReplicaSetCount > 0 || shouldOfferReplicaSetHistoryLoad) ? 1 : 0)
                ) {
                    if shouldOfferReplicaSetHistoryLoad {
                        ResourceRelationshipEmptyRow(
                            title: appString(.historyNotLoaded),
                            subtitle: appString(.simpleModeReplicaSetsNote)
                        )
                    } else {
                        ForEach(visibleReplicaSets) { replicaSet in
                            ResourceRelationshipLinkButton(
                                title: replicaSet.name,
                                subtitle: "\(replicaSet.namespace ?? deployment.namespace) · \(replicaSet.primaryText)",
                                symbol: "rectangle.stack"
                            ) {
                                viewModel.openDeploymentRelatedReplicaSet(replicaSet)
                            }
                        }
                    }

                    if historicalReplicaSetCount > 0 || shouldOfferReplicaSetHistoryLoad {
                        RuneDisclosureRow(
                            shouldOfferReplicaSetHistoryLoad
                                ? appString(.deploymentHistoryNotLoaded)
                                : interfaceLanguage.text(.deploymentHistoryInactiveReplicaSets, count: historicalReplicaSetCount),
                            isExpanded: showsHistoricalDeploymentReplicaSets,
                            help: shouldOfferReplicaSetHistoryLoad
                                ? appString(.loadReplicaSetsHistoryHelp)
                                : showsHistoricalDeploymentReplicaSets
                                ? appString(.hideInactiveReplicaSetsHelp)
                                : appString(.showInactiveReplicaSetsHelp),
                            action: {
                                if shouldOfferReplicaSetHistoryLoad {
                                    showsHistoricalDeploymentReplicaSets = true
                                    viewModel.refreshReplicaSetsForCurrentNamespace()
                                } else {
                                    showsHistoricalDeploymentReplicaSets.toggle()
                                }
                            }
                        ) {
                            HStack(spacing: RuneSpacing.xs) {
                                Image(systemName: "clock.arrow.circlepath")
                                    .frame(width: 16)
                                    .foregroundStyle(.runeSecondary)
                                Text(showsHistoricalDeploymentReplicaSets ? appString(.hideHistory) : appString(.showHistory))
                                    .runeText(.microEmphasis)
                                if historicalReplicaSetCount > 0 {
                                    Text("(\(historicalReplicaSetCount))")
                                        .runeText(.micro)
                                        .foregroundStyle(.runeSecondary)
                                }
                                Spacer(minLength: 0)
                            }
                        }
                    }
                }
            }

            let relatedPods = viewModel.selectedDeploymentRelatedPods
            ResourceRelationshipSection(title: appString(.relatedPods), rowCount: max(relatedPods.count, 1)) {
                if relatedPods.isEmpty {
                    ResourceRelationshipEmptyRow(
                        title: appString(.noRelatedPodsInSnapshot),
                        subtitle: appString(.noRelatedPodsMessage)
                    )
                } else {
                    ForEach(relatedPods) { pod in
                        ResourceRelationshipLinkButton(
                            title: pod.name,
                            subtitle: "\(pod.namespace) · \(pod.displayStatus)",
                            symbol: "cube.box"
                        ) {
                            viewModel.openDeploymentRelatedPod(pod)
                        }
                    }
                }
            }

            let relatedEvents = viewModel.selectedDeploymentRelatedEvents
            if !relatedEvents.isEmpty {
                RelatedEventsRelationshipSection(events: relatedEvents, open: viewModel.openRelatedEvent)
            }

        }
    }

    /// The replica state is the header pill; the overview starts with the scaler.
    func deploymentInspectorStatus(_ deployment: DeploymentSummary) -> RuneInspectorStatus {
        let tone: RuneBadgeTone
        switch deployment.readiness {
        case .scaledToZero: tone = .neutral
        case .ready: tone = .success
        case .partial: tone = .warning
        case .unavailable: tone = .danger
        }
        return RuneInspectorStatus(deploymentReplicaStatusText(deployment), tone: tone)
    }

    /// The same order as every inspector: the main action, one Export menu,
    /// then Delete last. Apply YAML lives in the YAML tab's own bar.
    @ViewBuilder
    var deploymentInspectorActions: some View {
        Button(appString(.restartRollout)) {
            viewModel.requestRolloutRestartSelectedDeployment()
        }
        .buttonStyle(RuneToolbarButtonStyle())
        .disabled(!viewModel.canApplyClusterMutations)

        RuneToolbarMenu {
            Button(appString(.exportPodLogsZip)) {
                viewModel.saveDeploymentPodLogsZip()
            }
            .disabled(viewModel.state.isLoadingLogs)
            Button(appString(.savePodLogsZipToExportFolder)) {
                viewModel.saveDeploymentPodLogsZipToExportFolder(openAfterSave: false)
            }
            .disabled(viewModel.state.isLoadingLogs)
            Button(appString(.savePodLogsZipAndOpen)) {
                viewModel.saveDeploymentPodLogsZipToExportFolder(openAfterSave: true)
            }
            .disabled(viewModel.state.isLoadingLogs)
            Divider()
            Button(appString(.exportPodYAMLZip)) {
                viewModel.saveDeploymentPodYAMLZip()
            }
            .disabled(viewModel.state.isLoadingResourceDetails)
        } label: {
            Label(appString(.export), systemImage: "square.and.arrow.up")
        }

        Button(appString(.delete), role: .destructive) {
            viewModel.requestDeleteSelectedResource()
        }
        .disabled(!viewModel.canApplyClusterMutations)
    }

    func isHistoricalDeploymentReplicaSet(_ replicaSet: ClusterResourceSummary) -> Bool {
        replicaSet.primaryText
            .trimmingCharacters(in: .whitespacesAndNewlines)
            .lowercased()
            .hasPrefix("0/0 ready")
    }

    func inspectorEmptyState(_ state: RuneContentState, symbol: String) -> some View {
        RunePaneContentStateView(
            state,
            style: .plain,
            graphicSystemImage: symbol
        )
    }

    var namespaceSuggestions: [String] {
        viewModel.namespaceOptions
    }

    var hasAvailableKubernetesContexts: Bool {
        viewModel.hasContextMenuOptions
    }

    var manualNamespaceMenuOptions: [String] {
        viewModel.manualNamespaceOptions
    }

    var namespaceMenuTitle: String {
        let trimmed = viewModel.state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
        return trimmed.isEmpty ? "Namespace" : trimmed
    }

    func openSettingsWindow() {
        openSettings()
    }

    /// When the toolbar already scopes to a namespace, omit duplicate namespace chips/labels for resources in that namespace.
    func shouldShowResourceNamespaceLabel(_ resourceNamespace: String?) -> Bool {
        guard let ns = resourceNamespace?.trimmingCharacters(in: .whitespacesAndNewlines), !ns.isEmpty else {
            return false
        }
        let selected = viewModel.state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
        if selected.isEmpty { return true }
        return ns.caseInsensitiveCompare(selected) != .orderedSame
    }

    var panelFill: some ShapeStyle {
        RuneSurfaceKind.panel.fill(theme: activeAppearanceTheme)
    }

    var editorFill: Color {
        RuneSurfaceKind.editor.fill(theme: activeAppearanceTheme)
    }

    var overviewEventsCardHelp: String {
        appString(.overviewEventsCardHelp)
    }

    func eventHint(for event: EventSummary) -> String {
        let kind = event.involvedKind?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        if kind.isEmpty {
            return appString(.eventHintNoKind)
        }
        return interfaceLanguage.text(.eventHintWithKind, ["kind": kind, "name": event.objectName])
    }

    func podStatusCount(_ status: String) -> Int {
        viewModel.overviewPodStatusCounts[status] ?? 0
    }

    func statusColor(for status: String) -> Color {
        switch status.lowercased() {
        case "running": return RuneSemanticColorRole.success.color(in: activeAppearanceTheme.palette)
        case "pending": return RuneSemanticColorRole.warning.color(in: activeAppearanceTheme.palette)
        case "failed": return RuneSemanticColorRole.danger.color(in: activeAppearanceTheme.palette)
        case "succeeded": return RuneSemanticColorRole.info.color(in: activeAppearanceTheme.palette)
        default: return .gray
        }
    }

    func portForwardStatusColor(_ status: PortForwardStatus) -> Color {
        switch status {
        case .starting: return RuneSemanticColorRole.warning.color(in: activeAppearanceTheme.palette)
        case .active: return RuneSemanticColorRole.success.color(in: activeAppearanceTheme.palette)
        case .stopped: return .secondary
        case .failed: return RuneSemanticColorRole.danger.color(in: activeAppearanceTheme.palette)
        }
    }

    func execOutputText(for result: PodExecResult) -> String {
        let stdout = result.stdout.isEmpty ? "" : result.stdout
        let stderr = result.stderr.isEmpty ? "" : "\n[stderr]\n\(result.stderr)"
        let merged = stdout + stderr
        return merged.isEmpty ? appString(.execNoOutput) : merged
    }
}

private struct PodRestartFact: View {
    let pod: PodSummary
    let onCopy: (String) -> Void
    let onDescribe: () -> Void
    let onLogs: (String) -> Void
    @Environment(\.runeLanguage) private var language
    @State private var expanded = false

    var body: some View {
        let title = language.text(.restarts)
        let restarts = pod.containerRestarts ?? []
        RuneInspectorInfoRow(title, copyValue: String(pod.totalRestarts), onCopy: onCopy) {
            if pod.totalRestarts == 0 {
                Text("0").runeText(.body)
            } else {
                VStack(alignment: .leading, spacing: RuneSpacing.xs) {
                    RuneDisclosureRow(
                        "\(title) \(pod.totalRestarts)", isExpanded: expanded,
                        help: language.text(.lastContainerTermination), accessibilityIdentifier: "pod-restart-details",
                        action: { expanded.toggle() }
                    ) {
                        Text(String(pod.totalRestarts)).runeText(.body)
                        if let reason = restarts.first?.reason, restarts.count == 1 {
                            Text(reason).runeText(.code).foregroundStyle(.runeSecondary)
                        }
                    }
                    if expanded {
                        RuneSectionLabel(language.text(.lastContainerTermination))
                        if restarts.isEmpty {
                            Text(language.text(.terminationNotReported)).runeText(.micro)
                        }
                        ForEach(Array(restarts.enumerated()), id: \.offset) { index, item in
                            if index > 0 { Divider() }
                            Text("\(item.container) × \(item.count)").runeText(.microEmphasis)
                            Text(summary(item))
                                .runeText(.code)
                                .textSelection(.enabled)
                                .fixedSize(horizontal: false, vertical: true)
                            if pod.logContainerNames.contains(item.container) {
                                RuneFactLink(language.text(.logsIncludePreviousContainer), help: language.text(.previousLogsHelp)) {
                                    onLogs(item.container)
                                }
                            }
                        }
                        RuneFactLink(language.text(.describe), help: language.text(.describe), action: onDescribe)
                    }
                }
            }
        }
    }

    private func summary(_ item: ContainerRestart) -> String {
        var facts = [item.reason ?? language.text(.terminationNotReported)]
        if let code = item.exitCode {
            facts.append(language.text(.cloudImportExitCodeClassification, ["code": String(code)]))
        }
        if let signal = item.signal { facts.append("signal \(signal)") }
        if let time = item.finishedAt { facts.append(time) }
        return facts.joined(separator: " · ")
    }
}
